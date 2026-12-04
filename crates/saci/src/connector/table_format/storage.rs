//! The two [`TableStorage`] backends: a local directory and an
//! `object_store` prefix.

use std::io::{Read, Seek, SeekFrom, Write as _};
use std::path::{Path, PathBuf};
#[cfg(feature = "connector-s3")]
use std::sync::Arc;
use std::time::UNIX_EPOCH;

use async_trait::async_trait;
use bytes::Bytes;

use super::{ListedFile, TableStorage, blocking};
use crate::error::SaciError;

/// Local filesystem table storage rooted at a directory.
#[derive(Debug, Clone)]
pub struct LocalTableStorage {
    root: PathBuf,
}

impl LocalTableStorage {
    /// Create a local table storage rooted at `root`.
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    /// The absolute path of `rel` under the root. A segment that is `.`, `..`
    /// or empty (and, on Windows, one holding `\` or `:`) would step outside the
    /// root, so a table log that names one is refused rather than followed.
    fn resolve(&self, rel: &str) -> Result<PathBuf, SaciError> {
        let mut path = self.root.clone();
        if rel.is_empty() {
            return Ok(path);
        }
        for seg in rel.split('/') {
            let escapes = seg.is_empty()
                || seg == "."
                || seg == ".."
                || (cfg!(windows) && seg.contains(['\\', ':']));
            if escapes {
                return Err(SaciError::generic(format!(
                    "table path '{rel}' escapes the table root"
                )));
            }
            path.push(seg);
        }
        Ok(path)
    }
}

/// `root` as a `file://` URI: `/` separators, no percent-encoding, and a third
/// slash before a Windows drive letter (`C:\x\y` is `file:///C:/x/y`).
pub(super) fn file_uri(absolute: &Path) -> String {
    let text = absolute.to_string_lossy();
    let text = if cfg!(windows) {
        text.replace('\\', "/")
    } else {
        text.into_owned()
    };
    if text.starts_with('/') {
        format!("file://{text}")
    } else {
        format!("file:///{text}")
    }
}

fn modified_ms(meta: &std::fs::Metadata) -> i64 {
    meta.modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .and_then(|d| i64::try_from(d.as_millis()).ok())
        .unwrap_or(0)
}

#[async_trait]
impl TableStorage for LocalTableStorage {
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedFile>, SaciError> {
        let base = self.resolve(prefix)?;
        let root = self.root.clone();
        blocking(move || {
            let mut out = Vec::new();
            if base.exists() {
                collect_local_files(&root, &base, &mut out)?;
            }
            out.sort_by(|a, b| a.path.cmp(&b.path));
            Ok(out)
        })
        .await
    }

    async fn list_from(&self, prefix: &str, after: &str) -> Result<Vec<ListedFile>, SaciError> {
        let mut all = self.list_prefix(prefix).await?;
        all.retain(|f| f.path.as_str() > after);
        Ok(all)
    }

    async fn get_bytes(&self, rel_path: &str) -> Result<Option<Bytes>, SaciError> {
        let path = self.resolve(rel_path)?;
        blocking(move || match std::fs::read(&path) {
            Ok(bytes) => Ok(Some(Bytes::from(bytes))),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(SaciError::generic(format!("table read {path:?}: {e}"))),
        })
        .await
    }

    async fn get_range(
        &self,
        rel_path: &str,
        start: u64,
        len: u64,
    ) -> Result<Option<Bytes>, SaciError> {
        let path = self.resolve(rel_path)?;
        blocking(move || {
            let mut file = match std::fs::File::open(&path) {
                Ok(f) => f,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                Err(e) => return Err(SaciError::generic(format!("table read {path:?}: {e}"))),
            };
            let io = |e: std::io::Error| SaciError::generic(format!("table read {path:?}: {e}"));
            file.seek(SeekFrom::Start(start)).map_err(io)?;
            let mut buf = Vec::new();
            file.take(len).read_to_end(&mut buf).map_err(io)?;
            Ok(Some(Bytes::from(buf)))
        })
        .await
    }

    async fn put_bytes(&self, rel_path: &str, bytes: Vec<u8>) -> Result<(), SaciError> {
        let path = self.resolve(rel_path)?;
        blocking(move || {
            let tmp = write_temp(&path, &bytes)?;
            tmp.persist(&path)
                .map_err(|e| SaciError::generic(format!("table persist {path:?}: {e}")))?;
            Ok(())
        })
        .await
    }

    async fn put_if_not_exists(&self, rel_path: &str, bytes: Vec<u8>) -> Result<bool, SaciError> {
        let path = self.resolve(rel_path)?;
        blocking(move || {
            let tmp = write_temp(&path, &bytes)?;
            match tmp.persist_noclobber(&path) {
                Ok(_) => Ok(true),
                Err(e) if e.error.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
                Err(e) => Err(SaciError::generic(format!(
                    "table atomic persist {path:?}: {}",
                    e.error
                ))),
            }
        })
        .await
    }

    fn relative_to_root(&self, uri: &str) -> Option<String> {
        uri.strip_prefix(&self.location())
            .and_then(|rest| rest.strip_prefix('/'))
            .map(str::to_string)
    }

    fn location(&self) -> String {
        let absolute = std::path::absolute(&self.root).unwrap_or_else(|_| self.root.clone());
        file_uri(&absolute)
    }
}

/// Write `bytes` to a synced temp file in the directory `path` lands in,
/// creating the directory first.
fn write_temp(path: &Path, bytes: &[u8]) -> Result<tempfile::NamedTempFile, SaciError> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent)
        .map_err(|e| SaciError::generic(format!("table mkdir {parent:?}: {e}")))?;
    let mut tmp = tempfile::NamedTempFile::new_in(parent)
        .map_err(|e| SaciError::generic(format!("table temp file in {parent:?}: {e}")))?;
    tmp.write_all(bytes)
        .map_err(|e| SaciError::generic(format!("table write {path:?}: {e}")))?;
    tmp.as_file()
        .sync_all()
        .map_err(|e| SaciError::generic(format!("table sync {path:?}: {e}")))?;
    Ok(tmp)
}

/// Every file under `dir`, as `/`-joined paths relative to `root`.
pub(crate) fn collect_local_files(
    root: &Path,
    dir: &Path,
    out: &mut Vec<ListedFile>,
) -> Result<(), SaciError> {
    let entries = std::fs::read_dir(dir)
        .map_err(|e| SaciError::generic(format!("table read_dir {dir:?}: {e}")))?;
    for entry in entries {
        let entry = entry.map_err(|e| SaciError::generic(format!("table dir entry: {e}")))?;
        let path = entry.path();
        // A file that vanishes between the listing and the stat (a temp file
        // renamed away) is simply not part of the table.
        let Ok(meta) = std::fs::metadata(&path) else {
            continue;
        };
        if meta.is_dir() {
            collect_local_files(root, &path, out)?;
        } else if meta.is_file()
            && let Ok(rel) = path.strip_prefix(root)
        {
            let joined = rel
                .components()
                .map(|c| c.as_os_str().to_string_lossy())
                .collect::<Vec<_>>()
                .join("/");
            out.push(ListedFile {
                path: joined,
                last_modified_ms: modified_ms(&meta),
            });
        }
    }
    Ok(())
}

/// `base/rel` as an object key. `rel` is already the final key text (a Hive
/// directory is escaped once, by [`encode_hive_value`](crate::connector::partition::encode_hive_value)),
/// so it is parsed, never percent-encoded a second time.
///
/// # Errors
///
/// Returns [`SaciError::Generic`] when `rel` has an empty, `.` or `..` segment
/// or a control character.
#[cfg(feature = "connector-s3")]
pub(crate) fn join_encoded(
    base: &object_store::path::Path,
    rel: &str,
) -> Result<object_store::path::Path, SaciError> {
    let joined = if base.as_ref().is_empty() {
        rel.to_string()
    } else {
        format!("{}/{rel}", base.as_ref())
    };
    object_store::path::Path::parse(&joined)
        .map_err(|_| SaciError::generic(format!("S3: invalid object key '{rel}'")))
}

/// `object_store::ObjectStore`-backed table storage rooted at `prefix`.
#[cfg(feature = "connector-s3")]
#[derive(Clone)]
pub struct ObjectTableStorage {
    store: Arc<dyn object_store::ObjectStore>,
    prefix: object_store::path::Path,
    base_uri: String,
}

#[cfg(feature = "connector-s3")]
impl ObjectTableStorage {
    /// Create an object-store table storage rooted at `prefix`, whose absolute
    /// URI (`s3://bucket/prefix`) is `base_uri`.
    pub fn new(
        store: Arc<dyn object_store::ObjectStore>,
        prefix: impl Into<object_store::path::Path>,
        base_uri: impl Into<String>,
    ) -> Self {
        Self {
            store,
            prefix: prefix.into(),
            base_uri: base_uri.into(),
        }
    }

    fn full_path(&self, rel_path: &str) -> Result<object_store::path::Path, SaciError> {
        join_encoded(&self.prefix, rel_path)
    }

    /// `full` relative to the prefix.
    fn strip_prefix(&self, full: &object_store::path::Path) -> String {
        let pfx = self.prefix.as_ref().trim_matches('/');
        let s = full.as_ref();
        if pfx.is_empty() {
            s.to_string()
        } else if s == pfx {
            String::new()
        } else if let Some(rest) = s.strip_prefix(pfx).and_then(|r| r.strip_prefix('/')) {
            rest.to_string()
        } else {
            s.to_string()
        }
    }

    fn listed(&self, meta: &object_store::ObjectMeta) -> ListedFile {
        ListedFile {
            path: self.strip_prefix(&meta.location),
            last_modified_ms: meta.last_modified.timestamp_millis(),
        }
    }
}

#[cfg(feature = "connector-s3")]
#[async_trait]
impl TableStorage for ObjectTableStorage {
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedFile>, SaciError> {
        use futures_util::StreamExt as _;
        let full_prefix = self.full_path(prefix)?;
        let mut stream = self.store.list(Some(&full_prefix));
        let mut out = Vec::new();
        while let Some(meta) = stream.next().await {
            let meta =
                meta.map_err(|e| SaciError::generic(format!("table list {full_prefix}: {e}")))?;
            if meta.size > 0 {
                out.push(self.listed(&meta));
            }
        }
        out.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(out)
    }

    async fn list_from(&self, prefix: &str, after: &str) -> Result<Vec<ListedFile>, SaciError> {
        use futures_util::StreamExt as _;
        let full_prefix = self.full_path(prefix)?;
        let offset = self.full_path(after)?;
        let mut stream = self.store.list_with_offset(Some(&full_prefix), &offset);
        let mut out = Vec::new();
        while let Some(meta) = stream.next().await {
            let meta =
                meta.map_err(|e| SaciError::generic(format!("table list {full_prefix}: {e}")))?;
            if meta.size > 0 {
                out.push(self.listed(&meta));
            }
        }
        out.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(out)
    }

    async fn get_bytes(&self, rel_path: &str) -> Result<Option<Bytes>, SaciError> {
        use object_store::ObjectStoreExt as _;
        let path = self.full_path(rel_path)?;
        match self.store.get(&path).await {
            Ok(res) => res
                .bytes()
                .await
                .map(Some)
                .map_err(|e| SaciError::generic(format!("table read {path}: {e}"))),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(SaciError::generic(format!("table get {path}: {e}"))),
        }
    }

    async fn get_range(
        &self,
        rel_path: &str,
        start: u64,
        len: u64,
    ) -> Result<Option<Bytes>, SaciError> {
        use object_store::ObjectStoreExt as _;
        let path = self.full_path(rel_path)?;
        match self.store.get_range(&path, start..start + len).await {
            Ok(bytes) => Ok(Some(bytes)),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(SaciError::generic(format!("table get {path}: {e}"))),
        }
    }

    async fn put_bytes(&self, rel_path: &str, bytes: Vec<u8>) -> Result<(), SaciError> {
        use object_store::{ObjectStoreExt as _, PutPayload};
        let path = self.full_path(rel_path)?;
        self.store
            .put(&path, PutPayload::from(Bytes::from(bytes)))
            .await
            .map(|_| ())
            .map_err(|e| SaciError::generic(format!("table put {path}: {e}")))
    }

    async fn put_if_not_exists(&self, rel_path: &str, bytes: Vec<u8>) -> Result<bool, SaciError> {
        use object_store::{PutMode, PutOptions, PutPayload};
        let path = self.full_path(rel_path)?;
        match self
            .store
            .put_opts(
                &path,
                PutPayload::from(Bytes::from(bytes)),
                PutOptions::from(PutMode::Create),
            )
            .await
        {
            Ok(_) => Ok(true),
            Err(object_store::Error::AlreadyExists { .. }) => Ok(false),
            Err(e) => Err(SaciError::generic(format!("table atomic put {path}: {e}"))),
        }
    }

    fn relative_to_root(&self, uri: &str) -> Option<String> {
        let base = self.base_uri.trim_end_matches('/');
        uri.strip_prefix(base)
            .and_then(|rest| rest.strip_prefix('/'))
            .map(str::to_string)
    }

    fn location(&self) -> String {
        self.base_uri.trim_end_matches('/').to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_uri_formats() {
        assert_eq!(file_uri(Path::new("/tmp/t")), "file:///tmp/t");
        if cfg!(windows) {
            assert_eq!(file_uri(Path::new(r"C:\x\y")), "file:///C:/x/y");
        }
    }

    #[tokio::test]
    async fn a_path_that_leaves_the_root_is_refused() {
        let dir = tempfile::TempDir::new().expect("temp dir");
        let storage = LocalTableStorage::new(dir.path());
        for rel in ["../x", "a/../../x", "a//b", "./a"] {
            let err = storage.get_bytes(rel).await.expect_err(rel);
            assert!(err.message().contains("escapes the table root"), "{err}");
        }
        if cfg!(windows) {
            for rel in [r"a\..\..\x", "C:/x", "a:b"] {
                storage.get_bytes(rel).await.expect_err(rel);
            }
        }
        assert!(storage.get_bytes("missing/file").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn local_storage_lists_ranges_and_resolves_uris() {
        let dir = tempfile::TempDir::new().expect("temp dir");
        let storage = LocalTableStorage::new(dir.path());
        storage
            .put_bytes("a/one.bin", b"0123456789".to_vec())
            .await
            .unwrap();
        storage.put_bytes("a/two.bin", b"x".to_vec()).await.unwrap();
        assert!(
            !storage
                .put_if_not_exists("a/one.bin", b"y".to_vec())
                .await
                .unwrap()
        );

        let all = storage.list_prefix("a").await.unwrap();
        assert_eq!(
            all.iter().map(|f| f.path.as_str()).collect::<Vec<_>>(),
            ["a/one.bin", "a/two.bin"]
        );
        assert!(all.iter().all(|f| f.last_modified_ms > 0));
        let after = storage.list_from("a", "a/one.bin").await.unwrap();
        assert_eq!(after.len(), 1);
        assert_eq!(after[0].path, "a/two.bin");

        let range = storage.get_range("a/one.bin", 2, 4).await.unwrap().unwrap();
        assert_eq!(&range[..], b"2345");

        let uri = format!("{}/a/two.bin", storage.location());
        assert_eq!(storage.relative_to_root(&uri).as_deref(), Some("a/two.bin"));
        assert_eq!(storage.relative_to_root("file:///elsewhere/a.bin"), None);
    }
}
