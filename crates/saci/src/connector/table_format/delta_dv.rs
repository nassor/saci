//! Delta Lake deletion vectors: the descriptor a `add`/`remove` action carries,
//! Z85, and loading the bitmap of deleted row positions.

use bytes::Bytes;
use roaring::{RoaringBitmap, RoaringTreemap};
use serde::{Deserialize, Serialize};

use super::TableStorage;
use crate::error::SaciError;

/// The magic opening a portable (little-endian) serialized bitmap array.
const DV_MAGIC: u32 = 1_681_511_377;
/// The magic opening a native (big-endian) bitmap array, which the Delta
/// protocol's own inline example uses.
const DV_MAGIC_NATIVE: u32 = 1_681_511_376;

const Z85: &[u8; 85] =
    b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#";

/// Where a file's deleted rows are kept (`add.deletionVector`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeletionVectorDescriptor {
    /// `u` (a file named by a relative UUID), `i` (inline) or `p` (an absolute path).
    pub storage_type: String,
    /// Z85 text: the inline bitmap, a UUID with its prefix, or a path.
    pub path_or_inline_dv: String,
    /// Byte offset of the bitmap inside its file, when not at the start.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offset: Option<i32>,
    /// Size of the serialized bitmap in bytes.
    pub size_in_bytes: i32,
    /// Number of deleted rows.
    pub cardinality: i64,
}

impl DeletionVectorDescriptor {
    /// The id the replay key of the file uses: `<storageType><pathOrInlineDv>`
    /// plus `@<offset>` when an offset is present.
    #[must_use]
    pub fn unique_id(&self) -> String {
        match self.offset {
            Some(off) => format!("{}{}@{off}", self.storage_type, self.path_or_inline_dv),
            None => format!("{}{}", self.storage_type, self.path_or_inline_dv),
        }
    }
}

/// Z85-decode `text` (a multiple of five characters) to bytes.
pub(crate) fn z85_decode(text: &str) -> Result<Vec<u8>, SaciError> {
    let bytes = text.as_bytes();
    if !bytes.len().is_multiple_of(5) {
        return Err(SaciError::generic(format!(
            "delta: deletion vector text '{text}' is not a multiple of 5 characters"
        )));
    }
    let mut out = Vec::with_capacity(bytes.len() / 5 * 4);
    for chunk in bytes.as_chunks::<5>().0 {
        let mut value: u32 = 0;
        for &c in chunk.iter() {
            let digit = Z85.iter().position(|&z| z == c).ok_or_else(|| {
                SaciError::generic(format!(
                    "delta: deletion vector text has the character '{}' outside Z85",
                    c as char
                ))
            })?;
            value = value
                .checked_mul(85)
                .and_then(|v| v.checked_add(digit as u32))
                .ok_or_else(|| SaciError::generic("delta: deletion vector Z85 group overflows"))?;
        }
        out.extend_from_slice(&value.to_be_bytes());
    }
    Ok(out)
}

/// The file a `u`-type descriptor names: `<prefix>/deletion_vector_<uuid>.bin`.
fn uuid_path(path_or_inline: &str) -> Result<String, SaciError> {
    let split = path_or_inline
        .len()
        .checked_sub(20)
        .filter(|&at| path_or_inline.is_char_boundary(at))
        .ok_or_else(|| {
            SaciError::generic(format!(
                "delta: deletion vector path '{path_or_inline}' is shorter than its UUID"
            ))
        })?;
    let (prefix, encoded) = path_or_inline.split_at(split);
    let raw = z85_decode(encoded)?;
    let uuid = uuid::Uuid::from_slice(&raw)
        .map_err(|e| SaciError::generic(format!("delta: deletion vector UUID: {e}")))?;
    let name = format!("deletion_vector_{}.bin", uuid.hyphenated());
    Ok(if prefix.is_empty() {
        name
    } else {
        format!("{prefix}/{name}")
    })
}

fn be_u32(data: &[u8], at: usize) -> Option<u32> {
    let raw = data.get(at..at.checked_add(4)?)?;
    Some(u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]))
}

/// Decode a bitmap array in either layout, told apart by its magic number.
///
/// - Portable: magic (LE), then a 64-bit Roaring treemap.
/// - Native: magic (BE), a BE bitmap count, then for each bitmap a BE byte size
///   and a 32-bit Roaring bitmap; bitmap `i` holds the values whose high 32 bits
///   are `i`.
fn bitmap(data: &[u8], what: &str) -> Result<RoaringTreemap, SaciError> {
    let bad = |detail: &str| SaciError::generic(format!("delta: deletion vector {what}: {detail}"));
    let portable = data
        .get(..4)
        .map(|m| u32::from_le_bytes([m[0], m[1], m[2], m[3]]));
    if portable == Some(DV_MAGIC) {
        return RoaringTreemap::deserialize_from(&data[4..]).map_err(|e| bad(&e.to_string()));
    }
    if be_u32(data, 0) != Some(DV_MAGIC_NATIVE) {
        return Err(bad("has the wrong magic number"));
    }
    let count = be_u32(data, 4).ok_or_else(|| bad("is truncated"))?;
    let mut at = 8usize;
    let mut maps = Vec::new();
    for high in 0..count {
        let size = be_u32(data, at).ok_or_else(|| bad("is truncated"))? as usize;
        at += 4;
        let end = at
            .checked_add(size)
            .filter(|&end| end <= data.len())
            .ok_or_else(|| bad("is truncated"))?;
        let map =
            RoaringBitmap::deserialize_from(&data[at..end]).map_err(|e| bad(&e.to_string()))?;
        maps.push((high, map));
        at = end;
    }
    Ok(RoaringTreemap::from_bitmaps(maps))
}

/// Load the row positions `desc` marks deleted.
///
/// # Errors
///
/// Returns [`SaciError::Generic`] when the descriptor, its file or the bitmap
/// is malformed, a checksum or the cardinality disagrees, or an absolute path
/// lies outside the table root.
pub(crate) async fn load_deletion_vector(
    storage: &dyn TableStorage,
    desc: &DeletionVectorDescriptor,
) -> Result<RoaringTreemap, SaciError> {
    let size = usize::try_from(desc.size_in_bytes)
        .map_err(|_| SaciError::generic("delta: deletion vector has a negative size"))?;
    let treemap = if desc.storage_type == "i" {
        let mut bytes = z85_decode(&desc.path_or_inline_dv)?;
        bytes.truncate(size);
        bitmap(&bytes, "inline bitmap")?
    } else {
        let rel = match desc.storage_type.as_str() {
            "u" => uuid_path(&desc.path_or_inline_dv)?,
            "p" => storage
                .relative_to_root(&desc.path_or_inline_dv)
                .ok_or_else(|| {
                    SaciError::generic(format!(
                        "delta: deletion vector file '{}' is outside the table root",
                        desc.path_or_inline_dv
                    ))
                })?,
            other => {
                return Err(SaciError::generic(format!(
                    "delta: deletion vector storage type '{other}' is not supported"
                )));
            }
        };
        let start = desc.offset.map_or(1, |o| o.max(0) as u64);
        let framed = storage
            .get_range(&rel, start, 4 + size as u64 + 4)
            .await?
            .ok_or_else(|| {
                SaciError::generic(format!("delta: deletion vector file {rel} is missing"))
            })?;
        let data = unframe(&framed, size, &rel)?;
        bitmap(data, &rel)?
    };
    if i64::try_from(treemap.len()).ok() != Some(desc.cardinality) {
        return Err(SaciError::generic(format!(
            "delta: deletion vector holds {} rows but its descriptor says {}",
            treemap.len(),
            desc.cardinality
        )));
    }
    Ok(treemap)
}

/// Check the framing of a deletion vector file entry — a big-endian size, the
/// data, and a big-endian CRC-32 of the data — and return the data.
fn unframe<'a>(framed: &'a Bytes, size: usize, what: &str) -> Result<&'a [u8], SaciError> {
    if framed.len() != 4 + size + 4 {
        return Err(SaciError::generic(format!(
            "delta: deletion vector file {what} is truncated"
        )));
    }
    let stated = u32::from_be_bytes([framed[0], framed[1], framed[2], framed[3]]) as usize;
    if stated != size {
        return Err(SaciError::generic(format!(
            "delta: deletion vector file {what} frames {stated} bytes but its descriptor says {size}"
        )));
    }
    let data = &framed[4..4 + size];
    let tail = &framed[4 + size..];
    let stored = u32::from_be_bytes([tail[0], tail[1], tail[2], tail[3]]);
    let mut crc = flate2::Crc::new();
    crc.update(data);
    if crc.sum() != stored {
        return Err(SaciError::generic(format!(
            "delta: deletion vector file {what} fails its checksum"
        )));
    }
    Ok(data)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connector::table_format::LocalTableStorage;

    #[tokio::test]
    async fn spec_examples_decode() {
        let dir = tempfile::TempDir::new().expect("temp dir");
        let storage = LocalTableStorage::new(dir.path());
        // The protocol's own inline example: the native layout.
        let native = DeletionVectorDescriptor {
            storage_type: "i".into(),
            path_or_inline_dv: "wi5b=000010000siXQKl0rr91000f55c8Xg0@@D72lkbi5=-{L".into(),
            offset: None,
            size_in_bytes: 40,
            cardinality: 6,
        };
        let rows = load_deletion_vector(&storage, &native)
            .await
            .expect("native");
        assert_eq!(rows.iter().collect::<Vec<_>>(), [3, 4, 7, 11, 18, 29]);
        let inline = DeletionVectorDescriptor {
            storage_type: "i".into(),
            path_or_inline_dv: "^Bg9^0rr910000000000iXQKl0rr91000f55c8Xg0@@D72lkbi5=-{L".into(),
            offset: None,
            size_in_bytes: 44,
            cardinality: 6,
        };
        let rows = load_deletion_vector(&storage, &inline)
            .await
            .expect("inline");
        assert_eq!(rows.iter().collect::<Vec<_>>(), [3, 4, 7, 11, 18, 29]);

        assert_eq!(
            uuid_path("ab^-aqEH.-t@S}K{vb[*k^").unwrap(),
            "ab/deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin"
        );
        assert_eq!(
            uuid_path("^-aqEH.-t@S}K{vb[*k^").unwrap(),
            "deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin"
        );
        assert_eq!(
            DeletionVectorDescriptor {
                offset: Some(7),
                ..inline.clone()
            }
            .unique_id(),
            "i^Bg9^0rr910000000000iXQKl0rr91000f55c8Xg0@@D72lkbi5=-{L@7"
        );
    }

    #[tokio::test]
    async fn a_file_vector_checks_framing_and_checksum() {
        let dir = tempfile::TempDir::new().expect("temp dir");
        let storage = LocalTableStorage::new(dir.path());
        let mut map = RoaringTreemap::new();
        map.extend([1u64, 5, 9]);
        let mut data = DV_MAGIC.to_le_bytes().to_vec();
        map.serialize_into(&mut data).unwrap();
        let mut crc = flate2::Crc::new();
        crc.update(&data);
        let mut file = vec![1u8];
        file.extend((data.len() as u32).to_be_bytes());
        file.extend(&data);
        file.extend(crc.sum().to_be_bytes());
        storage
            .put_bytes("dv/vector.bin", file.clone())
            .await
            .unwrap();

        // A `p` descriptor: an absolute URI under the root.
        let uri = format!("{}/dv/vector.bin", storage.location());
        let desc = DeletionVectorDescriptor {
            storage_type: "p".into(),
            path_or_inline_dv: uri,
            offset: Some(1),
            size_in_bytes: data.len() as i32,
            cardinality: 3,
        };
        let rows = load_deletion_vector(&storage, &desc)
            .await
            .expect("file vector");
        assert_eq!(rows.iter().collect::<Vec<_>>(), [1, 5, 9]);

        let outside = DeletionVectorDescriptor {
            path_or_inline_dv: "file:///elsewhere/v.bin".into(),
            ..desc.clone()
        };
        let err = load_deletion_vector(&storage, &outside).await.unwrap_err();
        assert!(err.message().contains("outside the table root"), "{err}");

        let last = file.len() - 1;
        file[last] ^= 0xff;
        storage.put_bytes("dv/vector.bin", file).await.unwrap();
        let err = load_deletion_vector(&storage, &desc).await.unwrap_err();
        assert!(err.message().contains("checksum"), "{err}");
    }
}
