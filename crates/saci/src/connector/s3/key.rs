//! The timestamped object key layout.

use chrono::{DateTime, Utc};
use object_store::path::Path;

use crate::connector::table_format::join_encoded;
use crate::error::SaciError;

/// `{prefix}/{YYYYMMDDTHHMMSS.mmmZ}-{NNNNNN}{suffix}`.
///
/// The timestamp is UTC and fixed-width, so key order is upload order, which is
/// what [`crate::connector::s3::source::S3Source`]'s sorted listing relies on to replay
/// objects in the order they were written. `seq` is the number of objects the
/// sink has uploaded so far, zero-padded to six digits, which keeps two objects
/// opened inside one millisecond distinct.
#[cfg(test)]
fn object_key(prefix: &str, suffix: &str, opened_at: DateTime<Utc>, seq: u64) -> Path {
    partitioned_object_key(prefix, "", suffix, opened_at, seq).expect("a test key parses")
}

/// `{prefix}/{partition_dir}/{YYYYMMDDTHHMMSS.mmmZ}-{NNNNNN}{suffix}` (omitting
/// `partition_dir` when empty).
///
/// `partition_dir` is the Hive directory as [`encode_hive_value`](crate::connector::partition::encode_hive_value)
/// wrote it, so it is already the final key text: the key keeps it as is rather
/// than percent-encoding it a second time.
///
/// # Errors
///
/// Returns [`SaciError::Generic`] when the directory or suffix does not form a
/// valid object key.
pub(crate) fn partitioned_object_key(
    prefix: &str,
    partition_dir: &str,
    suffix: &str,
    opened_at: DateTime<Utc>,
    seq: u64,
) -> Result<Path, SaciError> {
    let stem = format!(
        "{}-{seq:06}{suffix}",
        opened_at.format("%Y%m%dT%H%M%S%.3fZ")
    );
    let rel = if partition_dir.is_empty() {
        stem
    } else {
        format!("{}/{stem}", partition_dir.trim_matches('/'))
    };
    join_encoded(&Path::from(prefix), &rel)
}

#[cfg(test)]
mod tests {
    use super::*;

    use chrono::TimeZone;

    /// 2025-01-15T10:40:00.123Z, spelled out so the expected key is readable.
    fn opened() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2025, 1, 15, 10, 40, 0).unwrap() + chrono::Duration::milliseconds(123)
    }

    #[test]
    fn renders_the_documented_shape() {
        assert_eq!(
            object_key("orders", ".csv", opened(), 7).as_ref(),
            "orders/20250115T104000.123Z-000007.csv"
        );
        assert_eq!(
            object_key("", "", opened(), 0).as_ref(),
            "20250115T104000.123Z-000000"
        );
    }

    #[test]
    fn keys_one_millisecond_apart_sort_in_time_order() {
        let a = object_key("orders", ".csv", opened(), 0);
        let b = object_key(
            "orders",
            ".csv",
            opened() + chrono::Duration::milliseconds(1),
            0,
        );
        assert!(a.as_ref() < b.as_ref());
    }

    #[test]
    fn same_timestamp_keys_sort_by_seq() {
        let a = object_key("orders", ".csv", opened(), 0);
        let b = object_key("orders", ".csv", opened(), 1);
        assert!(a.as_ref() < b.as_ref());
    }

    #[test]
    fn a_key_crossing_a_second_boundary_sorts_after_one_before_it() {
        let a = object_key(
            "orders",
            ".csv",
            opened() + chrono::Duration::milliseconds(999),
            9,
        );
        let b = object_key("orders", ".csv", opened() + chrono::Duration::seconds(1), 0);
        assert!(a.as_ref() < b.as_ref());
    }

    #[test]
    fn partitioned_key_is_single_encoded() {
        let key = partitioned_object_key("p", "cat=a%2Fb", "", opened(), 0).unwrap();
        assert_eq!(key.as_ref(), "p/cat=a%2Fb/20250115T104000.123Z-000000");
        // A directory the hive escaping wrote keeps `#`-free, `%`-escaped text.
        let key = partitioned_object_key("", "cat=a%23b", ".csv", opened(), 7).unwrap();
        assert_eq!(key.as_ref(), "cat=a%23b/20250115T104000.123Z-000007.csv");
        partitioned_object_key("p", "../x", "", opened(), 0).expect_err("no path traversal");
    }
}
