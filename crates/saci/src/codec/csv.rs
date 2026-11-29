//! The `csv` byte format for SACI.
//!
//! CSV carries no schema, so [`CsvCodec`] requires a declared one on the
//! read side and writes exactly the schema it is handed on the write side.
//! Supports `has_headers` (stream surface), `delimiter`, `quote`, `escape`,
//! `comment`, `null_value`, `null_regex`, and `truncated_rows`.
//!
//! ```kdl
//! codec "tsv_fmt" format="csv" {
//!     config has_headers=#true delimiter="\t" null_value="\\N"
//! }
//!
//! source "orders" connector="file" component="Order" codec="tsv_fmt" {
//!     config {
//!         path "/data/orders.tsv"
//!     }
//! }
//! ```

#![deny(missing_docs)]

mod codec;

pub use codec::{CsvCodec, CsvCodecFactory};
