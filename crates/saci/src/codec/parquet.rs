//! The `parquet` byte format for SACI.
//!
//! Parquet is self-describing, so [`ParquetCodec`] reads its schema from
//! the file footer unless the config declared one, which becomes a column
//! projection pushed into the reader. It is also the only format that reports
//! `estimated_rows`, summed from row-group metadata without reading any data.
//! Writes default to Snappy compression and can be configured for Zstd, Gzip,
//! LZ4, Brotli, or Uncompressed output, row-group sizing, dictionary encoding,
//! page statistics, and bloom filters.
//!
//! The message surface is one whole file per payload, so the shape is
//! `PerBatch`: a Parquet file's footer is what makes it readable, and a
//! payload has to carry it.
//!
//! ```kdl
//! codec "pq" format="parquet" {
//!     config compression="zstd" max_row_group_size=65536
//! }
//!
//! source "trades" connector="file" codec="pq" component="Trade" {
//!     config path="/data/trades.parquet"
//! }
//! ```

#![deny(missing_docs)]

mod codec;

pub use codec::{ParquetCodec, ParquetCodecFactory, ParquetCompression, ParquetStatistics};
