//! The `avro` byte format for SACI.
//!
//! Both surfaces are implemented. The stream surface is an Avro **object
//! container file**: a header carrying the schema, then compressed blocks of
//! records. The message surface is one Avro record per payload, which is what a
//! Kafka topic or a TCP frame carries.
//!
//! A container file describes itself, so [`AvroCodec`] takes the file's
//! schema when reading one unless the config declared one, which projects the
//! file down to those columns; writing takes the schema it is handed.
//! Everything on the message surface uses the declared schema: a payload
//! carries a fingerprint, not a schema.
//!
//! Avro is a wider type system than Arrow in one direction and a narrower one in
//! the other: `int8`, `uint8` and `uint16` all travel as Avro `int`. A decoded
//! batch is therefore cast to the declared columns, so a declared `int8`
//! narrows back and a value that does not fit is an error rather than a silent
//! null.
//!
//! `compression` applies to the container-file writer only. `null`, `deflate`,
//! `snappy` and `zstd` are written and read; a file written elsewhere with
//! `bzip2` or `xz` fails on read naming the codec.
//!
//! Message framing is detected per payload rather than fixed by config. A
//! payload starting `0xC3 0x01` is Avro single-object encoding and is always
//! accepted. One starting `0x00` carries a registry id: with `registry_url` set
//! it is a Confluent id (`0x00` and a 4-byte id) or an Apicurio one (`0x00` and
//! a 4- or 8-byte id) whose writer schema is fetched from the registry, and
//! with only `schema_id` set it is decoded under the declared schema; with
//! neither it is rejected naming both options. With `registry_url` set, a
//! payload starting `0x03 0x00` is AWS Glue framing, a 16-byte schema version
//! UUID after those two bytes. One stream may mix framings, though every
//! record inside one payload shares that payload's framing.
//!
//! Writing emits registry framing under the id the registry returns for the
//! batch's schema when `registry_url` is set, Confluent framing under
//! `schema_id` when only that is set, and single-object framing with a Rabin
//! fingerprint of the schema otherwise. A single-object producer and its
//! consumer must declare the same columns, because the fingerprint is over the
//! schema itself.
//!
//! ```kdl
//! codec "avro_fmt" format="avro" {
//!     config schema_id=42
//! }
//!
//! source "orders_file" connector="file" component="Order" codec="avro_fmt" {
//!     config path="/data/orders.avro"
//! }
//!
//! sink "orders_topic" connector="kafka" component="Order" codec="avro_fmt" {
//!     config brokers="localhost:9092" topic="orders" {
//!         field "id" type="int64" nullable=#false
//!     }
//! }
//! ```

#![deny(missing_docs)]

mod codec;
pub mod registry;

pub use codec::{AvroCodec, AvroCodecFactory, AvroCompression};
pub use registry::{
    ApicurioIdKind, CompatibilityMode, RegistryAuth, SchemaRegistryConfig, SchemaRegistryKind,
    check_avro_compatibility,
};
