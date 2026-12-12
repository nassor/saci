//! `#[derive(Component)]` traces a `serde_bytes` field as one Arrow `Binary`
//! cell per row, and a plain `Vec<u8>` as a list of bytes.

#![cfg(feature = "derive")]

use saci::arrow_schema::DataType;
use saci::prelude::*;

#[derive(Component, serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq)]
pub struct Blob {
    pub id: i64,
    #[serde(with = "serde_bytes")]
    pub data: Vec<u8>,
    pub plain: Vec<u8>,
}

#[test]
fn traces_a_serde_bytes_field_as_binary_and_a_plain_one_as_a_list_of_bytes() {
    let schema = Blob::schema();

    assert_eq!(
        schema.field_with_name("data").expect("data").data_type(),
        &DataType::Binary
    );
    let DataType::List(item) = schema.field_with_name("plain").expect("plain").data_type() else {
        panic!("`plain` is not a list: {schema:?}");
    };
    assert_eq!(item.data_type(), &DataType::UInt8);
}

#[test]
fn round_trips_byte_columns_through_a_record_batch() {
    let rows = vec![
        Blob {
            id: 1,
            data: vec![0, 1, 2, 255],
            plain: vec![7, 8],
        },
        Blob {
            id: 2,
            data: Vec::new(),
            plain: Vec::new(),
        },
    ];

    let batch = Blob::to_record_batch(&rows).expect("encodes");

    assert_eq!(Blob::from_record_batch(&batch).expect("decodes"), rows);
}
