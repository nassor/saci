//! Whole-batch payload and field-level Arrow [`RecordBatch`] encryption.

use std::collections::HashSet;
use std::io::Cursor;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BinaryArray, RecordBatch, StringArray};
use arrow_buffer::{Buffer, NullBufferBuilder, OffsetBuffer, ScalarBuffer};
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;

use crate::crypto::cell;
use crate::crypto::envelope::Cipher;
use crate::error::SaciError;
use crate::io::CorruptRecord;

/// Column name used on the wire when [`EncryptionMode::Payload`] is active.
pub const PAYLOAD_COLUMN: &str = "__saci_encrypted_payload";

/// Wire representation of encrypted columns or payloads.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum FieldEncoding {
    /// Store ciphertext envelopes as Arrow `Binary` (`DataType::Binary`).
    #[default]
    Binary,
    /// Store base64-encoded ciphertext envelopes as Arrow `Utf8` (`DataType::Utf8`).
    Base64Utf8,
}

impl FieldEncoding {
    pub(crate) const fn wire_type(self) -> DataType {
        match self {
            Self::Binary => DataType::Binary,
            Self::Base64Utf8 => DataType::Utf8,
        }
    }
}

/// How [`EncryptingSink`](crate::crypto::EncryptingSink) and
/// [`DecryptingSource`](crate::crypto::DecryptingSource) transform batches.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EncryptionMode {
    /// Encrypt only the named fields per row, leaving all other columns untouched.
    Fields {
        /// Plaintext column names to encrypt.
        fields: Vec<String>,
        /// Wire encoding for encrypted columns.
        encoding: FieldEncoding,
    },
    /// Encrypt the entire [`RecordBatch`] (as Arrow IPC stream bytes) into a
    /// single ciphertext envelope column named [`PAYLOAD_COLUMN`].
    Payload {
        /// Wire encoding for the ciphertext payload column.
        encoding: FieldEncoding,
    },
}

impl EncryptionMode {
    /// Encrypt `fields` as [`FieldEncoding::Binary`] columns.
    pub fn fields<I, S>(fields: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self::Fields {
            fields: fields.into_iter().map(Into::into).collect(),
            encoding: FieldEncoding::Binary,
        }
    }

    /// Encrypt `fields` with an explicit [`FieldEncoding`].
    pub fn fields_with_encoding<I, S>(fields: I, encoding: FieldEncoding) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self::Fields {
            fields: fields.into_iter().map(Into::into).collect(),
            encoding,
        }
    }

    /// Encrypt the whole batch as [`FieldEncoding::Binary`].
    pub const fn payload() -> Self {
        Self::Payload {
            encoding: FieldEncoding::Binary,
        }
    }

    /// Encrypt the whole batch with an explicit [`FieldEncoding`].
    pub const fn payload_with_encoding(encoding: FieldEncoding) -> Self {
        Self::Payload { encoding }
    }
}

/// Derive the wire Arrow [`Schema`] corresponding to `plain` and `mode`.
///
/// # Errors
///
/// Returns [`SaciError::Configuration`] when `EncryptionMode::Fields` names no
/// fields, names a duplicate field, or names a field absent from `plain`.
pub fn wire_schema(plain: &Schema, mode: &EncryptionMode) -> Result<Arc<Schema>, SaciError> {
    match mode {
        EncryptionMode::Payload { encoding } => Ok(Arc::new(Schema::new(vec![Field::new(
            PAYLOAD_COLUMN,
            encoding.wire_type(),
            false,
        )]))),
        EncryptionMode::Fields { fields, encoding } => {
            let targets = validate_field_targets(plain, fields)?;
            let mapped: Vec<Field> = plain
                .fields()
                .iter()
                .map(|field| {
                    if targets.contains(field.name().as_str()) {
                        Field::new(field.name(), encoding.wire_type(), field.is_nullable())
                    } else {
                        field.as_ref().clone()
                    }
                })
                .collect();
            Ok(Arc::new(Schema::new(mapped)))
        }
    }
}

fn validate_field_targets<'a>(
    plain: &Schema,
    fields: &'a [String],
) -> Result<HashSet<&'a str>, SaciError> {
    if fields.is_empty() {
        return Err(SaciError::configuration(
            "crypto: EncryptionMode::Fields requires at least one field name",
        ));
    }
    let mut targets = HashSet::with_capacity(fields.len());
    for name in fields {
        if !targets.insert(name.as_str()) {
            return Err(SaciError::configuration(format!(
                "crypto: duplicate encrypted field '{name}'"
            )));
        }
        if plain.index_of(name).is_err() {
            return Err(SaciError::configuration(format!(
                "crypto: encrypted field '{name}' does not exist in schema"
            )));
        }
    }
    Ok(targets)
}

/// Encrypt `batch` according to `mode`, producing a [`RecordBatch`] conforming to `wire_schema`.
///
/// # Errors
///
/// Returns [`SaciError`] if `mode` validation fails, cell encoding fails, or
/// AEAD sealing fails.
pub fn encrypt_batch(
    batch: &RecordBatch,
    wire_schema: &Arc<Schema>,
    cipher: &Cipher,
    mode: &EncryptionMode,
) -> Result<RecordBatch, SaciError> {
    match mode {
        EncryptionMode::Payload { encoding } => {
            if batch.num_rows() == 0 {
                return Ok(RecordBatch::new_empty(Arc::clone(wire_schema)));
            }
            let mut ipc = Vec::new();
            let mut writer = StreamWriter::try_new(&mut ipc, &batch.schema())
                .map_err(|e| SaciError::generic(format!("crypto: batch IPC writer: {e}")))?;
            writer
                .write(batch)
                .map_err(|e| SaciError::generic(format!("crypto: batch IPC write: {e}")))?;
            writer
                .finish()
                .map_err(|e| SaciError::generic(format!("crypto: batch IPC finish: {e}")))?;

            let col: ArrayRef = match encoding {
                FieldEncoding::Binary => {
                    let sealed = cipher.encrypt(&ipc, b"saci:batch")?;
                    Arc::new(BinaryArray::from(vec![Some(sealed.as_slice())]))
                }
                FieldEncoding::Base64Utf8 => {
                    let sealed = cipher.encrypt_base64(&ipc, b"saci:batch")?;
                    Arc::new(StringArray::from(vec![Some(sealed.as_str())]))
                }
            };
            RecordBatch::try_new(Arc::clone(wire_schema), vec![col])
                .map_err(|e| SaciError::generic(format!("crypto: build encrypted batch: {e}")))
        }
        EncryptionMode::Fields { fields, encoding } => {
            let targets = validate_field_targets(&batch.schema(), fields)?;
            let mut columns: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns());
            for (idx, field) in batch.schema().fields().iter().enumerate() {
                let col = batch.column(idx);
                if !targets.contains(field.name().as_str()) {
                    columns.push(Arc::clone(col));
                    continue;
                }
                let aad = field_aad(field.name());
                let encrypted_col = encrypt_column(col, cipher, &aad, *encoding)?;
                columns.push(encrypted_col);
            }
            RecordBatch::try_new(Arc::clone(wire_schema), columns)
                .map_err(|e| SaciError::generic(format!("crypto: build encrypted batch: {e}")))
        }
    }
}

/// Decrypt `batch` according to `mode`, restoring `plain_schema`.
///
/// # Errors
///
/// Returns [`SaciError`] if the wire payload is malformed, fails AEAD
/// authentication, or violates non-null constraints in `plain_schema`.
pub fn decrypt_batch(
    batch: &RecordBatch,
    plain_schema: &Arc<Schema>,
    cipher: &Cipher,
    mode: &EncryptionMode,
) -> Result<RecordBatch, SaciError> {
    match mode {
        EncryptionMode::Payload { encoding } => {
            if batch.num_rows() == 0 {
                return Ok(RecordBatch::new_empty(Arc::clone(plain_schema)));
            }
            if batch.num_columns() != 1 || batch.schema().field(0).name() != PAYLOAD_COLUMN {
                return Err(SaciError::generic(format!(
                    "crypto: expected single '{PAYLOAD_COLUMN}' column in encrypted payload batch"
                )));
            }
            let wire = WireColumn::new(batch.column(0).as_ref(), *encoding)?;
            let mut opener = cipher.opener();
            let mut scratch = Vec::new();
            let mut decoded: Vec<RecordBatch> = Vec::with_capacity(batch.num_rows());
            for row in 0..batch.num_rows() {
                let envelope = wire
                    .envelope(row, &mut scratch)?
                    .ok_or_else(|| SaciError::generic("crypto: encrypted payload cell is null"))?;
                let ipc = opener.open(envelope, b"saci:batch")?;
                let mut reader = StreamReader::try_new(Cursor::new(ipc), None)
                    .map_err(|e| SaciError::generic(format!("crypto: batch IPC reader: {e}")))?;
                for item in &mut reader {
                    let b = item.map_err(|e| {
                        SaciError::generic(format!("crypto: batch IPC decode: {e}"))
                    })?;
                    if b.schema().fields() != plain_schema.fields() {
                        return Err(SaciError::generic(
                            "crypto: decrypted payload schema does not match declared schema",
                        ));
                    }
                    decoded.push(b);
                }
            }
            if decoded.is_empty() {
                return Ok(RecordBatch::new_empty(Arc::clone(plain_schema)));
            }
            if decoded.len() == 1 {
                return Ok(decoded.into_iter().next().expect("len == 1"));
            }
            arrow_select::concat::concat_batches(plain_schema, &decoded)
                .map_err(|e| SaciError::generic(format!("crypto: concat decrypted batches: {e}")))
        }
        EncryptionMode::Fields { fields, encoding } => {
            let targets = validate_field_targets(plain_schema, fields)?;
            if batch.num_columns() != plain_schema.fields().len() {
                return Err(SaciError::generic(
                    "crypto: encrypted batch column count does not match plain schema",
                ));
            }
            let mut columns: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns());
            for (idx, field) in plain_schema.fields().iter().enumerate() {
                let col = batch.column(idx);
                if !targets.contains(field.name().as_str()) {
                    columns.push(Arc::clone(col));
                    continue;
                }
                let aad = field_aad(field.name());
                let decrypted = decrypt_column(
                    col.as_ref(),
                    field.data_type(),
                    field.is_nullable(),
                    field.name(),
                    cipher,
                    &aad,
                    *encoding,
                )?;
                columns.push(decrypted);
            }
            RecordBatch::try_new(Arc::clone(plain_schema), columns)
                .map_err(|e| SaciError::generic(format!("crypto: build decrypted batch: {e}")))
        }
    }
}

/// Decrypt `batch` while isolating individual rows that fail AEAD authentication,
/// base64 decoding, or non-null checks into [`CorruptRecord`]s.
///
/// Structural schema errors (wrong column count or missing encrypted columns)
/// still return `Err`. When all rows fail decryption, an empty batch matching
/// `plain_schema` is returned alongside the collected corrupt records.
///
/// # Errors
///
/// Returns [`SaciError`] when `batch` lacks the expected wire schema structure or
/// concatenating surviving decrypted rows fails.
pub fn decrypt_batch_isolating_corrupt(
    batch: &RecordBatch,
    plain_schema: &Arc<Schema>,
    cipher: &Cipher,
    mode: &EncryptionMode,
) -> Result<(RecordBatch, Vec<CorruptRecord>), SaciError> {
    match decrypt_batch(batch, plain_schema, cipher, mode) {
        Ok(decrypted) => Ok((decrypted, Vec::new())),
        Err(batch_err) => {
            // A provider outage is not corruption: the rows would decrypt
            // moments later, so dropping them here would lose them.
            if batch.num_rows() == 0 || batch_err.is_retryable() {
                return Err(batch_err);
            }
            match mode {
                EncryptionMode::Payload { .. } => {
                    if batch.num_columns() != 1 || batch.schema().field(0).name() != PAYLOAD_COLUMN
                    {
                        return Err(batch_err);
                    }
                }
                EncryptionMode::Fields { fields, .. } => {
                    validate_field_targets(plain_schema, fields)?;
                    if batch.num_columns() != plain_schema.fields().len() {
                        return Err(batch_err);
                    }
                }
            }
            let mut good: Vec<RecordBatch> = Vec::with_capacity(batch.num_rows());
            let mut corrupt: Vec<CorruptRecord> = Vec::new();
            for row in 0..batch.num_rows() {
                let row_batch = batch.slice(row, 1);
                match decrypt_batch(&row_batch, plain_schema, cipher, mode) {
                    Ok(dec) => good.push(dec),
                    Err(e) if e.is_retryable() => return Err(e),
                    Err(e) => corrupt.push(CorruptRecord {
                        format: "crypto",
                        payload: extract_row_wire_bytes(batch, row, mode),
                        error: e.message().to_string(),
                    }),
                }
            }
            let out = if good.is_empty() {
                RecordBatch::new_empty(Arc::clone(plain_schema))
            } else if good.len() == 1 {
                good.into_iter().next().expect("len == 1")
            } else {
                arrow_select::concat::concat_batches(plain_schema, &good).map_err(|e| {
                    SaciError::generic(format!("crypto: concat decrypted batches: {e}"))
                })?
            };
            Ok((out, corrupt))
        }
    }
}

fn extract_row_wire_bytes(batch: &RecordBatch, row: usize, mode: &EncryptionMode) -> Vec<u8> {
    let raw_cell_bytes = |col: &dyn arrow_array::Array| -> Vec<u8> {
        if col.is_null(row) {
            return Vec::new();
        }
        if let Some(arr) = col.as_any().downcast_ref::<BinaryArray>() {
            arr.value(row).to_vec()
        } else if let Some(arr) = col.as_any().downcast_ref::<StringArray>() {
            arr.value(row).as_bytes().to_vec()
        } else {
            Vec::new()
        }
    };
    match mode {
        EncryptionMode::Payload { .. } => raw_cell_bytes(batch.column(0).as_ref()),
        EncryptionMode::Fields { fields, .. } => {
            if fields.len() == 1
                && let Ok(idx) = batch.schema().index_of(&fields[0])
            {
                return raw_cell_bytes(batch.column(idx).as_ref());
            }
            let mut out = Vec::new();
            for name in fields {
                if let Ok(idx) = batch.schema().index_of(name) {
                    if !out.is_empty() {
                        out.push(b';');
                    }
                    out.extend_from_slice(name.as_bytes());
                    out.push(b'=');
                    out.extend_from_slice(&raw_cell_bytes(batch.column(idx).as_ref()));
                }
            }
            out
        }
    }
}

fn field_aad(field_name: &str) -> Vec<u8> {
    format!("saci:field:{field_name}").into_bytes()
}

fn encrypt_column(
    col: &ArrayRef,
    cipher: &Cipher,
    aad: &[u8],
    encoding: FieldEncoding,
) -> Result<ArrayRef, SaciError> {
    let col = cell::sealable(col)?;
    let len = col.len();
    let mut sealer = cipher.sealer()?;
    let envelope_len = sealer.overhead() + col.data_type().primitive_width().unwrap_or(16);
    let mut offsets: Vec<i32> = Vec::with_capacity(len + 1);
    offsets.push(0);
    let mut nulls = NullBufferBuilder::new(len);
    let build_error = |e| SaciError::generic(format!("crypto: build encrypted column: {e}"));

    match encoding {
        FieldEncoding::Binary => {
            let mut sealed = Vec::with_capacity(len.saturating_mul(envelope_len));
            cell::for_each_cell(col.as_ref(), &mut |cell| {
                match cell {
                    Some(plain) => {
                        sealer.seal_into(plain, aad, &mut sealed)?;
                        nulls.append_non_null();
                    }
                    None => nulls.append_null(),
                }
                offsets.push(end_offset(sealed.len())?);
                Ok(())
            })?;
            let array = BinaryArray::try_new(
                OffsetBuffer::new(ScalarBuffer::from(offsets)),
                Buffer::from_vec(sealed),
                nulls.finish(),
            )
            .map_err(build_error)?;
            Ok(Arc::new(array))
        }
        FieldEncoding::Base64Utf8 => {
            let mut text = String::with_capacity(len.saturating_mul(envelope_len.div_ceil(3) * 4));
            let mut envelope = Vec::with_capacity(envelope_len);
            cell::for_each_cell(col.as_ref(), &mut |cell| {
                match cell {
                    Some(plain) => {
                        envelope.clear();
                        sealer.seal_into(plain, aad, &mut envelope)?;
                        STANDARD.encode_string(&envelope, &mut text);
                        nulls.append_non_null();
                    }
                    None => nulls.append_null(),
                }
                offsets.push(end_offset(text.len())?);
                Ok(())
            })?;
            let array = StringArray::try_new(
                OffsetBuffer::new(ScalarBuffer::from(offsets)),
                Buffer::from_vec(text.into_bytes()),
                nulls.finish(),
            )
            .map_err(build_error)?;
            Ok(Arc::new(array))
        }
    }
}

/// The end offset of the cell just sealed, which a 32-bit offset array must hold.
fn end_offset(len: usize) -> Result<i32, SaciError> {
    i32::try_from(len)
        .map_err(|_| SaciError::generic("crypto: encrypted column exceeds 2 GiB; split the batch"))
}

fn decrypt_column(
    col: &dyn Array,
    target_type: &DataType,
    nullable: bool,
    field_name: &str,
    cipher: &Cipher,
    aad: &[u8],
    encoding: FieldEncoding,
) -> Result<ArrayRef, SaciError> {
    let wire = WireColumn::new(col, encoding)?;
    let mut opener = cipher.opener();
    let mut text = Vec::new();
    cell::decode_column(target_type, col.len(), &mut |row, plain| match wire
        .envelope(row, &mut text)?
    {
        Some(envelope) => {
            opener.open_into(envelope, aad, plain)?;
            Ok(true)
        }
        None if nullable => Ok(false),
        None => Err(SaciError::generic(format!(
            "crypto: non-nullable encrypted field '{field_name}' received null at row {row}"
        ))),
    })
}

/// A wire column downcast once, so reading a cell costs no type dispatch.
enum WireColumn<'a> {
    Binary(&'a BinaryArray),
    Base64(&'a StringArray),
}

impl<'a> WireColumn<'a> {
    fn new(col: &'a dyn Array, encoding: FieldEncoding) -> Result<Self, SaciError> {
        match encoding {
            FieldEncoding::Binary => col
                .as_any()
                .downcast_ref::<BinaryArray>()
                .map(Self::Binary)
                .ok_or_else(|| {
                    SaciError::generic(format!(
                        "crypto: expected Binary column for encrypted field, got {:?}",
                        col.data_type()
                    ))
                }),
            FieldEncoding::Base64Utf8 => col
                .as_any()
                .downcast_ref::<StringArray>()
                .map(Self::Base64)
                .ok_or_else(|| {
                    SaciError::generic(format!(
                        "crypto: expected Utf8 column for base64 encrypted field, got {:?}",
                        col.data_type()
                    ))
                }),
        }
    }

    /// The ciphertext envelope of `row`, `None` for a null. A base64 cell is
    /// decoded into `scratch`.
    fn envelope<'s>(
        &'s self,
        row: usize,
        scratch: &'s mut Vec<u8>,
    ) -> Result<Option<&'s [u8]>, SaciError> {
        match self {
            Self::Binary(array) => Ok((!array.is_null(row)).then(|| array.value(row))),
            Self::Base64(array) => {
                if array.is_null(row) {
                    return Ok(None);
                }
                scratch.clear();
                STANDARD
                    .decode_vec(array.value(row).trim(), scratch)
                    .map_err(|e| {
                        SaciError::generic(format!("crypto: invalid base64 cell ciphertext: {e}"))
                    })?;
                Ok(Some(scratch.as_slice()))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{
        BooleanArray, Date32Array, Decimal128Array, Float64Array, Int32Array, Int64Array,
        ListArray, StringArray, TimestampMicrosecondArray,
    };
    use arrow_buffer::OffsetBuffer;
    use arrow_schema::TimeUnit;

    use super::*;
    use crate::crypto::keys::{KeyMaterial, StaticKeyProvider};

    fn test_cipher() -> Cipher {
        let provider =
            Arc::new(StaticKeyProvider::single("k1", KeyMaterial::generate().unwrap()).unwrap());
        Cipher::aes_256_gcm(provider)
    }

    #[test]
    fn field_encryption_round_trips_scalar_nested_and_nulls() {
        let cipher = test_cipher();
        let list_field = Arc::new(Field::new("item", DataType::Int32, true));
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("flag", DataType::Boolean, true),
            Field::new("name", DataType::Utf8, true),
            Field::new("score", DataType::Float64, true),
            Field::new("day", DataType::Date32, true),
            Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
            Field::new("amount", DataType::Decimal128(10, 2), true),
            Field::new("tags", DataType::List(Arc::clone(&list_field)), true),
        ]));

        let list_values = Int32Array::from(vec![Some(1), Some(2), None]);
        let offsets = OffsetBuffer::new(vec![0i32, 2, 2, 3].into());
        let list_arr = ListArray::new(list_field, offsets, Arc::new(list_values), None);

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(BooleanArray::from(vec![Some(true), None, Some(false)])),
                Arc::new(StringArray::from(vec![Some("alice"), None, Some("carol")])),
                Arc::new(Float64Array::from(vec![Some(1.5), Some(2.5), None])),
                Arc::new(Date32Array::from(vec![Some(19_000), None, Some(19_001)])),
                Arc::new(TimestampMicrosecondArray::from(vec![
                    Some(1_000_000),
                    None,
                    Some(2_000_000),
                ])),
                Arc::new(
                    Decimal128Array::from(vec![Some(12345), None, Some(-99)])
                        .with_precision_and_scale(10, 2)
                        .unwrap(),
                ),
                Arc::new(list_arr),
            ],
        )
        .unwrap();

        let targets = ["flag", "name", "score", "day", "ts", "amount", "tags"];
        for encoding in [FieldEncoding::Binary, FieldEncoding::Base64Utf8] {
            let mode = EncryptionMode::fields_with_encoding(targets, encoding);
            let wire = wire_schema(&schema, &mode).unwrap();
            let encrypted = encrypt_batch(&batch, &wire, &cipher, &mode).unwrap();
            assert_eq!(encrypted.schema().fields(), wire.fields());
            let decrypted = decrypt_batch(&encrypted, &schema, &cipher, &mode).unwrap();
            assert_eq!(decrypted, batch);
        }
    }

    #[test]
    fn column_swap_is_rejected_by_aad_binding() {
        let cipher = test_cipher();
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Utf8, false),
            Field::new("b", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec!["alpha"])),
                Arc::new(StringArray::from(vec!["beta"])),
            ],
        )
        .unwrap();
        let mode = EncryptionMode::fields(["a", "b"]);
        let wire = wire_schema(&schema, &mode).unwrap();
        let enc = encrypt_batch(&batch, &wire, &cipher, &mode).unwrap();

        // Swap columns `a` and `b` in the ciphertext batch.
        let swapped = RecordBatch::try_new(
            wire,
            vec![Arc::clone(enc.column(1)), Arc::clone(enc.column(0))],
        )
        .unwrap();
        assert!(decrypt_batch(&swapped, &schema, &cipher, &mode).is_err());
    }

    #[test]
    fn payload_mode_round_trips_whole_batch() {
        let cipher = test_cipher();
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![10, 20]))],
        )
        .unwrap();
        let mode = EncryptionMode::payload_with_encoding(FieldEncoding::Base64Utf8);
        let wire = wire_schema(&schema, &mode).unwrap();
        let enc = encrypt_batch(&batch, &wire, &cipher, &mode).unwrap();
        assert_eq!(enc.num_rows(), 1);
        let dec = decrypt_batch(&enc, &schema, &cipher, &mode).unwrap();
        assert_eq!(dec, batch);

        // Concatenating two encrypted 1-row payload batches into a 2-row wire batch restores all rows.
        let two_row_wire = arrow_select::concat::concat_batches(&wire, [&enc, &enc]).unwrap();
        let dec_two = decrypt_batch(&two_row_wire, &schema, &cipher, &mode).unwrap();
        let expected_two = arrow_select::concat::concat_batches(&schema, [&batch, &batch]).unwrap();
        assert_eq!(dec_two, expected_two);

        // Zero-row batch round-trips in both Payload and Fields modes.
        let empty = RecordBatch::new_empty(Arc::clone(&schema));
        let empty_enc = encrypt_batch(&empty, &wire, &cipher, &mode).unwrap();
        assert_eq!(empty_enc.num_rows(), 0);
        let empty_dec = decrypt_batch(&empty_enc, &schema, &cipher, &mode).unwrap();
        assert_eq!(empty_dec, empty);

        let f_mode = EncryptionMode::fields(["v"]);
        let f_wire = wire_schema(&schema, &f_mode).unwrap();
        let empty_f_enc = encrypt_batch(&empty, &f_wire, &cipher, &f_mode).unwrap();
        assert_eq!(
            decrypt_batch(&empty_f_enc, &schema, &cipher, &f_mode).unwrap(),
            empty
        );
    }

    #[test]
    fn malformed_wire_batches_and_types_are_rejected() {
        let cipher = test_cipher();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("secret", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(StringArray::from(vec!["top-secret"])),
            ],
        )
        .unwrap();

        // 1. Null cell in non-nullable encrypted field must fail.
        let b64_mode = EncryptionMode::fields_with_encoding(["secret"], FieldEncoding::Base64Utf8);
        let nullable_wire = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("secret", DataType::Utf8, true),
        ]));
        let null_wire = RecordBatch::try_new(
            Arc::clone(&nullable_wire),
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(StringArray::from(vec![None::<&str>])),
            ],
        )
        .unwrap();
        assert!(decrypt_batch(&null_wire, &schema, &cipher, &b64_mode).is_err());

        // 2. Invalid base64 ciphertext must fail.
        let bad_b64_wire = RecordBatch::try_new(
            nullable_wire,
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(StringArray::from(vec!["!!!not-base64!!!"])),
            ],
        )
        .unwrap();
        assert!(decrypt_batch(&bad_b64_wire, &schema, &cipher, &b64_mode).is_err());

        // 3. Wrong wire column type (Int64 where Binary expected) must fail.
        let bin_mode = EncryptionMode::fields(["secret"]);
        let wrong_col_type_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("secret", DataType::Int64, false),
        ]));
        let wrong_col_type = RecordBatch::try_new(
            wrong_col_type_schema,
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(Int64Array::from(vec![42])),
            ],
        )
        .unwrap();
        assert!(decrypt_batch(&wrong_col_type, &schema, &cipher, &bin_mode).is_err());

        // 4. Extra column on Payload wire batch must fail.
        let extra_schema = Arc::new(Schema::new(vec![
            Field::new(PAYLOAD_COLUMN, DataType::Binary, false),
            Field::new("extra", DataType::Int64, false),
        ]));
        let p_mode = EncryptionMode::payload();
        let p_wire = wire_schema(&schema, &p_mode).unwrap();
        let p_enc = encrypt_batch(&batch, &p_wire, &cipher, &p_mode).unwrap();
        let extra_wire = RecordBatch::try_new(
            extra_schema,
            vec![
                Arc::clone(p_enc.column(0)),
                Arc::new(Int64Array::from(vec![99])),
            ],
        )
        .unwrap();
        assert!(decrypt_batch(&extra_wire, &schema, &cipher, &p_mode).is_err());

        // 5. Malformed IPC bytes sealed inside a valid AEAD envelope must fail.
        let bogus_sealed = cipher
            .encrypt(b"not-valid-arrow-ipc", b"saci:batch")
            .unwrap();
        let bogus_wire = RecordBatch::try_new(
            p_wire,
            vec![Arc::new(arrow_array::BinaryArray::from(vec![Some(
                bogus_sealed.as_slice(),
            )]))],
        )
        .unwrap();
        assert!(decrypt_batch(&bogus_wire, &schema, &cipher, &p_mode).is_err());
    }

    #[test]
    fn a_key_provider_outage_is_returned_not_dropped_as_corrupt_rows() {
        use crate::crypto::keys::probe::ProbeProvider;

        let provider = Arc::new(ProbeProvider::new("k1", KeyMaterial::generate().unwrap()));
        let cipher = Cipher::aes_256_gcm(provider.clone());
        let schema = Arc::new(Schema::new(vec![Field::new(
            "secret",
            DataType::Utf8,
            true,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(StringArray::from(vec!["a", "b", "c"]))],
        )
        .unwrap();
        let mode = EncryptionMode::fields(["secret"]);
        let wire = wire_schema(&schema, &mode).unwrap();
        let encrypted = encrypt_batch(&batch, &wire, &cipher, &mode).unwrap();

        provider.set_down(true);
        let err = decrypt_batch_isolating_corrupt(&encrypted, &schema, &cipher, &mode)
            .expect_err("an outage must reach the caller, not the corrupt list");
        assert!(err.is_retryable(), "got: {err}");

        provider.set_down(false);
        let (rows, corrupt) =
            decrypt_batch_isolating_corrupt(&encrypted, &schema, &cipher, &mode).unwrap();
        assert_eq!(rows, batch);
        assert!(corrupt.is_empty());
    }

    #[test]
    fn decrypting_a_column_resolves_its_key_once() {
        use crate::crypto::keys::probe::ProbeProvider;

        let provider = Arc::new(ProbeProvider::new("k1", KeyMaterial::generate().unwrap()));
        let cipher = Cipher::aes_256_gcm(provider.clone());
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from_iter_values(0..1000))],
        )
        .unwrap();
        let mode = EncryptionMode::fields(["n"]);
        let wire = wire_schema(&schema, &mode).unwrap();
        let encrypted = encrypt_batch(&batch, &wire, &cipher, &mode).unwrap();
        assert_eq!(
            provider.key_calls(),
            0,
            "sealing never looks a key up by id"
        );

        let decrypted = decrypt_batch(&encrypted, &schema, &cipher, &mode).unwrap();
        assert_eq!(decrypted, batch);
        assert_eq!(provider.key_calls(), 1, "one lookup for the whole column");
    }

    #[test]
    fn dictionary_and_view_columns_seal_their_values_not_their_dictionary() {
        use arrow_array::builder::StringDictionaryBuilder;
        use arrow_array::types::Int32Type;
        use arrow_array::{BinaryViewArray, StringViewArray};

        let cipher = test_cipher();
        let mut dict = StringDictionaryBuilder::<Int32Type>::new();
        for i in 0..1000 {
            if i == 3 {
                dict.append_null();
            } else {
                dict.append_value(format!("value-{:02}-xxxxxxxxxxxxxxxxxxxx", i % 10));
            }
        }
        let dict = dict.finish();
        let schema = Arc::new(Schema::new(vec![
            Field::new("d", dict.data_type().clone(), true),
            Field::new("sv", DataType::Utf8View, true),
            Field::new("bv", DataType::BinaryView, true),
        ]));
        let strings = StringViewArray::from_iter(
            (0..1000)
                .map(|i| (i % 7 != 0).then(|| format!("view-{i}-some text past twelve bytes"))),
        );
        let blobs =
            BinaryViewArray::from_iter((0..1000).map(|i| (i % 5 != 0).then(|| vec![i as u8; 20])));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(dict), Arc::new(strings), Arc::new(blobs)],
        )
        .unwrap();

        let mode = EncryptionMode::fields(["d", "sv", "bv"]);
        let wire = wire_schema(&schema, &mode).unwrap();
        let encrypted = encrypt_batch(&batch, &wire, &cipher, &mode).unwrap();
        let sealed = encrypted
            .column(0)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        for row in (0..sealed.len()).filter(|row| !sealed.is_null(*row)) {
            assert!(
                sealed.value(row).len() < 200,
                "row {row} carries {} bytes: the whole dictionary travelled with it",
                sealed.value(row).len()
            );
        }
        assert_eq!(
            decrypt_batch(&encrypted, &schema, &cipher, &mode).unwrap(),
            batch
        );
    }
}
