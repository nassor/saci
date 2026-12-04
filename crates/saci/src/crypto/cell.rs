//! Lossless per-cell encoding and decoding for arbitrary Arrow column types.
//!
//! A column is matched on its data type once, not once per row: the encoder and
//! the decoder each run one typed loop over the whole column and hand every
//! cell to a caller-supplied closure, so a column costs no allocation per cell.

use std::io::Cursor;
use std::sync::Arc;

use arrow_array::builder::{
    BooleanBuilder, FixedSizeBinaryBuilder, GenericBinaryBuilder, GenericStringBuilder,
    PrimitiveBuilder,
};
use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Date64Type, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type,
    Int32Type, Int64Type, IntervalMonthDayNanoType, Time64MicrosecondType, Time64NanosecondType,
    TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use arrow_array::{
    Array, ArrayRef, ArrowPrimitiveType, OffsetSizeTrait, PrimitiveArray, RecordBatch,
    new_null_array,
};
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, IntervalUnit, Schema, TimeUnit};

use crate::error::SaciError;

/// The type whose cells a column of `data_type` is sealed as, `None` when the
/// column seals as it is.
///
/// A dictionary column seals its values, not its dictionary, and a view column
/// its bytes: a slice of either still owns every dictionary entry or data
/// buffer, so sealing cell by cell would carry all of them in each cell.
pub(crate) fn value_type(data_type: &DataType) -> Option<DataType> {
    match data_type {
        DataType::Dictionary(_, value) => {
            Some(value_type(value).unwrap_or_else(|| value.as_ref().clone()))
        }
        DataType::Utf8View => Some(DataType::Utf8),
        DataType::BinaryView => Some(DataType::Binary),
        _ => None,
    }
}

/// `column` cast to its [`value_type`] when it has one, else `column` itself.
pub(crate) fn sealable(column: &ArrayRef) -> Result<ArrayRef, SaciError> {
    match value_type(column.data_type()) {
        Some(plain) => arrow_cast::cast(column, &plain).map_err(|e| {
            SaciError::generic(format!(
                "crypto: cast {:?} column to {plain:?} before encryption: {e}",
                column.data_type()
            ))
        }),
        None => Ok(Arc::clone(column)),
    }
}

/// Call `emit` once per row of `array`, in order, with that row's canonical
/// plaintext bytes, or `None` for a null.
pub(crate) fn for_each_cell(
    array: &dyn Array,
    emit: &mut impl FnMut(Option<&[u8]>) -> Result<(), SaciError>,
) -> Result<(), SaciError> {
    match array.data_type() {
        DataType::Boolean => {
            for value in array.as_boolean() {
                match value {
                    Some(v) => emit(Some(&[u8::from(v)]))?,
                    None => emit(None)?,
                }
            }
            Ok(())
        }
        DataType::Int8 => fixed::<Int8Type, 1>(array, i8::to_le_bytes, emit),
        DataType::Int16 => fixed::<Int16Type, 2>(array, i16::to_le_bytes, emit),
        DataType::Int32 => fixed::<Int32Type, 4>(array, i32::to_le_bytes, emit),
        DataType::Int64 => fixed::<Int64Type, 8>(array, i64::to_le_bytes, emit),
        DataType::UInt8 => fixed::<UInt8Type, 1>(array, u8::to_le_bytes, emit),
        DataType::UInt16 => fixed::<UInt16Type, 2>(array, u16::to_le_bytes, emit),
        DataType::UInt32 => fixed::<UInt32Type, 4>(array, u32::to_le_bytes, emit),
        DataType::UInt64 => fixed::<UInt64Type, 8>(array, u64::to_le_bytes, emit),
        DataType::Float32 => fixed::<Float32Type, 4>(array, f32::to_le_bytes, emit),
        DataType::Float64 => fixed::<Float64Type, 8>(array, f64::to_le_bytes, emit),
        DataType::Utf8 => bytes(
            array
                .as_string::<i32>()
                .iter()
                .map(|v| v.map(str::as_bytes)),
            emit,
        ),
        DataType::LargeUtf8 => bytes(
            array
                .as_string::<i64>()
                .iter()
                .map(|v| v.map(str::as_bytes)),
            emit,
        ),
        DataType::Binary => bytes(array.as_binary::<i32>().iter(), emit),
        DataType::LargeBinary => bytes(array.as_binary::<i64>().iter(), emit),
        DataType::FixedSizeBinary(_) => bytes(array.as_fixed_size_binary().iter(), emit),
        DataType::Date32 => fixed::<Date32Type, 4>(array, i32::to_le_bytes, emit),
        DataType::Date64 => fixed::<Date64Type, 8>(array, i64::to_le_bytes, emit),
        DataType::Time64(TimeUnit::Microsecond) => {
            fixed::<Time64MicrosecondType, 8>(array, i64::to_le_bytes, emit)
        }
        DataType::Time64(TimeUnit::Nanosecond) => {
            fixed::<Time64NanosecondType, 8>(array, i64::to_le_bytes, emit)
        }
        DataType::Timestamp(TimeUnit::Second, _) => {
            fixed::<TimestampSecondType, 8>(array, i64::to_le_bytes, emit)
        }
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            fixed::<TimestampMillisecondType, 8>(array, i64::to_le_bytes, emit)
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            fixed::<TimestampMicrosecondType, 8>(array, i64::to_le_bytes, emit)
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            fixed::<TimestampNanosecondType, 8>(array, i64::to_le_bytes, emit)
        }
        DataType::Decimal128(_, _) => fixed::<Decimal128Type, 16>(array, i128::to_le_bytes, emit),
        DataType::Interval(IntervalUnit::MonthDayNano) => fixed::<IntervalMonthDayNanoType, 16>(
            array,
            |v| {
                let (months, days, nanos) = IntervalMonthDayNanoType::to_parts(v);
                let mut out = [0u8; 16];
                out[0..4].copy_from_slice(&months.to_le_bytes());
                out[4..8].copy_from_slice(&days.to_le_bytes());
                out[8..16].copy_from_slice(&nanos.to_le_bytes());
                out
            },
            emit,
        ),
        _ => {
            for row in 0..array.len() {
                if array.is_null(row) {
                    emit(None)?;
                } else {
                    emit(Some(&ipc_cell(array, row)?))?;
                }
            }
            Ok(())
        }
    }
}

fn fixed<T: ArrowPrimitiveType, const N: usize>(
    array: &dyn Array,
    to_le: fn(T::Native) -> [u8; N],
    emit: &mut impl FnMut(Option<&[u8]>) -> Result<(), SaciError>,
) -> Result<(), SaciError> {
    for value in array.as_primitive::<T>() {
        match value {
            Some(v) => emit(Some(&to_le(v)))?,
            None => emit(None)?,
        }
    }
    Ok(())
}

fn bytes<'a>(
    cells: impl Iterator<Item = Option<&'a [u8]>>,
    emit: &mut impl FnMut(Option<&[u8]>) -> Result<(), SaciError>,
) -> Result<(), SaciError> {
    for cell in cells {
        emit(cell)?;
    }
    Ok(())
}

/// One row of a nested or otherwise unspecialised column as an Arrow IPC stream.
fn ipc_cell(array: &dyn Array, row: usize) -> Result<Vec<u8>, SaciError> {
    let single = array.slice(row, 1);
    let schema = Arc::new(Schema::new(vec![Field::new(
        "v",
        array.data_type().clone(),
        true,
    )]));
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![single])
        .map_err(|e| SaciError::generic(format!("crypto: cannot wrap cell for IPC: {e}")))?;
    let mut bytes = Vec::new();
    let mut writer = StreamWriter::try_new(&mut bytes, &schema)
        .map_err(|e| SaciError::generic(format!("crypto: cell IPC writer: {e}")))?;
    writer
        .write(&batch)
        .map_err(|e| SaciError::generic(format!("crypto: cell IPC write: {e}")))?;
    writer
        .finish()
        .map_err(|e| SaciError::generic(format!("crypto: cell IPC finish: {e}")))?;
    Ok(bytes)
}

/// Rebuild an array of `data_type` with `len` rows from decrypted cells.
///
/// `fill(row, cell)` loads the plaintext of `row` into `cell` and returns
/// `false` when the row is null.
pub(crate) fn decode_column(
    data_type: &DataType,
    len: usize,
    fill: &mut impl FnMut(usize, &mut Vec<u8>) -> Result<bool, SaciError>,
) -> Result<ArrayRef, SaciError> {
    if let Some(plain) = value_type(data_type) {
        let values = decode_column(&plain, len, fill)?;
        return arrow_cast::cast(&values, data_type).map_err(|e| {
            SaciError::generic(format!(
                "crypto: cast decrypted {plain:?} cells to {data_type:?}: {e}"
            ))
        });
    }
    match data_type {
        DataType::Boolean => {
            let mut builder = BooleanBuilder::with_capacity(len);
            decode_each(len, fill, |cell| {
                match cell {
                    Some([0]) => builder.append_value(false),
                    Some([1]) => builder.append_value(true),
                    Some(_) => {
                        return Err(SaciError::generic("crypto: invalid boolean cell payload"));
                    }
                    None => builder.append_null(),
                }
                Ok(())
            })?;
            Ok(Arc::new(builder.finish()))
        }
        DataType::Int8 => primitive::<Int8Type, 1>(len, fill, i8::from_le_bytes),
        DataType::Int16 => primitive::<Int16Type, 2>(len, fill, i16::from_le_bytes),
        DataType::Int32 => primitive::<Int32Type, 4>(len, fill, i32::from_le_bytes),
        DataType::Int64 => primitive::<Int64Type, 8>(len, fill, i64::from_le_bytes),
        DataType::UInt8 => primitive::<UInt8Type, 1>(len, fill, u8::from_le_bytes),
        DataType::UInt16 => primitive::<UInt16Type, 2>(len, fill, u16::from_le_bytes),
        DataType::UInt32 => primitive::<UInt32Type, 4>(len, fill, u32::from_le_bytes),
        DataType::UInt64 => primitive::<UInt64Type, 8>(len, fill, u64::from_le_bytes),
        DataType::Float32 => primitive::<Float32Type, 4>(len, fill, f32::from_le_bytes),
        DataType::Float64 => primitive::<Float64Type, 8>(len, fill, f64::from_le_bytes),
        DataType::Utf8 => strings::<i32>(len, fill),
        DataType::LargeUtf8 => strings::<i64>(len, fill),
        DataType::Binary => binaries::<i32>(len, fill),
        DataType::LargeBinary => binaries::<i64>(len, fill),
        DataType::FixedSizeBinary(width) => {
            let expected = usize::try_from(*width).map_err(|_| {
                SaciError::generic(format!("crypto: invalid FixedSizeBinary width {width}"))
            })?;
            let mut builder = FixedSizeBinaryBuilder::with_capacity(len, *width);
            decode_each(len, fill, |cell| {
                match cell {
                    Some(value) if value.len() == expected => {
                        builder.append_value(value).map_err(|e| {
                            SaciError::generic(format!("crypto: FixedSizeBinary build: {e}"))
                        })?
                    }
                    Some(value) => {
                        return Err(SaciError::generic(format!(
                            "crypto: expected {expected} bytes for FixedSizeBinary cell, got {}",
                            value.len()
                        )));
                    }
                    None => builder.append_null(),
                }
                Ok(())
            })?;
            Ok(Arc::new(builder.finish()))
        }
        DataType::Date32 => primitive::<Date32Type, 4>(len, fill, i32::from_le_bytes),
        DataType::Date64 => primitive::<Date64Type, 8>(len, fill, i64::from_le_bytes),
        DataType::Time64(TimeUnit::Microsecond) => {
            primitive::<Time64MicrosecondType, 8>(len, fill, i64::from_le_bytes)
        }
        DataType::Time64(TimeUnit::Nanosecond) => {
            primitive::<Time64NanosecondType, 8>(len, fill, i64::from_le_bytes)
        }
        DataType::Timestamp(TimeUnit::Second, tz) => Ok(Arc::new(
            primitive_array::<TimestampSecondType, 8>(len, fill, i64::from_le_bytes)?
                .with_timezone_opt(tz.clone()),
        )),
        DataType::Timestamp(TimeUnit::Millisecond, tz) => Ok(Arc::new(
            primitive_array::<TimestampMillisecondType, 8>(len, fill, i64::from_le_bytes)?
                .with_timezone_opt(tz.clone()),
        )),
        DataType::Timestamp(TimeUnit::Microsecond, tz) => Ok(Arc::new(
            primitive_array::<TimestampMicrosecondType, 8>(len, fill, i64::from_le_bytes)?
                .with_timezone_opt(tz.clone()),
        )),
        DataType::Timestamp(TimeUnit::Nanosecond, tz) => Ok(Arc::new(
            primitive_array::<TimestampNanosecondType, 8>(len, fill, i64::from_le_bytes)?
                .with_timezone_opt(tz.clone()),
        )),
        DataType::Decimal128(precision, scale) => {
            let array = primitive_array::<Decimal128Type, 16>(len, fill, i128::from_le_bytes)?
                .with_precision_and_scale(*precision, *scale)
                .map_err(|e| SaciError::generic(format!("crypto: Decimal128 build: {e}")))?;
            Ok(Arc::new(array))
        }
        DataType::Interval(IntervalUnit::MonthDayNano) => {
            primitive::<IntervalMonthDayNanoType, 16>(len, fill, |b| {
                IntervalMonthDayNanoType::make_value(
                    i32::from_le_bytes([b[0], b[1], b[2], b[3]]),
                    i32::from_le_bytes([b[4], b[5], b[6], b[7]]),
                    i64::from_le_bytes([b[8], b[9], b[10], b[11], b[12], b[13], b[14], b[15]]),
                )
            })
        }
        other => {
            let mut parts: Vec<ArrayRef> = Vec::with_capacity(len);
            decode_each(len, fill, |cell| {
                parts.push(match cell {
                    None => new_null_array(other, 1),
                    Some(bytes) => read_ipc_cell(other, bytes)?,
                });
                Ok(())
            })?;
            if parts.is_empty() {
                return Ok(new_null_array(other, 0));
            }
            let refs: Vec<&dyn Array> = parts.iter().map(AsRef::as_ref).collect();
            arrow_select::concat::concat(&refs)
                .map_err(|e| SaciError::generic(format!("crypto: concat cell arrays: {e}")))
        }
    }
}

/// Fill one scratch buffer per row and hand it to `push`, `None` for a null.
fn decode_each(
    len: usize,
    fill: &mut impl FnMut(usize, &mut Vec<u8>) -> Result<bool, SaciError>,
    mut push: impl FnMut(Option<&[u8]>) -> Result<(), SaciError>,
) -> Result<(), SaciError> {
    let mut cell = Vec::new();
    for row in 0..len {
        if fill(row, &mut cell)? {
            push(Some(&cell))?;
        } else {
            push(None)?;
        }
    }
    Ok(())
}

fn primitive_array<T: ArrowPrimitiveType, const N: usize>(
    len: usize,
    fill: &mut impl FnMut(usize, &mut Vec<u8>) -> Result<bool, SaciError>,
    from_le: fn([u8; N]) -> T::Native,
) -> Result<PrimitiveArray<T>, SaciError> {
    let mut builder = PrimitiveBuilder::<T>::with_capacity(len);
    decode_each(len, fill, |cell| {
        match cell {
            Some(value) => {
                let value: [u8; N] = value.try_into().map_err(|_| {
                    SaciError::generic(format!(
                        "crypto: expected {N} bytes for cell, got {}",
                        value.len()
                    ))
                })?;
                builder.append_value(from_le(value));
            }
            None => builder.append_null(),
        }
        Ok(())
    })?;
    Ok(builder.finish())
}

fn primitive<T: ArrowPrimitiveType, const N: usize>(
    len: usize,
    fill: &mut impl FnMut(usize, &mut Vec<u8>) -> Result<bool, SaciError>,
    from_le: fn([u8; N]) -> T::Native,
) -> Result<ArrayRef, SaciError> {
    Ok(Arc::new(primitive_array::<T, N>(len, fill, from_le)?))
}

fn strings<O: OffsetSizeTrait>(
    len: usize,
    fill: &mut impl FnMut(usize, &mut Vec<u8>) -> Result<bool, SaciError>,
) -> Result<ArrayRef, SaciError> {
    let mut builder = GenericStringBuilder::<O>::with_capacity(len, 0);
    decode_each(len, fill, |cell| {
        match cell {
            Some(value) => builder.append_value(
                std::str::from_utf8(value)
                    .map_err(|_| SaciError::generic("crypto: invalid UTF-8 cell payload"))?,
            ),
            None => builder.append_null(),
        }
        Ok(())
    })?;
    Ok(Arc::new(builder.finish()))
}

fn binaries<O: OffsetSizeTrait>(
    len: usize,
    fill: &mut impl FnMut(usize, &mut Vec<u8>) -> Result<bool, SaciError>,
) -> Result<ArrayRef, SaciError> {
    let mut builder = GenericBinaryBuilder::<O>::with_capacity(len, 0);
    decode_each(len, fill, |cell| {
        match cell {
            Some(value) => builder.append_value(value),
            None => builder.append_null(),
        }
        Ok(())
    })?;
    Ok(Arc::new(builder.finish()))
}

/// The one-row array an [`ipc_cell`] holds, checked against the expected type.
fn read_ipc_cell(expected: &DataType, bytes: &[u8]) -> Result<ArrayRef, SaciError> {
    let mut reader = StreamReader::try_new(Cursor::new(bytes), None)
        .map_err(|e| SaciError::generic(format!("crypto: cell IPC reader: {e}")))?;
    let batch = reader
        .next()
        .transpose()
        .map_err(|e| SaciError::generic(format!("crypto: cell IPC decode: {e}")))?
        .ok_or_else(|| SaciError::generic("crypto: empty IPC cell payload"))?;
    if batch.num_rows() != 1 || batch.num_columns() != 1 {
        return Err(SaciError::generic(
            "crypto: unexpected shape in IPC cell payload",
        ));
    }
    if batch.column(0).data_type() != expected {
        return Err(SaciError::generic(format!(
            "crypto: decrypted IPC cell type {:?} does not match expected {:?}",
            batch.column(0).data_type(),
            expected
        )));
    }
    if reader.next().is_some() {
        return Err(SaciError::generic(
            "crypto: unexpected extra batch in IPC cell payload",
        ));
    }
    Ok(Arc::clone(batch.column(0)))
}
