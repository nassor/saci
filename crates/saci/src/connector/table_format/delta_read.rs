//! Reading a Delta data file: renaming physical columns to their logical names
//! (column mapping) and dropping the rows a deletion vector marks.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, BooleanArray, LargeListArray, ListArray, MapArray, RecordBatch, StructArray,
};
use arrow_schema::{DataType, Field, Fields, Schema};
use arrow_select::filter::filter_record_batch;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use roaring::RoaringTreemap;
use serde_json::Value as Json;

use crate::error::SaciError;

/// The field metadata key naming a column's physical name.
pub(crate) const PHYSICAL_NAME_KEY: &str = "delta.columnMapping.physicalName";
/// The field metadata key carrying a column's id.
pub(crate) const COLUMN_ID_KEY: &str = "delta.columnMapping.id";

/// How a column is found inside a data file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MappingMode {
    /// By the physical name in the schema metadata.
    Name,
    /// By the Parquet field id in the schema metadata.
    Id,
}

/// The nested shape of a mapped column.
#[derive(Debug, Clone)]
enum Shape {
    Leaf,
    Struct(Vec<RenameNode>),
    List(Box<Shape>),
    Map(Box<Shape>, Box<Shape>),
}

/// One mapped column: its logical name, where to find it, and its children.
#[derive(Debug, Clone)]
struct RenameNode {
    logical: String,
    physical: String,
    id: Option<i64>,
    shape: Shape,
}

/// The column-mapping tree of a table: logical to physical names, by field.
#[derive(Debug, Clone)]
pub(crate) struct ColumnRename {
    mode: MappingMode,
    top: Vec<RenameNode>,
}

impl ColumnRename {
    /// Build the tree from the `fields` array of a Delta schema document.
    pub(crate) fn from_fields(mode: MappingMode, fields: &[Json]) -> Result<Self, SaciError> {
        Ok(Self {
            mode,
            top: nodes(fields)?,
        })
    }

    /// The physical name of the top-level column `logical`, if it is mapped.
    pub(crate) fn physical(&self, logical: &str) -> Option<&str> {
        self.top
            .iter()
            .find(|n| n.logical == logical)
            .map(|n| n.physical.as_str())
    }

    /// The logical name of the top-level column whose physical name is `physical`.
    pub(crate) fn logical(&self, physical: &str) -> Option<&str> {
        self.top
            .iter()
            .find(|n| n.physical == physical)
            .map(|n| n.logical.as_str())
    }

    /// Rename the columns of a data file's `batch` to their logical names. A
    /// mapped column the file lacks is left out, so a later cast to the declared
    /// schema reads it as null.
    pub(crate) fn apply(&self, batch: &RecordBatch) -> Result<RecordBatch, SaciError> {
        let schema = batch.schema();
        if self.mode == MappingMode::Id
            && !schema
                .fields()
                .iter()
                .any(|f| f.metadata().contains_key(PARQUET_FIELD_ID_META_KEY))
            && !self.top.is_empty()
        {
            return Err(SaciError::generic(
                "delta: data file carries no parquet field ids; cannot read this column-mapped (id mode) table",
            ));
        }
        let mut fields = Vec::with_capacity(self.top.len());
        let mut columns = Vec::with_capacity(self.top.len());
        for node in &self.top {
            let Some(idx) = find_field(schema.fields(), node, self.mode) else {
                continue;
            };
            let (field, array) = rename(schema.field(idx), batch.column(idx), node, self.mode)?;
            fields.push(field);
            columns.push(array);
        }
        RecordBatch::try_new_with_options(
            Arc::new(Schema::new(fields)),
            columns,
            &arrow_array::RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
        )
        .map_err(|e| SaciError::generic(format!("delta: column mapping: {e}")))
    }
}

fn nodes(fields: &[Json]) -> Result<Vec<RenameNode>, SaciError> {
    fields.iter().map(node).collect()
}

fn node(field: &Json) -> Result<RenameNode, SaciError> {
    let logical = field
        .get("name")
        .and_then(Json::as_str)
        .ok_or_else(|| SaciError::generic("delta: schema field has no name"))?
        .to_string();
    let meta = field.get("metadata");
    let physical = meta
        .and_then(|m| m.get(PHYSICAL_NAME_KEY))
        .and_then(Json::as_str)
        .map_or_else(|| logical.clone(), str::to_string);
    let id = meta
        .and_then(|m| m.get(COLUMN_ID_KEY))
        .and_then(Json::as_i64);
    let shape = shape(field.get("type"))?;
    Ok(RenameNode {
        logical,
        physical,
        id,
        shape,
    })
}

fn shape(ty: Option<&Json>) -> Result<Shape, SaciError> {
    let Some(obj) = ty.and_then(Json::as_object) else {
        return Ok(Shape::Leaf);
    };
    match obj.get("type").and_then(Json::as_str) {
        Some("struct") => {
            let fields = obj
                .get("fields")
                .and_then(Json::as_array)
                .ok_or_else(|| SaciError::generic("delta: struct type has no fields"))?;
            Ok(Shape::Struct(nodes(fields)?))
        }
        Some("array") => Ok(Shape::List(Box::new(shape(obj.get("elementType"))?))),
        Some("map") => Ok(Shape::Map(
            Box::new(shape(obj.get("keyType"))?),
            Box::new(shape(obj.get("valueType"))?),
        )),
        _ => Ok(Shape::Leaf),
    }
}

/// The index of the file field `node` maps to.
fn find_field(fields: &Fields, node: &RenameNode, mode: MappingMode) -> Option<usize> {
    match mode {
        MappingMode::Name => fields.iter().position(|f| f.name() == &node.physical),
        MappingMode::Id => {
            let want = node.id?.to_string();
            fields
                .iter()
                .position(|f| f.metadata().get(PARQUET_FIELD_ID_META_KEY) == Some(&want))
        }
    }
}

/// Rename `array` (of file field `file_field`) per `node`, recursing through
/// struct, list and map values.
fn rename(
    file_field: &Field,
    array: &ArrayRef,
    node: &RenameNode,
    mode: MappingMode,
) -> Result<(Field, ArrayRef), SaciError> {
    let (data_type, array) = rename_value(file_field.data_type(), array, &node.shape, mode)?;
    let mut field = Field::new(&node.logical, data_type, file_field.is_nullable());
    // The id metadata is how the file was found, not part of the logical schema.
    let metadata: std::collections::HashMap<String, String> = file_field
        .metadata()
        .iter()
        .filter(|(k, _)| k.as_str() != PARQUET_FIELD_ID_META_KEY)
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    field.set_metadata(metadata);
    Ok((field, array))
}

fn rename_value(
    data_type: &DataType,
    array: &ArrayRef,
    shape: &Shape,
    mode: MappingMode,
) -> Result<(DataType, ArrayRef), SaciError> {
    let bad =
        |e: arrow_schema::ArrowError| SaciError::generic(format!("delta: column mapping: {e}"));
    match (shape, data_type) {
        (Shape::Struct(children), DataType::Struct(file_fields)) => {
            let strukt = array.as_struct();
            let mut fields = Vec::new();
            let mut arrays = Vec::new();
            for child in children {
                let Some(idx) = find_field(file_fields, child, mode) else {
                    continue;
                };
                let (field, child_array) =
                    rename(&file_fields[idx], strukt.column(idx), child, mode)?;
                fields.push(field);
                arrays.push(child_array);
            }
            let fields = Fields::from(fields);
            let built = StructArray::try_new(fields.clone(), arrays, strukt.nulls().cloned())
                .map_err(bad)?;
            Ok((DataType::Struct(fields), Arc::new(built)))
        }
        (Shape::List(inner), DataType::List(item)) => {
            let list = array.as_list::<i32>();
            let (dt, values) = rename_value(item.data_type(), list.values(), inner, mode)?;
            let field = Arc::new(Field::new(item.name(), dt, item.is_nullable()));
            let built = ListArray::try_new(
                Arc::clone(&field),
                list.offsets().clone(),
                values,
                list.nulls().cloned(),
            )
            .map_err(bad)?;
            Ok((DataType::List(field), Arc::new(built)))
        }
        (Shape::List(inner), DataType::LargeList(item)) => {
            let list = array.as_list::<i64>();
            let (dt, values) = rename_value(item.data_type(), list.values(), inner, mode)?;
            let field = Arc::new(Field::new(item.name(), dt, item.is_nullable()));
            let built = LargeListArray::try_new(
                Arc::clone(&field),
                list.offsets().clone(),
                values,
                list.nulls().cloned(),
            )
            .map_err(bad)?;
            Ok((DataType::LargeList(field), Arc::new(built)))
        }
        (Shape::Map(key_shape, value_shape), DataType::Map(entries, sorted)) => {
            let map = array.as_map();
            let DataType::Struct(entry_fields) = entries.data_type() else {
                return Ok((data_type.clone(), Arc::clone(array)));
            };
            let (key_dt, keys) = rename_value(
                entry_fields[0].data_type(),
                map.entries().column(0),
                key_shape,
                mode,
            )?;
            let (value_dt, values) = rename_value(
                entry_fields[1].data_type(),
                map.entries().column(1),
                value_shape,
                mode,
            )?;
            let fields = Fields::from(vec![
                Field::new(
                    entry_fields[0].name(),
                    key_dt,
                    entry_fields[0].is_nullable(),
                ),
                Field::new(
                    entry_fields[1].name(),
                    value_dt,
                    entry_fields[1].is_nullable(),
                ),
            ]);
            let entries_array =
                StructArray::try_new(fields.clone(), vec![keys, values], None).map_err(bad)?;
            let entries_field = Arc::new(Field::new(
                entries.name(),
                DataType::Struct(fields),
                entries.is_nullable(),
            ));
            let built = MapArray::try_new(
                Arc::clone(&entries_field),
                map.offsets().clone(),
                entries_array,
                map.nulls().cloned(),
                *sorted,
            )
            .map_err(bad)?;
            Ok((DataType::Map(entries_field, *sorted), Arc::new(built)))
        }
        _ => Ok((data_type.clone(), Arc::clone(array))),
    }
}

/// What reading one Delta data file needs beyond the codec: the column names to
/// restore and the rows to drop.
#[derive(Debug)]
pub(crate) struct DeltaReadPlan {
    rename: Option<Arc<ColumnRename>>,
    deleted: Option<RoaringTreemap>,
    /// Physical rows read so far: the position of the next batch's first row.
    row_base: u64,
}

impl DeltaReadPlan {
    pub(crate) fn new(rename: Option<Arc<ColumnRename>>, deleted: Option<RoaringTreemap>) -> Self {
        Self {
            rename,
            deleted,
            row_base: 0,
        }
    }

    /// Rename the batch's columns and drop its deleted rows; `None` when every
    /// row of the batch is deleted.
    pub(crate) fn apply(&mut self, batch: RecordBatch) -> Result<Option<RecordBatch>, SaciError> {
        let batch = match &self.rename {
            Some(rename) => rename.apply(&batch)?,
            None => batch,
        };
        let rows = batch.num_rows() as u64;
        let start = self.row_base;
        self.row_base += rows;
        let Some(deleted) = &self.deleted else {
            return Ok(Some(batch));
        };
        if deleted.range_cardinality(start..start + rows) == 0 {
            return Ok(Some(batch));
        }
        let keep: BooleanArray = (0..rows)
            .map(|i| Some(!deleted.contains(start + i)))
            .collect();
        let kept = filter_record_batch(&batch, &keep)
            .map_err(|e| SaciError::generic(format!("delta: deletion vector filter: {e}")))?;
        Ok((kept.num_rows() > 0).then_some(kept))
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{Int64Array, StringArray};

    use super::*;

    #[test]
    fn deletion_vector_rows_are_dropped_across_batch_boundaries() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = |ids: Vec<i64>| {
            RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(ids))])
                .expect("batch")
        };
        let mut deleted = RoaringTreemap::new();
        deleted.extend([1u64, 3]);
        let mut plan = DeltaReadPlan::new(None, Some(deleted));
        // Rows 0..3 then 3..5: row 1 falls in the first batch, row 3 in the second.
        let first = plan.apply(batch(vec![10, 11, 12])).unwrap().unwrap();
        let second = plan.apply(batch(vec![13, 14])).unwrap().unwrap();
        let ids = |b: &RecordBatch| {
            b.column(0)
                .as_primitive::<arrow_array::types::Int64Type>()
                .values()
                .to_vec()
        };
        assert_eq!(ids(&first), [10, 12]);
        assert_eq!(ids(&second), [14]);

        let mut all = RoaringTreemap::new();
        all.extend([0u64, 1]);
        let mut plan = DeltaReadPlan::new(None, Some(all));
        assert!(plan.apply(batch(vec![1, 2])).unwrap().is_none());
    }

    #[test]
    fn name_and_id_mapping_restore_logical_names() {
        let schema_json: Json = serde_json::json!([
            {"name": "full_name", "type": "string", "nullable": true, "metadata": {
                "delta.columnMapping.id": 1, "delta.columnMapping.physicalName": "col-aaa"}},
            {"name": "addr", "type": {"type": "struct", "fields": [
                {"name": "zip", "type": "integer", "nullable": true, "metadata": {
                    "delta.columnMapping.id": 3, "delta.columnMapping.physicalName": "col-ccc"}}
            ]}, "nullable": true, "metadata": {
                "delta.columnMapping.id": 2, "delta.columnMapping.physicalName": "col-bbb"}},
            {"name": "added_later", "type": "long", "nullable": true, "metadata": {
                "delta.columnMapping.id": 4, "delta.columnMapping.physicalName": "col-ddd"}},
        ]);
        let fields = schema_json.as_array().unwrap();

        let id_meta = |id: &str| {
            std::collections::HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                id.to_string(),
            )])
        };
        let zip = Field::new("col-ccc", DataType::Int32, true).with_metadata(id_meta("3"));
        let addr_type = DataType::Struct(Fields::from(vec![zip]));
        let file_schema = Arc::new(Schema::new(vec![
            Field::new("col-aaa", DataType::Utf8, true).with_metadata(id_meta("1")),
            Field::new("col-bbb", addr_type, true).with_metadata(id_meta("2")),
        ]));
        let addr = StructArray::try_new(
            Fields::from(vec![
                Field::new("col-ccc", DataType::Int32, true).with_metadata(id_meta("3")),
            ]),
            vec![Arc::new(arrow_array::Int32Array::from(vec![94107]))],
            None,
        )
        .unwrap();
        let batch = RecordBatch::try_new(
            file_schema,
            vec![Arc::new(StringArray::from(vec!["ada"])), Arc::new(addr)],
        )
        .unwrap();

        for mode in [MappingMode::Name, MappingMode::Id] {
            let rename = ColumnRename::from_fields(mode, fields).unwrap();
            let out = rename.apply(&batch).unwrap();
            let out_schema = out.schema();
            let names: Vec<&str> = out_schema
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect();
            assert_eq!(
                names,
                ["full_name", "addr"],
                "a column the file lacks is left out"
            );
            let addr = out.column(1).as_struct();
            assert_eq!(addr.column_names(), ["zip"]);
        }
        assert_eq!(
            ColumnRename::from_fields(MappingMode::Name, fields)
                .unwrap()
                .physical("full_name"),
            Some("col-aaa")
        );

        // A file with no field ids cannot be read by id.
        let plain = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "col-aaa",
                DataType::Utf8,
                true,
            )])),
            vec![Arc::new(StringArray::from(vec!["x"]))],
        )
        .unwrap();
        let err = ColumnRename::from_fields(MappingMode::Id, fields)
            .unwrap()
            .apply(&plain)
            .unwrap_err();
        assert!(err.message().contains("no parquet field ids"), "{err}");
    }
}
