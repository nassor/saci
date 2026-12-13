//! Non-windowed relational `GROUP BY` aggregation operator.

use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, UInt32Array};
use arrow_schema::Schema;
use arrow_select::take::take;
use async_trait::async_trait;

use crate::dataset::{Dataset, intern_component_name};
use crate::error::{SaciError, SaciResult};
use crate::system::{System, SystemMeta};

use super::aggregate::{
    AggregateSpec, GroupRows, aggregate_output_field, evaluate_aggregate_spec,
    evaluate_aggregate_spec_for_groups,
};
use super::hash::intern_row_keys;

/// Groups rows of `source_component` by `key_fields`, evaluates one or more
/// [`AggregateSpec`]s per group, and writes the aggregated rows to
/// `target_component`.
///
/// When `key_fields` is empty, all rows collapse into a single global group
/// (returning one row even when the input batch is empty, matching SQL
/// ungrouped aggregate semantics).
#[derive(Debug, Clone)]
pub struct GroupBySystem {
    source_component: &'static str,
    target_component: &'static str,
    key_fields: Vec<String>,
    aggregates: Vec<AggregateSpec>,
}

impl GroupBySystem {
    /// Group `source_component` by `key_fields` and write results to
    /// `target_component`.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] when `aggregates` is empty, an
    /// aggregate spec fails validation (for example an out-of-range
    /// percentile), or two output columns share a name (a repeated key, or
    /// an aggregate whose output name equals a key or another aggregate's).
    pub fn new<I, S>(
        source_component: &str,
        target_component: &str,
        key_fields: I,
        aggregates: Vec<AggregateSpec>,
    ) -> SaciResult<Self>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        if aggregates.is_empty() {
            return Err(SaciError::configuration(
                "GroupBySystem requires at least one AggregateSpec",
            ));
        }
        for spec in &aggregates {
            spec.validate()?;
        }
        let key_fields: Vec<String> = key_fields
            .into_iter()
            .map(|s| s.as_ref().to_string())
            .collect();
        let mut names = HashSet::with_capacity(key_fields.len() + aggregates.len());
        let outputs = key_fields
            .iter()
            .cloned()
            .chain(aggregates.iter().map(AggregateSpec::output_name));
        for name in outputs {
            if !names.insert(name.clone()) {
                return Err(SaciError::configuration(format!(
                    "group_by output column '{name}' appears twice; alias the aggregate \
                     or drop the repeated key"
                )));
            }
        }
        Ok(Self {
            source_component: intern_component_name(source_component),
            target_component: intern_component_name(target_component),
            key_fields,
            aggregates,
        })
    }

    /// Group `component` in place, replacing its own batch with the aggregated
    /// rows.
    ///
    /// # Errors
    ///
    /// Same as [`Self::new`].
    pub fn in_place<I, S>(
        component: &str,
        key_fields: I,
        aggregates: Vec<AggregateSpec>,
    ) -> SaciResult<Self>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        Self::new(component, component, key_fields, aggregates)
    }

    /// Derive the output Arrow [`Schema`] given `input_schema`.
    ///
    /// # Errors
    ///
    /// Returns an error if any key or aggregate field is missing from
    /// `input_schema` or has an incompatible type.
    pub fn output_schema(&self, input_schema: &Schema) -> SaciResult<Arc<Schema>> {
        let mut fields = Vec::with_capacity(self.key_fields.len() + self.aggregates.len());
        for key in &self.key_fields {
            let f = input_schema
                .field_with_name(key)
                .map_err(|_| SaciError::field_not_found(self.source_component, key))?;
            fields.push(f.clone());
        }
        for agg in &self.aggregates {
            fields.push(aggregate_output_field(agg, input_schema)?);
        }
        Ok(Arc::new(Schema::new(fields)))
    }

    /// Execute grouping against `batch` and return the aggregated [`RecordBatch`].
    pub fn execute_batch(&self, batch: &RecordBatch) -> SaciResult<RecordBatch> {
        let out_schema = self.output_schema(batch.schema_ref())?;
        if batch.num_rows() == 0 {
            if !self.key_fields.is_empty() {
                return Ok(RecordBatch::new_empty(out_schema));
            }
            let mut cols = Vec::with_capacity(self.aggregates.len());
            for spec in &self.aggregates {
                cols.push(evaluate_aggregate_spec(spec, batch)?);
            }
            return RecordBatch::try_new(out_schema, cols)
                .map_err(|e| SaciError::generic(format!("GroupBySystem global empty batch: {e}")));
        }

        let mut cols: Vec<ArrayRef> =
            Vec::with_capacity(self.key_fields.len() + self.aggregates.len());

        let group_rows = if self.key_fields.is_empty() {
            GroupRows::all(batch.num_rows())
        } else {
            let groups = build_groups(batch, &self.key_fields)?;
            let first_rows = UInt32Array::from_iter_values(groups.iter().map(|g| g[0]));
            for key in &self.key_fields {
                let col_idx = batch
                    .schema_ref()
                    .index_of(key)
                    .map_err(|_| SaciError::field_not_found(self.source_component, key))?;
                let taken = take(batch.column(col_idx).as_ref(), &first_rows, None)
                    .map_err(|e| SaciError::generic(format!("GroupBySystem key take: {e}")))?;
                cols.push(taken);
            }
            GroupRows::new(&groups)
        };

        for spec in &self.aggregates {
            cols.push(evaluate_aggregate_spec_for_groups(
                spec,
                batch,
                &group_rows,
            )?);
        }

        RecordBatch::try_new(out_schema, cols)
            .map_err(|e| SaciError::generic(format!("GroupBySystem output batch: {e}")))
    }

    fn run_impl(&self, data: &mut Dataset) -> SaciResult<()> {
        let input = data.batch_named(self.source_component)?.clone();
        let out_batch = self.execute_batch(&input)?;
        data.put_batch_named(self.target_component, out_batch)
    }
}

/// Row indices of each group of the non-empty `key_fields`, in first-appearance
/// order of the group's key.
fn build_groups(batch: &RecordBatch, key_fields: &[String]) -> SaciResult<Vec<Vec<u32>>> {
    let key_cols: SaciResult<Vec<&ArrayRef>> = key_fields
        .iter()
        .map(|k| {
            let idx = batch
                .schema_ref()
                .index_of(k)
                .map_err(|_| SaciError::field_not_found("GroupBySystem", k))?;
            Ok(batch.column(idx))
        })
        .collect();
    let row_keys = intern_row_keys(&key_cols?, None)?;

    let mut groups: Vec<Vec<u32>> = vec![Vec::new(); row_keys.keys.len()];
    for (row_idx, &id) in row_keys.ids.iter().enumerate() {
        groups[id as usize].push(row_idx as u32);
    }
    Ok(groups)
}

#[async_trait]
impl System for GroupBySystem {
    fn meta(&self) -> SystemMeta {
        let mut meta = SystemMeta::new("group_by").reads_all_named(self.source_component);
        meta = meta.writes_all_named(self.target_component);
        meta
    }

    async fn run(&self, data: &mut Dataset) -> Result<(), SaciError> {
        self.run_impl(data)
    }

    fn run_sync(&self, data: &mut Dataset) -> Option<Result<(), SaciError>> {
        Some(self.run_impl(data))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Array, Float64Array, Int64Array, StringArray};
    use arrow_schema::{DataType, Field};

    fn sample_dataset() -> Dataset {
        let schema = Arc::new(Schema::new(vec![
            Field::new("region", DataType::Utf8, false),
            Field::new("amount", DataType::Float64, false),
            Field::new("customer", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["us", "eu", "us", "eu", "us"])) as ArrayRef,
                Arc::new(Float64Array::from(vec![10.0, 20.0, 30.0, 40.0, 50.0])) as ArrayRef,
                Arc::new(StringArray::from(vec!["c1", "c2", "c1", "c3", "c4"])) as ArrayRef,
            ],
        )
        .unwrap();

        let mut ds = Dataset::new();
        ds.register_schema("Order", schema).unwrap();
        ds.append_record_batch("Order", batch).unwrap();
        ds
    }

    #[tokio::test]
    async fn group_by_computes_multiple_aggregates() {
        let mut ds = sample_dataset();
        let sys = GroupBySystem::new(
            "Order",
            "RegionSummary",
            ["region"],
            vec![
                AggregateSpec::sum("amount").alias("total_amount"),
                AggregateSpec::count_distinct("customer").alias("unique_customers"),
                AggregateSpec::count_all().alias("order_count"),
            ],
        )
        .unwrap();

        let _out_schema = sys
            .output_schema(&ds.schemas().get("Order").unwrap())
            .unwrap();

        sys.run(&mut ds).await.unwrap();

        let out = ds.batch_named("RegionSummary").unwrap();
        assert_eq!(out.num_rows(), 2);

        let regions = out
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let totals = out
            .column(1)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let uniq = out.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
        let counts = out.column(3).as_any().downcast_ref::<Int64Array>().unwrap();

        assert_eq!(regions.value(0), "us");
        assert!((totals.value(0) - 90.0).abs() < 1e-9);
        assert_eq!(uniq.value(0), 2);
        assert_eq!(counts.value(0), 3);

        assert_eq!(regions.value(1), "eu");
        assert!((totals.value(1) - 60.0).abs() < 1e-9);
        assert_eq!(uniq.value(1), 2);
        assert_eq!(counts.value(1), 2);
    }

    #[tokio::test]
    async fn global_group_by_empty_batch_returns_one_row_and_keyed_returns_zero() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("region", DataType::Utf8, false),
            Field::new("amount", DataType::Float64, false),
        ]));
        let mut ds = Dataset::new();
        ds.register_schema("Order", schema.clone()).unwrap();

        let global_sys = GroupBySystem::new(
            "Order",
            "GlobalOut",
            Vec::<&str>::new(),
            vec![AggregateSpec::count_all(), AggregateSpec::sum("amount")],
        )
        .unwrap();
        ds.register_schema("GlobalOut", global_sys.output_schema(&schema).unwrap())
            .unwrap();
        global_sys.run(&mut ds).await.unwrap();
        let out = ds.batch_named("GlobalOut").unwrap();
        assert_eq!(out.num_rows(), 1);
        assert_eq!(
            out.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            0
        );
        assert!(
            out.column(1)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .is_null(0)
        );

        let keyed_sys = GroupBySystem::new(
            "Order",
            "KeyedOut",
            ["region"],
            vec![AggregateSpec::sum("amount")],
        )
        .unwrap();
        let mut ds_keyed = Dataset::new();
        ds_keyed.register_schema("Order", schema.clone()).unwrap();
        ds_keyed
            .register_schema("KeyedOut", keyed_sys.output_schema(&schema).unwrap())
            .unwrap();
        keyed_sys.run(&mut ds_keyed).await.unwrap();
        assert_eq!(ds_keyed.batch_named("KeyedOut").unwrap().num_rows(), 0);
    }

    #[test]
    fn group_by_list_agg_on_non_nullable_column_builds_batch() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, false),
            Field::new("id", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["a", "a", "b"])) as ArrayRef,
                Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
            ],
        )
        .unwrap();
        let sys = GroupBySystem::in_place("T", ["k"], vec![AggregateSpec::list_agg("id")]).unwrap();
        let out = sys.execute_batch(&batch).unwrap();
        let DataType::List(item) = out.schema().field(1).data_type().clone() else {
            panic!("list_agg must produce a List column");
        };
        assert!(item.is_nullable());
        let lists = out
            .column(1)
            .as_any()
            .downcast_ref::<arrow_array::ListArray>()
            .unwrap();
        let values = |i: usize| -> Vec<i64> {
            lists
                .value(i)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        };
        assert_eq!(values(0), vec![1, 2]);
        assert_eq!(values(1), vec![3]);
    }

    #[test]
    fn colliding_output_names_are_refused() {
        let err = GroupBySystem::new("Order", "S", ["count"], vec![AggregateSpec::count_all()])
            .unwrap_err();
        assert!(matches!(err, SaciError::Configuration { .. }), "{err:?}");
        assert!(err.to_string().contains("'count'"), "{err}");
        assert!(
            GroupBySystem::new(
                "Order",
                "S",
                ["region"],
                vec![AggregateSpec::sum("amount"), AggregateSpec::sum("amount")],
            )
            .is_err()
        );
    }
}
