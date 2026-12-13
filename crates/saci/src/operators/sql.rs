//! Embedded zero-dependency SQL query engine ([`SqlQuery`] and [`SqlSystem`]).
//!
//! Supports declarative queries of the form:
//!
//! ```sql
//! SELECT [DISTINCT] <select_list>
//! FROM <component> [[AS] <alias>]
//! [ [INNER|LEFT|RIGHT|FULL|CROSS|SEMI|ANTI] JOIN <component> [[AS] <alias>] [ON <cond>] ]...
//! [WHERE <predicate>]
//! [GROUP BY <expr>, ...]
//! [HAVING <predicate>]
//! [ORDER BY <expr> [ASC|DESC] [NULLS FIRST|NULLS LAST], ...]
//! [LIMIT <n> [OFFSET <m>]]
//! ```
//!
//! Each table needs its own alias. A bare integer in `ORDER BY` or `GROUP BY`
//! is a position in the select list (`ORDER BY 2 DESC`). An `ON` condition
//! needs at least one equality between the two sides; every other conjunct is
//! a residual that decides which equal-key pairs match, for every join kind
//! (an outer join null-extends a row whose pairs all fail it).
//!
//! A query is planned once per set of input schemas: the join keys, residuals,
//! wildcard expansion, `ORDER BY` resolution and aggregate rewrite are done
//! then, and each batch only runs the plan.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions, UInt32Array};
use arrow_schema::{Field, Schema, SchemaRef};
use arrow_select::filter::filter_record_batch;
use arrow_select::take::take;
use async_trait::async_trait;

use crate::dataset::{Dataset, intern_component_name};
use crate::error::{SaciError, SaciResult};
use crate::system::{System, SystemMeta};

use super::aggregate::{AggregateOp, AggregateSpec};
use super::deduplicate::DeduplicateSystem;
use super::expr::{BinaryOp, Expr, ExprParser, ScalarValue, Token, null_as_false, tokenize};
use super::group_by::GroupBySystem;
use super::join::{
    JoinKey, JoinKind, JoinPairs, JoinSystem, materialize_join_pairs, pair_rows, semi_anti_rows,
};
use super::sort::{SortKey, SortSystem};

/// Table reference in `FROM` or `JOIN`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqlTableRef {
    /// Component name in [`Dataset`].
    pub component: String,
    /// Qualifier alias (`component` when omitted).
    pub alias: String,
}

/// A parsed `JOIN` clause in a [`SqlQuery`].
#[derive(Debug, Clone, PartialEq)]
pub struct SqlJoinClause {
    /// Join semantic kind (`None` represents `CROSS JOIN`).
    pub kind: Option<JoinKind>,
    /// Right-hand component reference.
    pub table: SqlTableRef,
    /// Optional `ON` join condition.
    pub on: Option<Expr>,
}

/// An item in the `SELECT` projection list.
#[derive(Debug, Clone, PartialEq)]
pub enum SqlSelectItem {
    /// `*` or `qualifier.*`
    Wildcard {
        /// Optional table/alias qualifier before `.*`.
        qualifier: Option<String>,
    },
    /// `<expr> [AS <alias>]`
    Expr {
        /// Scalar or aggregate expression.
        expr: Expr,
        /// Output column name (inferred when omitted).
        alias: Option<String>,
    },
}

/// Parsed SQL `ORDER BY` item.
#[derive(Debug, Clone, PartialEq)]
pub struct SqlOrderItem {
    /// Ordering expression (a position in the select list parses to the
    /// column it names).
    pub expr: Expr,
    /// `true` for ascending (`ASC`, default), `false` for `DESC`.
    pub ascending: bool,
    /// `Some(true)` for `NULLS FIRST`, `Some(false)` for `NULLS LAST`; `None`
    /// puts NULLs last for ASC and DESC.
    pub nulls_first: Option<bool>,
}

/// Parsed AST of a single SQL `SELECT` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct SqlQuery {
    /// `SELECT DISTINCT` flag.
    pub distinct: bool,
    /// Projection items.
    pub select: Vec<SqlSelectItem>,
    /// Base `FROM` table.
    pub from: SqlTableRef,
    /// Ordered `JOIN` clauses.
    pub joins: Vec<SqlJoinClause>,
    /// Optional `WHERE` predicate.
    pub where_clause: Option<Expr>,
    /// `GROUP BY` expressions.
    pub group_by: Vec<Expr>,
    /// Optional `HAVING` predicate over grouped columns / aggregates.
    pub having: Option<Expr>,
    /// `ORDER BY` specification.
    pub order_by: Vec<SqlOrderItem>,
    /// Optional `LIMIT`.
    pub limit: Option<usize>,
    /// Optional `OFFSET`.
    pub offset: usize,
}

impl SqlQuery {
    /// Parses a SQL `SELECT` query string into a [`SqlQuery`] AST.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] on syntax errors, unsupported
    /// clauses, a repeated table alias, or an `ORDER BY`/`GROUP BY` position
    /// outside the select list.
    pub fn parse(sql: &str) -> SaciResult<Self> {
        let tokens = tokenize(sql)?;
        let mut p = SqlParser::new(&tokens);
        let q = p.parse_query()?;
        if !p.inner.is_eof() {
            return Err(SaciError::configuration(format!(
                "unexpected trailing token '{}' in SQL query",
                p.inner.peek_display()
            )));
        }
        Ok(q)
    }

    /// Returns all unique component names read by this query (`FROM` and `JOIN`s).
    #[must_use]
    pub fn source_components(&self) -> Vec<&str> {
        let mut out = vec![self.from.component.as_str()];
        for j in &self.joins {
            if !out.contains(&j.table.component.as_str()) {
                out.push(j.table.component.as_str());
            }
        }
        out
    }

    /// The `FROM` table, then each `JOIN` table.
    fn tables(&self) -> impl Iterator<Item = &SqlTableRef> {
        std::iter::once(&self.from).chain(self.joins.iter().map(|j| &j.table))
    }

    fn is_grouped(&self) -> bool {
        !self.group_by.is_empty()
            || self.having.is_some()
            || self.select.iter().any(|item| match item {
                SqlSelectItem::Expr { expr, .. } => expr.contains_aggregate(),
                SqlSelectItem::Wildcard { .. } => false,
            })
            || self.order_by.iter().any(|o| o.expr.contains_aggregate())
    }
}

/// Executes a parsed [`SqlQuery`] over a [`Dataset`], writing its output batch to
/// `target_component`.
#[derive(Debug, Clone)]
pub struct SqlSystem {
    query: SqlQuery,
    reads: Vec<&'static str>,
    target_component: &'static str,
    /// The plan for the last input schemas seen, shared by clones.
    plan: Arc<Mutex<Option<Arc<SqlPlan>>>>,
}

impl SqlSystem {
    /// Parses `sql` and writes the query result to `target_component`.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] on invalid SQL syntax.
    pub fn parse(target_component: impl AsRef<str>, sql: &str) -> SaciResult<Self> {
        let query = SqlQuery::parse(sql)?;
        let reads = query
            .source_components()
            .into_iter()
            .map(intern_component_name)
            .collect();
        let target_component = intern_component_name(target_component.as_ref());
        Ok(Self {
            query,
            reads,
            target_component,
            plan: Arc::new(Mutex::new(None)),
        })
    }

    /// Parses `sql` and overwrites `component` in place.
    ///
    /// # Errors
    ///
    /// Same as [`Self::parse`].
    pub fn in_place(component: impl AsRef<str>, sql: &str) -> SaciResult<Self> {
        Self::parse(component, sql)
    }

    /// Returns the parsed [`SqlQuery`].
    #[must_use]
    pub fn query(&self) -> &SqlQuery {
        &self.query
    }

    /// Returns the deduplicated list of source components read by this query.
    #[must_use]
    pub fn source_components(&self) -> &[&'static str] {
        &self.reads
    }

    /// Infers the output Arrow [`SchemaRef`] given `(component_name, Schema)` pairs.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError`] if any referenced source schema or column is
    /// missing, or the query does not plan against these schemas (an unknown
    /// `ORDER BY` column, a column missing from `GROUP BY`, ...).
    pub fn infer_output_schema(&self, schemas: &[(&str, &Schema)]) -> SaciResult<SchemaRef> {
        let mut empty_batches = HashMap::with_capacity(schemas.len());
        for (name, schema) in schemas {
            empty_batches.insert(*name, RecordBatch::new_empty(Arc::new((*schema).clone())));
        }
        let result = self.execute_batches(&empty_batches)?;
        Ok(result.schema())
    }

    /// Executes the SQL query against named input [`RecordBatch`]es.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError`] when any referenced component or column is missing or an
    /// expression/aggregate fails.
    pub fn execute_batches(&self, inputs: &HashMap<&str, RecordBatch>) -> SaciResult<RecordBatch> {
        let mut batches: Vec<&RecordBatch> = Vec::with_capacity(1 + self.query.joins.len());
        for table in self.query.tables() {
            batches.push(
                inputs
                    .get(table.component.as_str())
                    .ok_or_else(|| SaciError::component_not_registered(&table.component))?,
            );
        }
        let schemas: Vec<SchemaRef> = batches.iter().map(|b| b.schema()).collect();
        self.plan_for(&schemas)?.run(&batches)
    }

    /// The plan for `schemas`, built on first use and again whenever they change.
    fn plan_for(&self, schemas: &[SchemaRef]) -> SaciResult<Arc<SqlPlan>> {
        let cached = self
            .plan
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        if let Some(plan) = cached
            && plan.schemas.len() == schemas.len()
            && plan
                .schemas
                .iter()
                .zip(schemas)
                .all(|(a, b)| Arc::ptr_eq(a, b) || a == b)
        {
            return Ok(plan);
        }
        let plan = Arc::new(SqlPlan::build(&self.query, schemas)?);
        *self.plan.lock().unwrap_or_else(PoisonError::into_inner) = Some(Arc::clone(&plan));
        Ok(plan)
    }

    #[cfg(test)]
    fn cached_plan(&self) -> Option<Arc<SqlPlan>> {
        self.plan
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn run_impl(&self, data: &mut Dataset) -> SaciResult<()> {
        let mut inputs: HashMap<&str, RecordBatch> = HashMap::with_capacity(self.reads.len());
        for &comp in &self.reads {
            inputs.insert(comp, data.batch_named(comp)?.clone());
        }
        let out = self.execute_batches(&inputs)?;
        data.put_batch_named(self.target_component, out)
    }
}

#[async_trait]
impl System for SqlSystem {
    fn meta(&self) -> SystemMeta {
        let mut meta = SystemMeta::new("sql");
        for &r in &self.reads {
            meta = meta.reads_all_named(r);
        }
        meta.writes_all_named(self.target_component)
    }

    async fn run(&self, data: &mut Dataset) -> Result<(), SaciError> {
        self.run_impl(data)
    }

    fn run_sync(&self, data: &mut Dataset) -> Option<Result<(), SaciError>> {
        Some(self.run_impl(data))
    }
}

// ---------------------------------------------------------------------------
// Plan
// ---------------------------------------------------------------------------

/// A column of a qualified input: its internal name (`alias.col#idx`, unique
/// across the query), the table alias and the column's own name.
#[derive(Debug, Clone)]
struct ColumnOrigin {
    internal_name: String,
    qualifier: String,
    bare_name: String,
}

/// `schema` with every field renamed `alias.name#idx` and made nullable.
fn qualify_schema(schema: &Schema, qualifier: &str) -> (SchemaRef, Vec<ColumnOrigin>) {
    let mut fields = Vec::with_capacity(schema.fields().len());
    let mut origins = Vec::with_capacity(schema.fields().len());
    for (idx, f) in schema.fields().iter().enumerate() {
        let internal = format!("{qualifier}.{}#{idx}", f.name());
        fields.push(Field::new(&internal, f.data_type().clone(), true));
        origins.push(ColumnOrigin {
            internal_name: internal,
            qualifier: qualifier.to_string(),
            bare_name: f.name().clone(),
        });
    }
    (Arc::new(Schema::new(fields)), origins)
}

fn resolve_origin<'a>(origins: &'a [ColumnOrigin], ref_name: &str) -> SaciResult<&'a str> {
    if let Some((q, bare)) = ref_name.split_once('.') {
        let mut matches = origins
            .iter()
            .filter(|o| o.qualifier == q && o.bare_name == bare);
        return match (matches.next(), matches.next()) {
            (Some(o), None) => Ok(o.internal_name.as_str()),
            (None, _) => Err(SaciError::field_not_found("SqlSystem", ref_name)),
            _ => Err(SaciError::configuration(format!(
                "ambiguous column '{ref_name}'"
            ))),
        };
    }
    let mut matches = origins.iter().filter(|o| o.bare_name == ref_name);
    match (matches.next(), matches.next()) {
        (Some(o), None) => Ok(o.internal_name.as_str()),
        (None, _) => Err(SaciError::field_not_found("SqlSystem", ref_name)),
        _ => Err(SaciError::configuration(format!(
            "ambiguous column '{ref_name}' (qualify with table alias)"
        ))),
    }
}

/// `expr` with every column reference replaced by its internal name.
fn qualify_expr(expr: &Expr, origins: &[ColumnOrigin]) -> SaciResult<Expr> {
    if let Expr::Column(name) = expr {
        return Ok(Expr::Column(resolve_origin(origins, name)?.to_string()));
    }
    expr.try_map_children(&mut |child| qualify_expr(child, origins))
}

fn split_conjuncts<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
    match expr {
        Expr::Binary {
            left,
            op: BinaryOp::And,
            right,
        } => {
            split_conjuncts(left, out);
            split_conjuncts(right, out);
        }
        other => out.push(other),
    }
}

fn with_rows(batch_rows: usize) -> RecordBatchOptions {
    RecordBatchOptions::new().with_row_count(Some(batch_rows))
}

/// The `ON` conjuncts that are not key equalities, with the columns they read.
#[derive(Debug)]
struct Residual {
    expr: Expr,
    /// `(from the left input, column index)` for each column `expr` reads.
    cols: Vec<(bool, usize)>,
    /// The narrow schema over `cols`.
    schema: SchemaRef,
}

impl Residual {
    fn build(expr: Expr, left: &Schema, right: &Schema) -> SaciResult<Self> {
        let mut cols = Vec::new();
        let mut fields = Vec::new();
        for name in expr.referenced_columns() {
            if let Ok(idx) = left.index_of(&name) {
                cols.push((true, idx));
                fields.push(left.field(idx).clone());
            } else if let Ok(idx) = right.index_of(&name) {
                cols.push((false, idx));
                fields.push(right.field(idx).clone());
            } else {
                return Err(SaciError::field_not_found("SqlSystem", &name));
            }
        }
        Ok(Self {
            expr,
            cols,
            schema: Arc::new(Schema::new(fields)),
        })
    }

    /// The pairs of `pairs` the residual accepts; a NULL result rejects.
    fn retain(
        &self,
        left: &RecordBatch,
        right: &RecordBatch,
        pairs: JoinPairs,
    ) -> SaciResult<JoinPairs> {
        if pairs.left.is_empty() {
            return Ok(pairs);
        }
        let left_rows = UInt32Array::from(pairs.left.clone());
        let right_rows = UInt32Array::from(pairs.right.clone());
        let mut cols = Vec::with_capacity(self.cols.len());
        for &(from_left, idx) in &self.cols {
            let (source, rows) = if from_left {
                (left, &left_rows)
            } else {
                (right, &right_rows)
            };
            cols.push(
                take(source.column(idx).as_ref(), rows, None)
                    .map_err(|e| SaciError::generic(format!("SQL JOIN residual take: {e}")))?,
            );
        }
        let narrow = RecordBatch::try_new_with_options(
            self.schema.clone(),
            cols,
            &with_rows(pairs.left.len()),
        )
        .map_err(|e| SaciError::generic(format!("SQL JOIN residual batch: {e}")))?;
        let mask = null_as_false(&self.expr.evaluate_predicate(&narrow)?);
        let mut kept = JoinPairs::default();
        for i in 0..mask.len() {
            if mask.value(i) {
                kept.left.push(pairs.left[i]);
                kept.right.push(pairs.right[i]);
            }
        }
        Ok(kept)
    }
}

#[derive(Debug)]
enum JoinStep {
    Cross {
        out_schema: SchemaRef,
    },
    Keyed {
        kind: JoinKind,
        join: JoinSystem,
        out_schema: SchemaRef,
        residual: Option<Residual>,
    },
}

impl JoinStep {
    /// Plans `clause` over the left side so far and the right table.
    fn build(
        clause: &SqlJoinClause,
        left_schema: &SchemaRef,
        left_origins: &[ColumnOrigin],
        right_schema: &SchemaRef,
        right_origins: &[ColumnOrigin],
    ) -> SaciResult<Self> {
        let Some(kind) = clause.kind else {
            let fields: Vec<Field> = left_schema
                .fields()
                .iter()
                .chain(right_schema.fields())
                .map(|f| f.as_ref().clone())
                .collect();
            return Ok(Self::Cross {
                out_schema: Arc::new(Schema::new(fields)),
            });
        };
        let on_expr = clause.on.as_ref().ok_or_else(|| {
            SaciError::configuration(format!("{kind:?} JOIN requires an ON condition"))
        })?;

        let combined: Vec<ColumnOrigin> =
            left_origins.iter().chain(right_origins).cloned().collect();
        let left_set: HashSet<&str> = left_origins
            .iter()
            .map(|o| o.internal_name.as_str())
            .collect();
        let right_set: HashSet<&str> = right_origins
            .iter()
            .map(|o| o.internal_name.as_str())
            .collect();

        let mut conjuncts = Vec::new();
        split_conjuncts(on_expr, &mut conjuncts);
        let mut keys = Vec::new();
        let mut residual: Vec<Expr> = Vec::new();
        for c in conjuncts {
            if let Expr::Binary {
                left: l,
                op: BinaryOp::Eq,
                right: r,
            } = c
                && let (Expr::Column(ln), Expr::Column(rn)) = (l.as_ref(), r.as_ref())
            {
                let li = resolve_origin(&combined, ln)?;
                let ri = resolve_origin(&combined, rn)?;
                if left_set.contains(li) && right_set.contains(ri) {
                    keys.push(JoinKey::new(li, ri));
                    continue;
                }
                if left_set.contains(ri) && right_set.contains(li) {
                    keys.push(JoinKey::new(ri, li));
                    continue;
                }
            }
            residual.push(qualify_expr(c, &combined)?);
        }
        if keys.is_empty() {
            return Err(SaciError::configuration(
                "SQL JOIN ON condition must contain at least one equality key across left and right inputs",
            ));
        }

        let join = JoinSystem::new("_l", "_r", "_out", kind, keys)?;
        let out_schema = join.output_schema(left_schema, right_schema)?;
        let residual = residual
            .into_iter()
            .reduce(|acc, next| Expr::binary(acc, BinaryOp::And, next))
            .map(|expr| Residual::build(expr, left_schema, right_schema))
            .transpose()?;
        Ok(Self::Keyed {
            kind,
            join,
            out_schema,
            residual,
        })
    }

    /// Whether the right table's columns stay visible after this join.
    fn exposes_right(&self) -> bool {
        !matches!(
            self,
            Self::Keyed {
                kind: JoinKind::Semi | JoinKind::Anti,
                ..
            }
        )
    }

    fn out_schema(&self) -> &SchemaRef {
        match self {
            Self::Cross { out_schema } | Self::Keyed { out_schema, .. } => out_schema,
        }
    }

    fn run(&self, left: &RecordBatch, right: &RecordBatch) -> SaciResult<RecordBatch> {
        match self {
            Self::Cross { out_schema } => cross_join_batches(left, right, out_schema),
            Self::Keyed {
                kind,
                join,
                out_schema,
                residual,
            } => {
                let mut pairs = join.matching_pairs(left, right)?;
                if let Some(residual) = residual {
                    pairs = residual.retain(left, right, pairs)?;
                }
                if matches!(kind, JoinKind::Semi | JoinKind::Anti) {
                    let keep = UInt32Array::from(semi_anti_rows(*kind, left.num_rows(), &pairs));
                    let cols = left
                        .columns()
                        .iter()
                        .map(|c| {
                            take(c.as_ref(), &keep, None).map_err(|e| {
                                SaciError::generic(format!("SQL semi/anti join take: {e}"))
                            })
                        })
                        .collect::<SaciResult<Vec<_>>>()?;
                    RecordBatch::try_new_with_options(
                        out_schema.clone(),
                        cols,
                        &with_rows(keep.len()),
                    )
                    .map_err(|e| SaciError::generic(format!("SQL semi/anti join batch: {e}")))
                } else {
                    let rows = pair_rows(*kind, left.num_rows(), right.num_rows(), &pairs);
                    materialize_join_pairs(left, right, out_schema, &rows)
                }
            }
        }
    }
}

fn cross_join_batches(
    left: &RecordBatch,
    right: &RecordBatch,
    schema: &SchemaRef,
) -> SaciResult<RecordBatch> {
    let ln = left.num_rows();
    let rn = right.num_rows();
    if ln == 0 || rn == 0 {
        return Ok(RecordBatch::new_empty(schema.clone()));
    }

    let mut l_indices = Vec::with_capacity(ln * rn);
    let mut r_indices = Vec::with_capacity(ln * rn);
    for li in 0..ln {
        for ri in 0..rn {
            l_indices.push(li as u32);
            r_indices.push(ri as u32);
        }
    }
    let l_idx = UInt32Array::from(l_indices);
    let r_idx = UInt32Array::from(r_indices);

    let mut cols = Vec::with_capacity(schema.fields().len());
    for c in left.columns() {
        cols.push(
            take(c.as_ref(), &l_idx, None)
                .map_err(|e| SaciError::generic(format!("CROSS JOIN left take: {e}")))?,
        );
    }
    for c in right.columns() {
        cols.push(
            take(c.as_ref(), &r_idx, None)
                .map_err(|e| SaciError::generic(format!("CROSS JOIN right take: {e}")))?,
        );
    }
    RecordBatch::try_new_with_options(schema.clone(), cols, &with_rows(ln * rn))
        .map_err(|e| SaciError::generic(format!("CROSS JOIN batch: {e}")))
}

/// How one output column of a flat (ungrouped) query is produced.
#[derive(Debug)]
enum FlatSource {
    /// An input column, by index into the joined batch.
    Column(usize),
    /// An expression over the joined batch.
    Computed(Expr),
}

#[derive(Debug)]
struct FlatItem {
    name: String,
    source: FlatSource,
    /// The qualified expression this item computes, to match `ORDER BY` against.
    qualified: Expr,
}

/// What one `ORDER BY` key sorts by.
#[derive(Debug)]
enum OrderKey {
    /// An output column.
    Output(usize),
    /// An expression over the projected columns' names (an alias used inside
    /// an expression).
    Projected(Expr),
    /// An expression over the pre-projection (joined, filtered) batch.
    Pre(Expr),
}

#[derive(Debug)]
struct OrderPlan {
    keys: Vec<OrderKey>,
    sort: SortSystem,
}

fn build_sort(items: impl Iterator<Item = (bool, Option<bool>)>) -> SaciResult<SortSystem> {
    let keys: Vec<SortKey> = items
        .enumerate()
        .map(|(idx, (ascending, nulls_first))| {
            let name = format!("__sql_ord_{idx}");
            let key = if ascending {
                SortKey::asc(&name)
            } else {
                SortKey::desc(&name)
            };
            match nulls_first {
                Some(nf) => key.nulls_first(nf),
                None => key,
            }
        })
        .collect();
    SortSystem::in_place("_s", keys)
}

/// Sorts `batch` by `keys` (one array per sort key), dropping the key columns
/// again. The keys are computed before the one-row shortcut so an invalid key
/// is an error whatever the row count.
fn sort_with_keys(
    sort: &SortSystem,
    batch: &RecordBatch,
    keys: Vec<ArrayRef>,
) -> SaciResult<RecordBatch> {
    if batch.num_rows() <= 1 {
        return Ok(batch.clone());
    }
    let kept = batch.num_columns();
    let mut fields: Vec<Field> = batch
        .schema_ref()
        .fields()
        .iter()
        .map(|f| f.as_ref().clone())
        .collect();
    let mut cols: Vec<ArrayRef> = batch.columns().to_vec();
    for (idx, arr) in keys.into_iter().enumerate() {
        fields.push(Field::new(
            format!("__sql_ord_{idx}"),
            arr.data_type().clone(),
            true,
        ));
        cols.push(arr);
    }
    let extended = RecordBatch::try_new_with_options(
        Arc::new(Schema::new(fields)),
        cols,
        &with_rows(batch.num_rows()),
    )
    .map_err(|e| SaciError::generic(format!("SQL sort prepare: {e}")))?;
    let sorted = sort.execute_batch(&extended)?;
    let kept: Vec<usize> = (0..kept).collect();
    sorted
        .project(&kept)
        .map_err(|e| SaciError::generic(format!("SQL sort finish: {e}")))
}

impl OrderPlan {
    fn apply(&self, projected: &RecordBatch, pre: &RecordBatch) -> SaciResult<RecordBatch> {
        let mut keys = Vec::with_capacity(self.keys.len());
        for key in &self.keys {
            keys.push(match key {
                OrderKey::Output(idx) => projected.column(*idx).clone(),
                OrderKey::Projected(expr) => expr.evaluate(projected)?,
                OrderKey::Pre(expr) => expr.evaluate(pre)?,
            });
        }
        sort_with_keys(&self.sort, projected, keys)
    }

    /// Resolves `ORDER BY` of a flat query: an output column by name, an
    /// expression equal to a select item, an alias used inside an expression,
    /// or (without `DISTINCT`) an expression over the input columns.
    fn build(
        query: &SqlQuery,
        items: &[FlatItem],
        origins: &[ColumnOrigin],
    ) -> SaciResult<Option<Self>> {
        if query.order_by.is_empty() {
            return Ok(None);
        }
        let mut keys = Vec::with_capacity(query.order_by.len());
        for order in &query.order_by {
            keys.push(Self::resolve_key(
                &order.expr,
                query.distinct,
                items,
                origins,
            )?);
        }
        let sort = build_sort(query.order_by.iter().map(|o| (o.ascending, o.nulls_first)))?;
        Ok(Some(Self { keys, sort }))
    }

    fn resolve_key(
        expr: &Expr,
        distinct: bool,
        items: &[FlatItem],
        origins: &[ColumnOrigin],
    ) -> SaciResult<OrderKey> {
        if let Expr::Column(name) = expr
            && !name.contains('.')
            && let Some(idx) = items.iter().position(|it| it.name == *name)
        {
            return Ok(OrderKey::Output(idx));
        }
        match qualify_expr(expr, origins) {
            Ok(qualified) => {
                if let Some(idx) = items.iter().position(|it| it.qualified == qualified) {
                    Ok(OrderKey::Output(idx))
                } else if distinct {
                    Err(SaciError::configuration(
                        "ORDER BY expression must appear in the select list with DISTINCT",
                    ))
                } else {
                    Ok(OrderKey::Pre(qualified))
                }
            }
            Err(err) => {
                let over_outputs = expr
                    .referenced_columns()
                    .iter()
                    .all(|c| items.iter().any(|it| it.name == *c));
                if over_outputs {
                    Ok(OrderKey::Projected(expr.clone()))
                } else {
                    Err(err)
                }
            }
        }
    }
}

/// The aggregate rewrite of a grouped query's expressions.
struct GroupRewriter<'a> {
    origins: &'a [ColumnOrigin],
    /// `GROUP BY` expressions (qualified) and the pre-group column holding each.
    groups: &'a [(Expr, String)],
    /// `(column, qualified argument)` for each aggregate input.
    agg_inputs: Vec<(String, Expr)>,
    specs: Vec<AggregateSpec>,
}

impl GroupRewriter<'_> {
    /// `expr` over the grouped batch: an aggregate becomes its output column,
    /// a `GROUP BY` expression its group column; any other column is an error.
    fn rewrite(&mut self, expr: &Expr) -> SaciResult<Expr> {
        if let Expr::Aggregate { op, arg } = expr {
            return self.aggregate(op, arg.as_deref());
        }
        if !expr.contains_aggregate()
            && let Ok(qualified) = qualify_expr(expr, self.origins)
            && let Some((_, column)) = self.groups.iter().find(|(g, _)| *g == qualified)
        {
            return Ok(Expr::Column(column.clone()));
        }
        match expr {
            Expr::Column(name) => Err(SaciError::configuration(format!(
                "column '{name}' must appear in GROUP BY or be inside an aggregate function"
            ))),
            Expr::Literal(_) => Ok(expr.clone()),
            other => other.try_map_children(&mut |child| self.rewrite(child)),
        }
    }

    fn aggregate(&mut self, op: &AggregateOp, arg: Option<&Expr>) -> SaciResult<Expr> {
        let n = self.specs.len();
        let alias = format!("__sql_agg_{n}");
        let spec = match arg {
            None => {
                if *op != AggregateOp::CountAll {
                    return Err(SaciError::configuration(format!(
                        "{op:?}(*) is only valid for COUNT(*)"
                    )));
                }
                AggregateSpec::count_all().alias(&alias)
            }
            Some(inner) => {
                let input = format!("__sql_agg_in_{n}");
                self.agg_inputs
                    .push((input.clone(), qualify_expr(inner, self.origins)?));
                AggregateSpec::new(&input, op.clone()).alias(&alias)
            }
        };
        spec.validate()?;
        self.specs.push(spec);
        Ok(Expr::Column(alias))
    }
}

#[derive(Debug)]
struct GroupedPlan {
    /// `(column, expression)` appended to the joined batch before grouping:
    /// the `GROUP BY` keys, then the aggregate arguments.
    pre_columns: Vec<(String, Expr)>,
    group_by: GroupBySystem,
    having: Option<Expr>,
    order: Vec<Expr>,
    sort: Option<SortSystem>,
    select: Vec<(String, Expr)>,
}

impl GroupedPlan {
    fn build(query: &SqlQuery, origins: &[ColumnOrigin]) -> SaciResult<Self> {
        let mut groups: Vec<(Expr, String)> = Vec::with_capacity(query.group_by.len());
        let mut pre_columns: Vec<(String, Expr)> = Vec::new();
        for (i, g) in query.group_by.iter().enumerate() {
            let qualified = qualify_expr(g, origins)?;
            let column = format!("__sql_grp_{i}");
            pre_columns.push((column.clone(), qualified.clone()));
            groups.push((qualified, column));
        }
        let group_columns: Vec<String> = groups.iter().map(|(_, c)| c.clone()).collect();

        let mut rewriter = GroupRewriter {
            origins,
            groups: &groups,
            agg_inputs: Vec::new(),
            specs: Vec::new(),
        };
        let mut select = Vec::with_capacity(query.select.len());
        let mut used = HashSet::new();
        for item in &query.select {
            match item {
                SqlSelectItem::Wildcard { .. } => {
                    return Err(SaciError::configuration(
                        "SELECT * cannot be combined with GROUP BY or aggregate functions",
                    ));
                }
                SqlSelectItem::Expr { expr, alias } => {
                    let name = alias.clone().unwrap_or_else(|| expr.default_alias());
                    if !used.insert(name.clone()) {
                        return Err(SaciError::configuration(format!(
                            "duplicate SELECT output column '{name}'"
                        )));
                    }
                    select.push((name, rewriter.rewrite(expr)?));
                }
            }
        }
        let having = query
            .having
            .as_ref()
            .map(|h| rewriter.rewrite(h))
            .transpose()?;
        let mut order = Vec::with_capacity(query.order_by.len());
        for item in &query.order_by {
            let aliased = match &item.expr {
                Expr::Column(name) => select.iter().find(|(alias, _)| alias == name),
                _ => None,
            };
            order.push(match aliased {
                Some((_, expr)) => expr.clone(),
                None => {
                    let rewritten = rewriter.rewrite(&item.expr)?;
                    if query.distinct && !select.iter().any(|(_, e)| *e == rewritten) {
                        return Err(SaciError::configuration(
                            "ORDER BY expression must appear in the select list with DISTINCT",
                        ));
                    }
                    rewritten
                }
            });
        }
        let sort = if order.is_empty() {
            None
        } else {
            Some(build_sort(
                query.order_by.iter().map(|o| (o.ascending, o.nulls_first)),
            )?)
        };

        let GroupRewriter {
            agg_inputs,
            mut specs,
            ..
        } = rewriter;
        // GroupBySystem needs an aggregate; `SELECT region ... GROUP BY region` has none.
        if specs.is_empty() {
            specs.push(AggregateSpec::count_all().alias("__sql_dummy_cnt"));
        }
        pre_columns.extend(agg_inputs);
        Ok(Self {
            pre_columns,
            group_by: GroupBySystem::new("_pre", "_grp", &group_columns, specs)?,
            having,
            order,
            sort,
            select,
        })
    }

    fn run(&self, working: &RecordBatch) -> SaciResult<RecordBatch> {
        let mut fields: Vec<Field> = working
            .schema_ref()
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect();
        let mut cols: Vec<ArrayRef> = working.columns().to_vec();
        for (name, expr) in &self.pre_columns {
            let arr = expr.evaluate(working)?;
            fields.push(Field::new(name, arr.data_type().clone(), true));
            cols.push(arr);
        }
        let pre = RecordBatch::try_new_with_options(
            Arc::new(Schema::new(fields)),
            cols,
            &with_rows(working.num_rows()),
        )
        .map_err(|e| SaciError::generic(format!("SQL pre-group batch: {e}")))?;

        let mut grouped = self.group_by.execute_batch(&pre)?;
        if let Some(having) = &self.having {
            let mask = having.evaluate_predicate(&grouped)?;
            grouped = filter_record_batch(&grouped, &mask)
                .map_err(|e| SaciError::generic(format!("SQL HAVING: {e}")))?;
        }
        // Sort before projecting, so `ORDER BY SUM(amount)` works unprojected.
        if let Some(sort) = &self.sort {
            let mut keys = Vec::with_capacity(self.order.len());
            for expr in &self.order {
                keys.push(expr.evaluate(&grouped)?);
            }
            grouped = sort_with_keys(sort, &grouped, keys)?;
        }

        let mut fields = Vec::with_capacity(self.select.len());
        let mut out = Vec::with_capacity(self.select.len());
        for (name, expr) in &self.select {
            let arr = expr.evaluate(&grouped)?;
            fields.push(Field::new(name, arr.data_type().clone(), true));
            out.push(arr);
        }
        RecordBatch::try_new_with_options(
            Arc::new(Schema::new(fields)),
            out,
            &with_rows(grouped.num_rows()),
        )
        .map_err(|e| SaciError::generic(format!("SQL grouped select batch: {e}")))
    }
}

#[derive(Debug)]
enum Body {
    Flat(Vec<FlatItem>),
    Grouped(Box<GroupedPlan>),
}

/// A query planned against one set of input schemas.
#[derive(Debug)]
struct SqlPlan {
    /// The raw input schemas (`FROM`, then each `JOIN`): the cache key.
    schemas: Vec<SchemaRef>,
    /// The qualified schema of each input.
    inputs: Vec<SchemaRef>,
    joins: Vec<JoinStep>,
    where_clause: Option<Expr>,
    body: Body,
    dedup: Option<DeduplicateSystem>,
    order: Option<OrderPlan>,
    limit: Option<usize>,
    offset: usize,
}

impl SqlPlan {
    fn build(query: &SqlQuery, schemas: &[SchemaRef]) -> SaciResult<Self> {
        let mut inputs = Vec::with_capacity(schemas.len());
        let mut input_origins = Vec::with_capacity(schemas.len());
        for (table, schema) in query.tables().zip(schemas) {
            let (qualified, origins) = qualify_schema(schema, &table.alias);
            inputs.push(qualified);
            input_origins.push(origins);
        }

        let mut joins = Vec::with_capacity(query.joins.len());
        let mut left_schema = inputs[0].clone();
        let mut origins = input_origins[0].clone();
        for (j, clause) in query.joins.iter().enumerate() {
            let step = JoinStep::build(
                clause,
                &left_schema,
                &origins,
                &inputs[j + 1],
                &input_origins[j + 1],
            )?;
            left_schema = step.out_schema().clone();
            if step.exposes_right() {
                origins.extend(input_origins[j + 1].iter().cloned());
            }
            joins.push(step);
        }

        let where_clause = query
            .where_clause
            .as_ref()
            .map(|pred| qualify_expr(pred, &origins))
            .transpose()?;

        let (body, order, names) = if query.is_grouped() {
            let grouped = GroupedPlan::build(query, &origins)?;
            let names: Vec<String> = grouped.select.iter().map(|(n, _)| n.clone()).collect();
            (Body::Grouped(Box::new(grouped)), None, names)
        } else {
            let items = Self::flat_items(query, &origins)?;
            let order = OrderPlan::build(query, &items, &origins)?;
            let names: Vec<String> = items.iter().map(|i| i.name.clone()).collect();
            (Body::Flat(items), order, names)
        };
        let dedup = query
            .distinct
            .then(|| DeduplicateSystem::in_place("_sql", names))
            .transpose()?
            .map(|d| d.stateful(false));

        Ok(Self {
            schemas: schemas.to_vec(),
            inputs,
            joins,
            where_clause,
            body,
            dedup,
            order,
            limit: query.limit,
            offset: query.offset,
        })
    }

    /// The select list of a flat query, with wildcards expanded.
    fn flat_items(query: &SqlQuery, origins: &[ColumnOrigin]) -> SaciResult<Vec<FlatItem>> {
        let mut items = Vec::new();
        let mut used = HashSet::new();
        for item in &query.select {
            match item {
                SqlSelectItem::Wildcard { qualifier } => {
                    let mut any = false;
                    for (idx, origin) in origins.iter().enumerate() {
                        if let Some(q) = qualifier
                            && origin.qualifier != *q
                        {
                            continue;
                        }
                        any = true;
                        let mut name = origin.bare_name.clone();
                        if !used.insert(name.clone()) {
                            name = format!("{}.{}", origin.qualifier, origin.bare_name);
                            used.insert(name.clone());
                        }
                        items.push(FlatItem {
                            name,
                            source: FlatSource::Column(idx),
                            qualified: Expr::Column(origin.internal_name.clone()),
                        });
                    }
                    if !any && let Some(q) = qualifier {
                        return Err(SaciError::configuration(format!(
                            "unknown qualifier '{q}' in SELECT {q}.*"
                        )));
                    }
                }
                SqlSelectItem::Expr { expr, alias } => {
                    let name = alias.clone().unwrap_or_else(|| expr.default_alias());
                    if !used.insert(name.clone()) {
                        return Err(SaciError::configuration(format!(
                            "duplicate SELECT output column '{name}'"
                        )));
                    }
                    let qualified = qualify_expr(expr, origins)?;
                    items.push(FlatItem {
                        name,
                        source: FlatSource::Computed(qualified.clone()),
                        qualified,
                    });
                }
            }
        }
        Ok(items)
    }

    fn run(&self, raw: &[&RecordBatch]) -> SaciResult<RecordBatch> {
        let mut qualified = Vec::with_capacity(raw.len());
        for (batch, schema) in raw.iter().zip(&self.inputs) {
            qualified.push(
                RecordBatch::try_new_with_options(
                    schema.clone(),
                    batch.columns().to_vec(),
                    &with_rows(batch.num_rows()),
                )
                .map_err(|e| SaciError::generic(format!("SQL input batch: {e}")))?,
            );
        }
        let mut working = qualified[0].clone();
        for (step, right) in self.joins.iter().zip(&qualified[1..]) {
            working = step.run(&working, right)?;
        }

        if let Some(pred) = &self.where_clause {
            let mask = pred.evaluate_predicate(&working)?;
            working = filter_record_batch(&working, &mask)
                .map_err(|e| SaciError::generic(format!("SQL WHERE filter: {e}")))?;
        }

        let mut out = match &self.body {
            Body::Grouped(grouped) => grouped.run(&working)?,
            Body::Flat(items) => {
                let mut fields = Vec::with_capacity(items.len());
                let mut cols = Vec::with_capacity(items.len());
                for item in items {
                    let arr = match &item.source {
                        FlatSource::Column(idx) => working.column(*idx).clone(),
                        FlatSource::Computed(expr) => expr.evaluate(&working)?,
                    };
                    fields.push(Field::new(&item.name, arr.data_type().clone(), true));
                    cols.push(arr);
                }
                RecordBatch::try_new_with_options(
                    Arc::new(Schema::new(fields)),
                    cols,
                    &with_rows(working.num_rows()),
                )
                .map_err(|e| SaciError::generic(format!("SQL projection batch: {e}")))?
            }
        };

        if let Some(dedup) = &self.dedup {
            out = dedup.deduplicate_batch_stateless(&out)?;
        }
        if let Some(order) = &self.order {
            out = order.apply(&out, &working)?;
        }
        if self.offset > 0 || self.limit.is_some() {
            let n = out.num_rows();
            let offset = self.offset.min(n);
            let avail = n - offset;
            let take_len = self.limit.map_or(avail, |l| l.min(avail));
            out = out.slice(offset, take_len);
        }
        Ok(out)
    }
}

// ---------------------------------------------------------------------------
// SQL Statement Parser
// ---------------------------------------------------------------------------

struct SqlParser<'a> {
    inner: ExprParser<'a>,
    tokens: &'a [Token],
}

impl<'a> SqlParser<'a> {
    fn new(tokens: &'a [Token]) -> Self {
        Self {
            inner: ExprParser::new(tokens),
            tokens,
        }
    }

    /// One expression, with aggregate calls allowed or refused.
    fn expr(&mut self, aggregates: bool) -> SaciResult<Expr> {
        self.inner.set_aggregates(aggregates);
        self.inner.parse_expr()
    }

    fn parse_query(&mut self) -> SaciResult<SqlQuery> {
        self.inner.expect_keyword("SELECT")?;
        let distinct = self.inner.eat_keyword("DISTINCT");
        let select = self.parse_select_list()?;
        self.inner.expect_keyword("FROM")?;
        let from = self.parse_table_ref()?;

        let mut joins = Vec::new();
        while let Some(join) = self.try_parse_join()? {
            joins.push(join);
        }
        let mut aliases = HashSet::new();
        for alias in std::iter::once(&from.alias).chain(joins.iter().map(|j| &j.table.alias)) {
            if !aliases.insert(alias.as_str()) {
                return Err(SaciError::configuration(format!(
                    "table alias '{alias}' is used twice; give each table in FROM and JOIN its own alias"
                )));
            }
        }

        let where_clause = if self.inner.eat_keyword("WHERE") {
            Some(self.expr(false)?)
        } else {
            None
        };

        let mut group_by = Vec::new();
        if self.inner.eat_keyword("GROUP") {
            self.inner.expect_keyword("BY")?;
            loop {
                let expr = self.expr(false)?;
                group_by.push(resolve_position(expr, &select, "GROUP BY", true)?);
                if !self.inner.eat(&Token::Comma) {
                    break;
                }
            }
        }

        let having = if self.inner.eat_keyword("HAVING") {
            Some(self.expr(true)?)
        } else {
            None
        };

        let mut order_by = Vec::new();
        if self.inner.eat_keyword("ORDER") {
            self.inner.expect_keyword("BY")?;
            loop {
                let expr = self.expr(true)?;
                let expr = resolve_position(expr, &select, "ORDER BY", false)?;
                let ascending = if self.inner.eat_keyword("DESC") {
                    false
                } else {
                    let _ = self.inner.eat_keyword("ASC");
                    true
                };
                let nulls_first = if self.inner.eat_keyword("NULLS") {
                    if self.inner.eat_keyword("FIRST") {
                        Some(true)
                    } else if self.inner.eat_keyword("LAST") {
                        Some(false)
                    } else {
                        return Err(SaciError::configuration(
                            "expected FIRST or LAST after NULLS",
                        ));
                    }
                } else {
                    None
                };
                order_by.push(SqlOrderItem {
                    expr,
                    ascending,
                    nulls_first,
                });
                if !self.inner.eat(&Token::Comma) {
                    break;
                }
            }
        }

        let limit = if self.inner.eat_keyword("LIMIT") {
            Some(self.inner.expect_usize()?)
        } else {
            None
        };

        let offset = if self.inner.eat_keyword("OFFSET") {
            self.inner.expect_usize()?
        } else {
            0
        };

        Ok(SqlQuery {
            distinct,
            select,
            from,
            joins,
            where_clause,
            group_by,
            having,
            order_by,
            limit,
            offset,
        })
    }

    fn parse_select_list(&mut self) -> SaciResult<Vec<SqlSelectItem>> {
        let mut items = Vec::new();
        loop {
            if self.inner.eat(&Token::Star) {
                items.push(SqlSelectItem::Wildcard { qualifier: None });
            } else if matches!(
                (
                    self.tokens.get(self.inner.pos()),
                    self.tokens.get(self.inner.pos() + 1),
                    self.tokens.get(self.inner.pos() + 2),
                ),
                (
                    Some(Token::Ident(_)) | Some(Token::QuotedIdent(_)),
                    Some(Token::Dot),
                    Some(Token::Star),
                )
            ) {
                let q = self.inner.expect_ident_name()?;
                self.inner.expect(&Token::Dot)?;
                self.inner.expect(&Token::Star)?;
                items.push(SqlSelectItem::Wildcard { qualifier: Some(q) });
            } else {
                let expr = self.expr(true)?;
                let has_alias = self.inner.eat_keyword("AS") || self.is_implicit_alias();
                let alias = if has_alias {
                    Some(self.inner.expect_ident_name()?)
                } else {
                    None
                };
                items.push(SqlSelectItem::Expr { expr, alias });
            }

            if !self.inner.eat(&Token::Comma) {
                break;
            }
        }
        Ok(items)
    }

    fn is_implicit_alias(&self) -> bool {
        match self.inner.peek() {
            Some(Token::QuotedIdent(_)) => true,
            Some(Token::Ident(s)) => !is_clause_keyword(s),
            _ => false,
        }
    }

    fn parse_table_ref(&mut self) -> SaciResult<SqlTableRef> {
        let component = self.inner.expect_ident_name()?;
        let has_alias = self.inner.eat_keyword("AS") || self.is_implicit_alias();
        let alias = if has_alias {
            self.inner.expect_ident_name()?
        } else {
            component.clone()
        };
        Ok(SqlTableRef { component, alias })
    }

    fn try_parse_join(&mut self) -> SaciResult<Option<SqlJoinClause>> {
        let kind = if self.inner.eat_keyword("JOIN") {
            Some(JoinKind::Inner)
        } else if self.inner.eat_keyword("INNER") {
            self.inner.expect_keyword("JOIN")?;
            Some(JoinKind::Inner)
        } else if self.inner.eat_keyword("LEFT") {
            let _ = self.inner.eat_keyword("OUTER");
            self.inner.expect_keyword("JOIN")?;
            Some(JoinKind::Left)
        } else if self.inner.eat_keyword("RIGHT") {
            let _ = self.inner.eat_keyword("OUTER");
            self.inner.expect_keyword("JOIN")?;
            Some(JoinKind::Right)
        } else if self.inner.eat_keyword("FULL") {
            let _ = self.inner.eat_keyword("OUTER");
            self.inner.expect_keyword("JOIN")?;
            Some(JoinKind::Full)
        } else if self.inner.eat_keyword("SEMI") {
            self.inner.expect_keyword("JOIN")?;
            Some(JoinKind::Semi)
        } else if self.inner.eat_keyword("ANTI") {
            self.inner.expect_keyword("JOIN")?;
            Some(JoinKind::Anti)
        } else if self.inner.eat_keyword("CROSS") {
            self.inner.expect_keyword("JOIN")?;
            None
        } else {
            return Ok(None);
        };

        let table = self.parse_table_ref()?;
        let on = if kind.is_some() {
            self.inner.expect_keyword("ON")?;
            Some(self.expr(false)?)
        } else {
            None
        };
        Ok(Some(SqlJoinClause { kind, table, on }))
    }
}

/// A bare integer in `ORDER BY` or `GROUP BY` names the select item at that
/// 1-based position: `ORDER BY` sorts by its output column, `GROUP BY` groups
/// by its expression (which must not be an aggregate). Anything else is
/// unchanged.
fn resolve_position(
    expr: Expr,
    select: &[SqlSelectItem],
    clause: &str,
    group: bool,
) -> SaciResult<Expr> {
    let Expr::Literal(ScalarValue::Int64(k)) = expr else {
        return Ok(expr);
    };
    let count = select.len();
    let position = usize::try_from(k)
        .ok()
        .filter(|p| (1..=count).contains(p))
        .ok_or_else(|| {
            SaciError::configuration(format!(
                "{clause} position {k} is not in the select list (1 to {count})"
            ))
        })?;
    match &select[position - 1] {
        SqlSelectItem::Expr { expr, alias } if !select[..position].iter().any(is_wildcard) => {
            if !group {
                Ok(Expr::Column(
                    alias.clone().unwrap_or_else(|| expr.default_alias()),
                ))
            } else if expr.contains_aggregate() {
                Err(SaciError::configuration(format!(
                    "GROUP BY position {k} is an aggregate"
                )))
            } else {
                Ok(expr.clone())
            }
        }
        _ => Err(SaciError::configuration(format!(
            "{clause} position {k} counts columns hidden by '*'; name the column instead"
        ))),
    }
}

fn is_wildcard(item: &SqlSelectItem) -> bool {
    matches!(item, SqlSelectItem::Wildcard { .. })
}

fn is_clause_keyword(s: &str) -> bool {
    matches!(
        s.to_ascii_uppercase().as_str(),
        "FROM"
            | "WHERE"
            | "GROUP"
            | "HAVING"
            | "ORDER"
            | "LIMIT"
            | "OFFSET"
            | "JOIN"
            | "INNER"
            | "LEFT"
            | "RIGHT"
            | "FULL"
            | "CROSS"
            | "SEMI"
            | "ANTI"
            | "ON"
            | "AND"
            | "OR"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Float64Type, Int64Type};
    use arrow_array::{Float64Array, Int64Array, StringArray};
    use arrow_schema::DataType;

    fn orders_batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("order_id", DataType::Int64, false),
            Field::new("customer_id", DataType::Int64, false),
            Field::new("region", DataType::Utf8, false),
            Field::new("amount", DataType::Float64, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![101, 102, 103, 104, 105])),
                Arc::new(Int64Array::from(vec![1, 2, 1, 3, 2])),
                Arc::new(StringArray::from(vec!["us", "eu", "us", "apac", "eu"])),
                Arc::new(Float64Array::from(vec![50.0, 80.0, 120.0, 25.0, 40.0])),
            ],
        )
        .unwrap()
    }

    fn customers_batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("tier", DataType::Utf8, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["gold", "silver"])),
            ],
        )
        .unwrap()
    }

    #[test]
    fn test_sql_filter_group_having_order_limit() {
        let orders = orders_batch();
        let mut ds = Dataset::new();
        ds.register_schema("orders", orders.schema()).unwrap();
        ds.set_batch_named("orders", orders).unwrap();

        let sql = SqlSystem::parse(
            "summary",
            "SELECT region, SUM(amount) AS total, COUNT(*) AS n \
             FROM orders \
             WHERE amount >= 30.0 \
             GROUP BY region \
             HAVING SUM(amount) > 100.0 \
             ORDER BY total DESC \
             LIMIT 1",
        )
        .unwrap();

        sql.run_sync(&mut ds).unwrap().unwrap();
        let out = ds.batch_named("summary").unwrap();
        assert_eq!(out.num_rows(), 1);
        assert_eq!(out.column(0).as_string::<i32>().value(0), "us");
        assert!((out.column(1).as_primitive::<Float64Type>().value(0) - 170.0).abs() < 1e-9);
        assert_eq!(out.column(2).as_primitive::<Int64Type>().value(0), 2);
    }

    #[test]
    fn test_sql_join_and_computed_projection() {
        let orders = orders_batch();
        let customers = customers_batch();

        let mut ds = Dataset::new();
        ds.register_schema("orders", orders.schema()).unwrap();
        ds.register_schema("customers", customers.schema()).unwrap();
        ds.set_batch_named("orders", orders).unwrap();
        ds.set_batch_named("customers", customers).unwrap();

        let sql = SqlSystem::parse(
            "enriched",
            "SELECT o.order_id, c.tier, o.amount * 2 AS doubled \
             FROM orders o \
             JOIN customers c ON o.customer_id = c.id \
             WHERE c.tier = 'gold' \
             ORDER BY o.order_id ASC",
        )
        .unwrap();

        sql.run_sync(&mut ds).unwrap().unwrap();
        let out = ds.batch_named("enriched").unwrap();
        assert_eq!(out.num_rows(), 2);
        assert_eq!(
            out.column(0).as_primitive::<Int64Type>().values(),
            &[101, 103]
        );
        assert_eq!(out.column(1).as_string::<i32>().value(0), "gold");
        assert_eq!(
            out.column(2).as_primitive::<Float64Type>().values(),
            &[100.0, 240.0]
        );
    }

    #[test]
    fn sql_rich_aggregate_expressions_in_select_and_having() {
        let orders = orders_batch();
        let mut ds = Dataset::new();
        ds.register_schema("orders", orders.schema()).unwrap();
        ds.set_batch_named("orders", orders).unwrap();

        let sql = SqlSystem::parse(
            "rich",
            "SELECT region, \
                    COALESCE(SUM(amount), 0.0) AS total, \
                    CASE WHEN COUNT(*) > 1 THEN 'multi' ELSE 'single' END AS kind, \
                    CAST(SUM(amount) AS BIGINT) AS total_int, \
                    -SUM(amount) AS neg_sum \
             FROM orders \
             GROUP BY region \
             HAVING SUM(amount) BETWEEN 100.0 AND 200.0 \
             ORDER BY total DESC",
        )
        .unwrap();

        sql.run_sync(&mut ds).unwrap().unwrap();
        let out = ds.batch_named("rich").unwrap();
        assert_eq!(out.num_rows(), 2);
        assert_eq!(out.column(0).as_string::<i32>().value(0), "us");
        assert!((out.column(1).as_primitive::<Float64Type>().value(0) - 170.0).abs() < 1e-9);
        assert_eq!(out.column(2).as_string::<i32>().value(0), "multi");
        assert_eq!(out.column(3).as_primitive::<Int64Type>().value(0), 170);
        assert!((out.column(4).as_primitive::<Float64Type>().value(0) + 170.0).abs() < 1e-9);
    }

    #[test]
    fn sql_global_aggregate_on_empty_and_filtered_out_batch() {
        let orders = orders_batch();
        let mut ds = Dataset::new();
        ds.register_schema("orders", orders.schema()).unwrap();
        ds.set_batch_named("orders", orders).unwrap();

        let sql = SqlSystem::parse(
            "empty_agg",
            "SELECT COUNT(*) AS cnt, SUM(amount) AS total FROM orders WHERE amount > 999999",
        )
        .unwrap();
        sql.run_sync(&mut ds).unwrap().unwrap();
        let out = ds.batch_named("empty_agg").unwrap();
        assert_eq!(out.num_rows(), 1);
        assert_eq!(out.column(0).as_primitive::<Int64Type>().value(0), 0);
        assert!(out.column(1).is_null(0));

        // Also when input batch itself is 0 rows:
        ds.set_batch_named("orders", RecordBatch::new_empty(orders_batch().schema()))
            .unwrap();
        sql.run_sync(&mut ds).unwrap().unwrap();
        let out_empty = ds.batch_named("empty_agg").unwrap();
        assert_eq!(out_empty.num_rows(), 1);
        assert_eq!(out_empty.column(0).as_primitive::<Int64Type>().value(0), 0);
        assert!(out_empty.column(1).is_null(0));
    }

    #[test]
    fn sql_three_way_join_and_cross_type_join_keys() {
        let o_schema = Arc::new(Schema::new(vec![
            Field::new("oid", DataType::Int64, false),
            Field::new("cid", DataType::Int32, false),
            Field::new("region", DataType::Utf8, false),
        ]));
        let orders = RecordBatch::try_new(
            o_schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
                Arc::new(arrow_array::Int32Array::from(vec![10, 20])) as ArrayRef,
                Arc::new(StringArray::from(vec!["us", "xx"])) as ArrayRef,
            ],
        )
        .unwrap();
        let customers = customers_batch(); // id: Int64 ([1, 2])
        let c2_schema = customers.schema();
        let cust2 = RecordBatch::try_new(
            c2_schema,
            vec![
                Arc::new(Int64Array::from(vec![10, 20])) as ArrayRef,
                Arc::new(StringArray::from(vec!["gold", "silver"])) as ArrayRef,
            ],
        )
        .unwrap();
        let r_schema = Arc::new(Schema::new(vec![
            Field::new("code", DataType::Utf8, false),
            Field::new("country", DataType::Utf8, false),
        ]));
        let regions = RecordBatch::try_new(
            r_schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["us"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["United States"])) as ArrayRef,
            ],
        )
        .unwrap();

        let mut ds = Dataset::new();
        ds.register_schema("orders", o_schema).unwrap();
        ds.register_schema("customers", cust2.schema()).unwrap();
        ds.register_schema("regions", r_schema).unwrap();
        ds.set_batch_named("orders", orders).unwrap();
        ds.set_batch_named("customers", cust2).unwrap();
        ds.set_batch_named("regions", regions).unwrap();

        let sql = SqlSystem::parse(
            "out",
            "SELECT o.oid, c.tier, r.country \
             FROM orders o \
             JOIN customers c ON o.cid = c.id \
             LEFT JOIN regions r ON o.region = r.code \
             ORDER BY o.oid ASC",
        )
        .unwrap();
        sql.run_sync(&mut ds).unwrap().unwrap();

        let out = ds.batch_named("out").unwrap();
        assert_eq!(out.num_rows(), 2);
        assert_eq!(out.column(0).as_primitive::<Int64Type>().values(), &[1, 2]);
        assert_eq!(out.column(2).as_string::<i32>().value(0), "United States");
        assert!(out.column(2).is_null(1));
    }
}

#[cfg(test)]
mod semantics_tests {
    use super::*;
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Float64Type, Int64Type};
    use arrow_array::{Float64Array, Int64Array, StringArray};

    fn table(cols: Vec<(&str, ArrayRef)>) -> RecordBatch {
        let fields: Vec<Field> = cols
            .iter()
            .map(|(name, arr)| Field::new(*name, arr.data_type().clone(), true))
            .collect();
        RecordBatch::try_new(
            Arc::new(Schema::new(fields)),
            cols.into_iter().map(|(_, arr)| arr).collect(),
        )
        .unwrap()
    }

    fn ints(v: Vec<Option<i64>>) -> ArrayRef {
        Arc::new(Int64Array::from(v))
    }

    fn strs(v: Vec<Option<&str>>) -> ArrayRef {
        Arc::new(StringArray::from(v))
    }

    fn run(sql: &str, inputs: &[(&str, &RecordBatch)]) -> SaciResult<RecordBatch> {
        let map: HashMap<&str, RecordBatch> =
            inputs.iter().map(|(k, b)| (*k, (*b).clone())).collect();
        SqlSystem::parse("out", sql)?.execute_batches(&map)
    }

    fn column_i64(b: &RecordBatch, idx: usize) -> Vec<Option<i64>> {
        b.column(idx).as_primitive::<Int64Type>().iter().collect()
    }

    fn orders() -> RecordBatch {
        table(vec![
            ("id", ints(vec![Some(1), Some(2), Some(3)])),
            ("total", ints(vec![Some(100), Some(50), Some(70)])),
        ])
    }

    fn refunds() -> RecordBatch {
        table(vec![
            ("order_id", ints(vec![Some(1), Some(2)])),
            ("status", strs(vec![Some("approved"), Some("pending")])),
        ])
    }

    #[test]
    fn left_join_null_extends_when_residual_fails() {
        let out = run(
            "SELECT o.id, r.status FROM orders o \
             LEFT JOIN refunds r ON o.id = r.order_id AND r.status = 'approved' \
             ORDER BY o.id",
            &[("orders", &orders()), ("refunds", &refunds())],
        )
        .unwrap();
        assert_eq!(column_i64(&out, 0), [Some(1), Some(2), Some(3)]);
        assert_eq!(
            out.column(1).as_string::<i32>().iter().collect::<Vec<_>>(),
            [Some("approved"), None, None]
        );
    }

    #[test]
    fn right_and_full_join_residual_null_extend_each_side() {
        let sorted = |b: &RecordBatch| {
            let mut rows: Vec<(Option<i64>, Option<i64>)> =
                column_i64(b, 0).into_iter().zip(column_i64(b, 1)).collect();
            rows.sort();
            rows
        };
        let inputs = [("orders", &orders()), ("refunds", &refunds())];
        let right = run(
            "SELECT o.id, r.order_id FROM orders o \
             RIGHT JOIN refunds r ON o.id = r.order_id AND r.status = 'approved'",
            &inputs,
        )
        .unwrap();
        assert_eq!(
            sorted(&right),
            [(None, Some(2)), (Some(1), Some(1))],
            "every right row survives; the pending one is null-extended"
        );
        let full = run(
            "SELECT o.id, r.order_id FROM orders o \
             FULL JOIN refunds r ON o.id = r.order_id AND r.status = 'approved'",
            &inputs,
        )
        .unwrap();
        assert_eq!(
            sorted(&full),
            [
                (None, Some(2)),
                (Some(1), Some(1)),
                (Some(2), None),
                (Some(3), None)
            ]
        );
    }

    #[test]
    fn semi_and_anti_join_honour_residual() {
        let payments = table(vec![
            ("order_id", ints(vec![Some(1), Some(2)])),
            ("amount", ints(vec![Some(40), Some(50)])),
        ]);
        let inputs = [("orders", &orders()), ("payments", &payments)];
        let semi = run(
            "SELECT o.id FROM orders o SEMI JOIN payments p \
             ON o.id = p.order_id AND p.amount >= o.total",
            &inputs,
        )
        .unwrap();
        assert_eq!(column_i64(&semi, 0), [Some(2)]);
        let anti = run(
            "SELECT o.id FROM orders o ANTI JOIN payments p \
             ON o.id = p.order_id AND p.amount >= o.total",
            &inputs,
        )
        .unwrap();
        assert_eq!(column_i64(&anti, 0), [Some(1), Some(3)]);
    }

    fn sales() -> RecordBatch {
        table(vec![
            ("order_id", ints(vec![Some(1), Some(2), Some(3), Some(4)])),
            (
                "region",
                strs(vec![Some("us"), Some("eu"), Some("us"), Some("apac")]),
            ),
            (
                "amount",
                Arc::new(Float64Array::from(vec![50.0, 80.0, 120.0, 25.0])) as ArrayRef,
            ),
        ])
    }

    #[test]
    fn positional_order_and_group_by() {
        let sales = sales();
        let ordered = run(
            "SELECT order_id, amount FROM sales ORDER BY 2 DESC LIMIT 2",
            &[("sales", &sales)],
        )
        .unwrap();
        assert_eq!(column_i64(&ordered, 0), [Some(3), Some(2)]);

        let grouped = run(
            "SELECT region, SUM(amount) AS s FROM sales GROUP BY 1 ORDER BY 2 DESC",
            &[("sales", &sales)],
        )
        .unwrap();
        assert_eq!(
            grouped
                .column(0)
                .as_string::<i32>()
                .iter()
                .collect::<Vec<_>>(),
            [Some("us"), Some("eu"), Some("apac")]
        );

        for bad in [
            "SELECT region FROM sales ORDER BY 0",
            "SELECT region FROM sales ORDER BY 9",
            "SELECT *, amount FROM sales ORDER BY 2",
            "SELECT region, SUM(amount) FROM sales GROUP BY 2",
        ] {
            assert!(SqlQuery::parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn invalid_order_by_fails_schema_inference() {
        let sales = sales();
        let schema = sales.schema();
        for bad in [
            "SELECT region FROM sales ORDER BY amout",
            "SELECT DISTINCT region FROM sales ORDER BY amount",
            "SELECT region FROM sales ORDER BY SUM(amount)",
        ] {
            let system = SqlSystem::parse("o", bad).unwrap();
            assert!(
                system.infer_output_schema(&[("sales", &schema)]).is_err(),
                "{bad}"
            );
        }
        SqlSystem::parse("o", "SELECT region FROM sales ORDER BY amount")
            .unwrap()
            .infer_output_schema(&[("sales", &schema)])
            .unwrap();
    }

    #[test]
    fn regex_operators_work_in_select_and_having() {
        let codes = table(vec![(
            "code",
            strs(vec![Some("ORD-1"), Some("ord-2"), Some("misc")]),
        )]);
        let flagged = run(
            "SELECT code ~ '^ORD' AS is_order FROM codes",
            &[("codes", &codes)],
        )
        .unwrap();
        assert_eq!(
            flagged.column(0).as_boolean().iter().collect::<Vec<_>>(),
            [Some(true), Some(false), Some(false)]
        );
        let having = run(
            "SELECT code FROM codes GROUP BY code HAVING code ~* '^ord' ORDER BY code",
            &[("codes", &codes)],
        )
        .unwrap();
        assert_eq!(
            having
                .column(0)
                .as_string::<i32>()
                .iter()
                .collect::<Vec<_>>(),
            [Some("ORD-1"), Some("ord-2")]
        );
    }

    #[test]
    fn duplicate_table_alias_is_rejected() {
        assert!(SqlQuery::parse("SELECT * FROM a x JOIN b x ON x.id = x.id").is_err());
        assert!(SqlQuery::parse("SELECT * FROM a JOIN a ON a.id = a.id").is_err());
        SqlQuery::parse("SELECT * FROM a x JOIN a y ON x.id = y.id").unwrap();
    }

    #[test]
    fn order_by_qualified_column_sorts_by_that_table() {
        let o = table(vec![
            ("id", ints(vec![Some(1), Some(2), Some(3)])),
            ("cid", ints(vec![Some(3), Some(2), Some(1)])),
        ]);
        let c = table(vec![("id", ints(vec![Some(1), Some(2), Some(3)]))]);
        let out = run(
            "SELECT c.id AS cid, o.id FROM o JOIN c ON o.cid = c.id ORDER BY c.id",
            &[("o", &o), ("c", &c)],
        )
        .unwrap();
        assert_eq!(column_i64(&out, 0), [Some(1), Some(2), Some(3)]);
        assert_eq!(column_i64(&out, 1), [Some(3), Some(2), Some(1)]);
    }

    #[test]
    fn plan_is_cached_per_schema() {
        let system = SqlSystem::parse("out", "SELECT id FROM t").unwrap();
        let inputs =
            |b: &RecordBatch| -> HashMap<&str, RecordBatch> { HashMap::from([("t", b.clone())]) };
        let first_input = table(vec![("id", ints(vec![Some(1)]))]);
        system.execute_batches(&inputs(&first_input)).unwrap();
        let first = system.cached_plan().unwrap();

        // Same schema, new batch (and a new schema `Arc`): the plan is reused.
        let same_schema = table(vec![("id", ints(vec![Some(7), Some(8)]))]);
        let out = system.execute_batches(&inputs(&same_schema)).unwrap();
        assert_eq!(column_i64(&out, 0), [Some(7), Some(8)]);
        assert!(Arc::ptr_eq(&first, &system.cached_plan().unwrap()));

        // A different schema re-plans, and the output follows the new types.
        let other_schema = table(vec![("id", strs(vec![Some("x")]))]);
        let out = system.execute_batches(&inputs(&other_schema)).unwrap();
        assert_eq!(out.column(0).as_string::<i32>().value(0), "x");
        let replanned = system.cached_plan().unwrap();
        assert!(!Arc::ptr_eq(&first, &replanned));

        // Clones share the plan cache.
        assert!(Arc::ptr_eq(
            &replanned,
            &system.clone().cached_plan().unwrap()
        ));
    }

    #[test]
    fn order_by_alias_expression_unprojected_column_and_distinct_output() {
        let sales = sales();
        let inputs = [("sales", &sales)];
        let by_alias = run(
            "SELECT order_id, amount AS a FROM sales ORDER BY a * -1 LIMIT 2",
            &inputs,
        )
        .unwrap();
        assert_eq!(column_i64(&by_alias, 0), [Some(3), Some(2)]);
        let unprojected = run(
            "SELECT order_id FROM sales ORDER BY amount DESC LIMIT 2",
            &inputs,
        )
        .unwrap();
        assert_eq!(column_i64(&unprojected, 0), [Some(3), Some(2)]);
        let distinct = run(
            "SELECT DISTINCT region FROM sales ORDER BY region DESC",
            &inputs,
        )
        .unwrap();
        assert_eq!(
            distinct
                .column(0)
                .as_string::<i32>()
                .iter()
                .collect::<Vec<_>>(),
            [Some("us"), Some("eu"), Some("apac")]
        );
    }

    #[test]
    fn cross_join_pairs_every_row_and_aggregates_are_refused_outside_select() {
        let a = table(vec![("id", ints(vec![Some(1), Some(2)]))]);
        let b = table(vec![("id", ints(vec![Some(10), Some(20), Some(30)]))]);
        let out = run(
            "SELECT x.id AS xi, y.id AS yi FROM a x CROSS JOIN b y ORDER BY xi DESC, yi",
            &[("a", &a), ("b", &b)],
        )
        .unwrap();
        assert_eq!(
            column_i64(&out, 0),
            [Some(2), Some(2), Some(2), Some(1), Some(1), Some(1)]
        );
        assert_eq!(
            column_i64(&out, 1),
            [Some(10), Some(20), Some(30), Some(10), Some(20), Some(30)]
        );

        for bad in [
            "SELECT id FROM a WHERE SUM(id) > 1",
            "SELECT id FROM a GROUP BY SUM(id)",
            "SELECT x.id FROM a x JOIN b y ON x.id = y.id AND COUNT(*) > 1",
        ] {
            let err = SqlQuery::parse(bad).unwrap_err();
            assert!(
                err.to_string().contains("aggregate function"),
                "{bad}: {err}"
            );
        }
    }

    #[test]
    fn sum_over_a_decimal_column() {
        let amount: ArrayRef = Arc::new(
            arrow_array::Decimal128Array::from(vec![1050_i128, 225])
                .with_precision_and_scale(12, 2)
                .unwrap(),
        );
        let t = table(vec![("amount", amount)]);
        let out = run("SELECT SUM(amount) AS s FROM t", &[("t", &t)]).unwrap();
        let v = out.column(0).as_primitive::<Float64Type>().value(0);
        assert!((v - 12.75).abs() < 1e-9, "{v}");
    }

    #[test]
    fn having_is_type_checked_at_build() {
        let schema = sales().schema();
        let system = SqlSystem::parse(
            "o",
            "SELECT region, SUM(amount) FROM sales GROUP BY region HAVING SUM(amount) > 'abc'",
        )
        .unwrap();
        assert!(system.infer_output_schema(&[("sales", &schema)]).is_err());
    }

    #[test]
    fn grouped_distinct_refuses_order_by_outside_the_select_list() {
        let err = run(
            "SELECT DISTINCT region FROM sales GROUP BY region, order_id ORDER BY order_id",
            &[("sales", &sales())],
        )
        .unwrap_err();
        assert!(
            err.to_string()
                .contains("ORDER BY expression must appear in the select list with DISTINCT"),
            "{err}"
        );
        run(
            "SELECT DISTINCT region FROM sales GROUP BY region ORDER BY region",
            &[("sales", &sales())],
        )
        .unwrap();
    }

    #[test]
    fn count_distinct_treats_negative_zero_as_zero() {
        let x: ArrayRef = Arc::new(Float64Array::from(vec![0.0, -0.0]));
        let t = table(vec![("x", x)]);
        let out = run("SELECT COUNT(DISTINCT x) AS n FROM t", &[("t", &t)]).unwrap();
        assert_eq!(column_i64(&out, 0), [Some(1)]);
    }

    #[test]
    fn order_by_places_nulls_last_by_default_and_first_on_request() {
        let t = table(vec![("v", ints(vec![Some(1), None, Some(2)]))]);
        let out = run("SELECT v FROM t ORDER BY v DESC", &[("t", &t)]).unwrap();
        assert_eq!(column_i64(&out, 0), [Some(2), Some(1), None]);
        let out = run("SELECT v FROM t ORDER BY v NULLS FIRST", &[("t", &t)]).unwrap();
        assert_eq!(column_i64(&out, 0), [None, Some(1), Some(2)]);
    }

    #[test]
    fn a_doubled_quote_escapes_inside_a_quoted_identifier() {
        let t = table(vec![("a\"b", ints(vec![Some(7)]))]);
        let out = run("SELECT \"a\"\"b\" FROM t", &[("t", &t)]).unwrap();
        assert_eq!(column_i64(&out, 0), [Some(7)]);
    }
}
