//! Vectorized expression AST, SQL-style expression parser, [`FilterSystem`], and [`ProjectSystem`].
//!
//! # Evaluation model
//!
//! [`Expr::evaluate`] returns one value per input row. Internally a constant
//! (a literal, or an expression over literals only) stays a one-row
//! scalar and meets arrays through Arrow's `Datum` kernels, so
//! `price > 100` never builds a column of `100`s. [`Expr::data_type`] runs the
//! same evaluator over a zero-row batch, so a planned schema cannot disagree
//! with the evaluated one.
//!
//! # Typing rules
//!
//! * A literal adapts to the other operand: `x_i32 + 5` is `Int32`, and
//!   `price > 100` against a decimal column compares exactly.
//! * A text literal compared with a number, boolean, date, timestamp or
//!   decimal is parsed as that type (`amount > '100'`). A text literal that does
//!   not parse, or that would lose digits (a time part on a date, more
//!   fractional-second digits than the unit holds), is a configuration error
//!   that names the literal. The decision depends on the literal and the other
//!   operand's type only, so it holds for zero-row batches too.
//! * Two columns of different types meet at one common type (integers widen,
//!   decimals take the wider scale, timestamps the finer unit); text against a
//!   decimal needs an explicit `CAST`.
//! * Integer arithmetic is checked: overflow and division by zero are errors.
//! * `CONCAT(...)` skips `NULL` arguments; `a || b` is `NULL` when either side
//!   is.
//! * An expression is at most [`MAX_EXPR_DEPTH`] levels tall and nests
//!   parentheses, calls and `CASE` at most 64 levels deep, so a hostile
//!   expression cannot exhaust the stack in the parser, `Clone`, `Drop` or the
//!   evaluator.

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::Arc;

use arrow_arith::boolean::{and_kleene, is_not_null, is_null, not, or_kleene};
use arrow_arith::numeric::{add, div, mul, neg, rem, sub};
use arrow_array::builder::StringBuilder;
use arrow_array::cast::AsArray;
use arrow_array::temporal_conversions::as_datetime_with_timezone;
use arrow_array::timezone::Tz;
use arrow_array::types::{
    Decimal128Type, Float32Type, Float64Type, Int64Type, TimestampMillisecondType, UInt32Type,
};
use arrow_array::{
    Array, ArrayRef, ArrowNativeTypeOp, ArrowPrimitiveType, BooleanArray, Datum, Decimal128Array,
    Float32Array, Float64Array, Int64Array, PrimitiveArray, RecordBatch, RecordBatchOptions,
    Scalar, StringArray, TimestampMillisecondArray, UInt32Array, new_null_array,
};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_cast::{CastOptions, cast_with_options};
use arrow_ord::cmp::{distinct, eq, gt, gt_eq, lt, lt_eq, neq, not_distinct};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use arrow_select::concat::concat;
use arrow_select::filter::{filter, filter_record_batch, prep_null_mask_filter};
use arrow_select::take::take;
use arrow_select::zip::zip;
use async_trait::async_trait;
use fnv::FnvHashSet;

use crate::dataset::{Dataset, intern_component_name};
use crate::error::{SaciError, SaciResult};
use crate::system::{System, SystemMeta};

use super::aggregate::{AggregateOp, AggregateSpec};

/// The tallest an expression may be: the longest path from its root to a
/// leaf, counting operators, parentheses, function calls, `CASE`/`CAST` and
/// aggregate arguments. A left-associative chain `a + b + c ...` is as tall as
/// it has operands.
///
/// Parsing fails past this height, so an expression held by the engine is
/// always safe to evaluate, clone and drop recursively.
pub const MAX_EXPR_DEPTH: usize = 256;

/// The deepest the parser itself recurses: parentheses, call arguments, `IN`
/// items, `CASE` parts, `CAST` and aggregate arguments inside one another.
/// Each level costs the parser a dozen frames, about 12 KiB of stack in an
/// unoptimized build, so this stays well inside a 1 MiB stack. Operator
/// chains are parsed by loops and are bounded by [`MAX_EXPR_DEPTH`] alone.
const MAX_PARSE_NESTING: usize = 64;

fn nested_too_deep() -> SaciError {
    SaciError::configuration(format!(
        "expression is nested deeper than {MAX_EXPR_DEPTH} levels"
    ))
}

/// A typed literal scalar value inside an [`Expr`].
#[derive(Debug, Clone, PartialEq)]
pub enum ScalarValue {
    /// SQL `NULL` literal.
    Null,
    /// Boolean literal (`TRUE` / `FALSE`).
    Bool(bool),
    /// 64-bit signed integer literal.
    Int64(i64),
    /// 64-bit IEEE-754 floating-point literal.
    Float64(f64),
    /// UTF-8 string literal.
    Utf8(String),
}

impl ScalarValue {
    /// Returns the Arrow [`DataType`] associated with this literal.
    #[must_use]
    pub fn data_type(&self) -> DataType {
        match self {
            Self::Null => DataType::Null,
            Self::Bool(_) => DataType::Boolean,
            Self::Int64(_) => DataType::Int64,
            Self::Float64(_) => DataType::Float64,
            Self::Utf8(_) => DataType::Utf8,
        }
    }

    /// Materializes this scalar as a length-`len` Arrow array.
    #[must_use]
    pub fn to_array(&self, len: usize) -> ArrayRef {
        match self {
            Self::Null => new_null_array(&DataType::Null, len),
            Self::Bool(v) => Arc::new(BooleanArray::from(vec![Some(*v); len])),
            Self::Int64(v) => Arc::new(Int64Array::from(vec![*v; len])),
            Self::Float64(v) => Arc::new(Float64Array::from(vec![*v; len])),
            Self::Utf8(s) => Arc::new(StringArray::from(vec![Some(s.as_str()); len])),
        }
    }
}

impl fmt::Display for ScalarValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => f.write_str("NULL"),
            Self::Bool(v) => write!(f, "{v}"),
            Self::Int64(v) => write!(f, "{v}"),
            Self::Float64(v) => write!(f, "{v}"),
            Self::Utf8(s) => write!(f, "'{}'", s.replace('\'', "''")),
        }
    }
}

/// Binary operators supported by [`Expr`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinaryOp {
    /// `+`
    Add,
    /// `-`
    Sub,
    /// `*`
    Mul,
    /// `/`
    Div,
    /// `%`
    Mod,
    /// `=`
    Eq,
    /// `!=` / `<>`
    Ne,
    /// `<`
    Lt,
    /// `<=`
    Le,
    /// `>`
    Gt,
    /// `>=`
    Ge,
    /// `IS DISTINCT FROM`
    IsDistinctFrom,
    /// `IS NOT DISTINCT FROM`
    IsNotDistinctFrom,
    /// `AND`
    And,
    /// `OR`
    Or,
    /// `||` string concatenation (`NULL` when either side is `NULL`)
    Concat,
    /// `LIKE` (case-sensitive SQL pattern match)
    Like,
    /// `ILIKE` (case-insensitive SQL pattern match)
    ILike,
    /// `NOT LIKE`
    NotLike,
    /// `NOT ILIKE`
    NotILike,
    /// `~` (case-sensitive POSIX/Rust regex match)
    RegexMatch,
    /// `~*` (case-insensitive POSIX/Rust regex match)
    RegexIMatch,
    /// `!~` (negated case-sensitive regex match)
    NotRegexMatch,
    /// `!~*` (negated case-insensitive regex match)
    NotRegexIMatch,
}

/// Unary operators supported by [`Expr`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnaryOp {
    /// Logical negation (`NOT`).
    Not,
    /// Arithmetic negation (`-x`).
    Neg,
    /// `IS NULL`.
    IsNull,
    /// `IS NOT NULL`.
    IsNotNull,
}

/// Built-in scalar functions supported by [`Expr`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScalarFunc {
    /// `LOWER(s)`
    Lower,
    /// `UPPER(s)`
    Upper,
    /// `TRIM(s)`
    Trim,
    /// `LENGTH(s)` / `CHAR_LENGTH(s)`
    Length,
    /// `SUBSTRING(s, start[, len])`: the characters at 1-based positions
    /// `[start, start + len)`; positions before 1 are dropped, so
    /// `SUBSTRING('abcdef', 0, 3)` is `'ab'`.
    Substring,
    /// `CONCAT(a, b, ...)`: joins its arguments and skips `NULL` ones (unlike
    /// `||`, which is `NULL` when either side is).
    Concat,
    /// `REPLACE(s, from, to)`: an empty `from` leaves `s` unchanged.
    Replace,
    /// `CONTAINS(s, needle)`
    Contains,
    /// `STARTS_WITH(s, prefix)`
    StartsWith,
    /// `ENDS_WITH(s, suffix)`
    EndsWith,
    /// `ABS(x)`: exact for integers and decimals; `ABS` of the minimum signed
    /// integer is an error.
    Abs,
    /// `CEIL(x)` / `CEILING(x)`: returns `Float64`.
    Ceil,
    /// `FLOOR(x)`: returns `Float64`.
    Floor,
    /// `ROUND(x[, decimals])`: returns `Float64`.
    Round,
    /// `SQRT(x)`
    Sqrt,
    /// `POWER(x, y)` / `POW(x, y)`
    Power,
    /// `COALESCE(a, b, ...)`
    Coalesce,
    /// `IFNULL(a, b)` / `NVL(a, b)`
    IfNull,
    /// `NULLIF(a, b)`
    NullIf,
    /// `EPOCH_MS(ts)` — extracts integer milliseconds since Unix epoch.
    EpochMs,
    /// `DATE_TRUNC(unit, ts)`: truncates a timestamp or epoch-ms value to a
    /// `'millisecond'`, `'second'`, `'minute'`, `'hour'` or `'day'` boundary.
    /// A zoned timestamp truncates in the wall time of its zone and keeps the
    /// zone; one whose truncated wall time does not exist (a DST gap)
    /// truncates in UTC.
    DateTrunc,
    /// `REGEXP_LIKE(s, pattern[, flags])` / `REGEXP_MATCH(s, pattern[, flags])`;
    /// `flags` is any of `i` (ignore case), `c` (case-sensitive), `m`
    /// (multi-line), `s` (dot matches newline).
    RegexpLike,
}

impl ScalarFunc {
    /// Parses a case-insensitive function name.
    pub(crate) fn from_name(name: &str) -> SaciResult<Self> {
        match name.to_ascii_uppercase().as_str() {
            "LOWER" => Ok(Self::Lower),
            "UPPER" => Ok(Self::Upper),
            "TRIM" => Ok(Self::Trim),
            "LENGTH" | "CHAR_LENGTH" => Ok(Self::Length),
            "SUBSTRING" | "SUBSTR" => Ok(Self::Substring),
            "CONCAT" => Ok(Self::Concat),
            "REPLACE" => Ok(Self::Replace),
            "CONTAINS" => Ok(Self::Contains),
            "STARTS_WITH" => Ok(Self::StartsWith),
            "ENDS_WITH" => Ok(Self::EndsWith),
            "REGEXP_LIKE" | "REGEXP_MATCH" => Ok(Self::RegexpLike),
            "ABS" => Ok(Self::Abs),
            "CEIL" | "CEILING" => Ok(Self::Ceil),
            "FLOOR" => Ok(Self::Floor),
            "ROUND" => Ok(Self::Round),
            "SQRT" => Ok(Self::Sqrt),
            "POWER" | "POW" => Ok(Self::Power),
            "COALESCE" => Ok(Self::Coalesce),
            "IFNULL" | "NVL" => Ok(Self::IfNull),
            "NULLIF" => Ok(Self::NullIf),
            "EPOCH_MS" => Ok(Self::EpochMs),
            "DATE_TRUNC" => Ok(Self::DateTrunc),
            _ => Err(SaciError::configuration(format!(
                "unknown scalar function '{name}'"
            ))),
        }
    }

    /// The SQL name used in error messages.
    fn sql_name(self) -> &'static str {
        match self {
            Self::Lower => "LOWER",
            Self::Upper => "UPPER",
            Self::Trim => "TRIM",
            Self::Length => "LENGTH",
            Self::Substring => "SUBSTRING",
            Self::Concat => "CONCAT",
            Self::Replace => "REPLACE",
            Self::Contains => "CONTAINS",
            Self::StartsWith => "STARTS_WITH",
            Self::EndsWith => "ENDS_WITH",
            Self::Abs => "ABS",
            Self::Ceil => "CEIL",
            Self::Floor => "FLOOR",
            Self::Round => "ROUND",
            Self::Sqrt => "SQRT",
            Self::Power => "POWER",
            Self::Coalesce => "COALESCE",
            Self::IfNull => "IFNULL",
            Self::NullIf => "NULLIF",
            Self::EpochMs => "EPOCH_MS",
            Self::DateTrunc => "DATE_TRUNC",
            Self::RegexpLike => "REGEXP_LIKE",
        }
    }

    /// Accepted argument counts: `(minimum, maximum)`, `None` for no maximum.
    pub(crate) fn arity(self) -> (usize, Option<usize>) {
        match self {
            Self::Lower
            | Self::Upper
            | Self::Trim
            | Self::Length
            | Self::Abs
            | Self::Ceil
            | Self::Floor
            | Self::Sqrt
            | Self::EpochMs => (1, Some(1)),
            Self::Contains
            | Self::StartsWith
            | Self::EndsWith
            | Self::Power
            | Self::NullIf
            | Self::IfNull
            | Self::DateTrunc => (2, Some(2)),
            Self::Replace => (3, Some(3)),
            Self::Substring | Self::RegexpLike => (2, Some(3)),
            Self::Round => (1, Some(2)),
            Self::Coalesce => (1, None),
            Self::Concat => (0, None),
        }
    }

    /// Refuses a call with `got` arguments the function does not accept.
    pub(crate) fn check_arity(self, got: usize) -> SaciResult<()> {
        let (min, max) = self.arity();
        if got >= min && max.is_none_or(|m| got <= m) {
            return Ok(());
        }
        let expected = match max {
            Some(m) if m == min => format!("{min}"),
            Some(m) => format!("{min} to {m}"),
            None => format!("at least {min}"),
        };
        Err(SaciError::configuration(format!(
            "{} expects {expected} argument(s), got {got}",
            self.sql_name()
        )))
    }
}

/// Vectorized expression AST evaluated against an Apache Arrow [`RecordBatch`].
#[derive(Debug, Clone, PartialEq)]
pub enum Expr {
    /// Column reference (bare or `qualifier.column`).
    Column(String),
    /// Constant literal value.
    Literal(ScalarValue),
    /// Binary operation.
    Binary {
        /// Left operand.
        left: Box<Expr>,
        /// Binary operator.
        op: BinaryOp,
        /// Right operand.
        right: Box<Expr>,
    },
    /// Unary operation.
    Unary {
        /// Unary operator.
        op: UnaryOp,
        /// Inner expression.
        expr: Box<Expr>,
    },
    /// Explicit type cast (`CAST(expr AS type)` or `expr::type`).
    Cast {
        /// Inner expression.
        expr: Box<Expr>,
        /// Target Arrow [`DataType`].
        data_type: DataType,
    },
    /// SQL `CASE [operand] WHEN ... THEN ... [ELSE ...] END`.
    Case {
        /// Optional switch operand.
        operand: Option<Box<Expr>>,
        /// Ordered `(when, then)` branches.
        when_then: Vec<(Expr, Expr)>,
        /// Optional fallback expression.
        else_expr: Option<Box<Expr>>,
    },
    /// `expr [NOT] IN (list...)`.
    InList {
        /// Probe expression.
        expr: Box<Expr>,
        /// Candidate expressions.
        list: Vec<Expr>,
        /// True for `NOT IN`.
        negated: bool,
    },
    /// `expr [NOT] BETWEEN low AND high`.
    Between {
        /// Probe expression.
        expr: Box<Expr>,
        /// Lower bound (inclusive).
        low: Box<Expr>,
        /// Upper bound (inclusive).
        high: Box<Expr>,
        /// True for `NOT BETWEEN`.
        negated: bool,
    },
    /// Scalar function invocation.
    Call {
        /// Function kind.
        func: ScalarFunc,
        /// Positional arguments.
        args: Vec<Expr>,
    },
    /// Aggregate call such as `SUM(amount)` or `COUNT(*)`. Only
    /// [`SqlQuery`](super::SqlQuery) parses and plans these; every other
    /// parser refuses them, and evaluating one directly is an error.
    Aggregate {
        /// Aggregate operation.
        op: AggregateOp,
        /// Input expression (`None` only for `COUNT(*)`).
        arg: Option<Box<Expr>>,
    },
}

impl Expr {
    /// Column reference helper.
    #[must_use]
    pub fn col(name: impl Into<String>) -> Self {
        Self::Column(name.into())
    }

    /// Integer literal helper.
    #[must_use]
    pub fn lit_i64(v: i64) -> Self {
        Self::Literal(ScalarValue::Int64(v))
    }

    /// Float literal helper.
    #[must_use]
    pub fn lit_f64(v: f64) -> Self {
        Self::Literal(ScalarValue::Float64(v))
    }

    /// String literal helper.
    #[must_use]
    pub fn lit_str(v: impl Into<String>) -> Self {
        Self::Literal(ScalarValue::Utf8(v.into()))
    }

    /// Boolean literal helper.
    #[must_use]
    pub fn lit_bool(v: bool) -> Self {
        Self::Literal(ScalarValue::Bool(v))
    }

    /// Null literal helper.
    #[must_use]
    pub fn lit_null() -> Self {
        Self::Literal(ScalarValue::Null)
    }

    /// Binary operation builder.
    #[must_use]
    pub fn binary(left: Self, op: BinaryOp, right: Self) -> Self {
        Self::Binary {
            left: Box::new(left),
            op,
            right: Box::new(right),
        }
    }

    /// Parses a SQL-style scalar expression string into an [`Expr`].
    ///
    /// Aggregate functions are refused: they only make sense in a
    /// [`SqlQuery`](super::SqlQuery).
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] on syntax errors, a function called
    /// with the wrong number of arguments, an aggregate call, an expression
    /// nested deeper than [`MAX_EXPR_DEPTH`], or trailing tokens.
    pub fn parse(input: &str) -> SaciResult<Self> {
        let tokens = tokenize(input)?;
        if tokens.is_empty() {
            return Err(SaciError::configuration("empty expression"));
        }
        let mut parser = ExprParser::new(&tokens);
        let expr = parser.parse_expr()?;
        if !parser.is_eof() {
            return Err(SaciError::configuration(format!(
                "unexpected trailing token '{}' in expression '{input}'",
                parser.peek_display()
            )));
        }
        Ok(expr)
    }

    /// Returns a sensible default column alias when none is explicitly provided.
    #[must_use]
    pub fn default_alias(&self) -> String {
        match self {
            Self::Column(name) => name.rsplit('.').next().unwrap_or(name).to_string(),
            Self::Literal(v) => v.to_string(),
            Self::Cast { expr, .. } => expr.default_alias(),
            Self::Call { func, args } => {
                let fn_name = format!("{func:?}").to_ascii_lowercase();
                if let Some(first) = args.first() {
                    format!("{fn_name}_{}", first.default_alias())
                } else {
                    fn_name
                }
            }
            Self::Aggregate { op, arg } => {
                let col = arg
                    .as_ref()
                    .map_or_else(|| "all".to_string(), |e| e.default_alias());
                AggregateSpec::new(col, op.clone()).output_name()
            }
            _ => "expr".to_string(),
        }
    }

    /// Collects every referenced column name in traversal order (deduplicated).
    pub fn referenced_columns(&self) -> Vec<String> {
        let mut out = Vec::new();
        let mut seen = HashSet::new();
        self.collect_columns(&mut out, &mut seen);
        out
    }

    fn collect_columns(&self, out: &mut Vec<String>, seen: &mut HashSet<String>) {
        if let Self::Column(name) = self {
            if seen.insert(name.clone()) {
                out.push(name.clone());
            }
            return;
        }
        self.for_each_child(&mut |child| child.collect_columns(out, seen));
    }

    /// Calls `f` on every direct child expression, in evaluation order.
    pub(crate) fn for_each_child(&self, f: &mut dyn FnMut(&Expr)) {
        match self {
            Self::Column(_) | Self::Literal(_) => {}
            Self::Binary { left, right, .. } => {
                f(left);
                f(right);
            }
            Self::Unary { expr, .. } | Self::Cast { expr, .. } => f(expr),
            Self::Case {
                operand,
                when_then,
                else_expr,
            } => {
                if let Some(op) = operand {
                    f(op);
                }
                for (when, then) in when_then {
                    f(when);
                    f(then);
                }
                if let Some(el) = else_expr {
                    f(el);
                }
            }
            Self::InList { expr, list, .. } => {
                f(expr);
                for item in list {
                    f(item);
                }
            }
            Self::Between {
                expr, low, high, ..
            } => {
                f(expr);
                f(low);
                f(high);
            }
            Self::Call { args, .. } => {
                for a in args {
                    f(a);
                }
            }
            Self::Aggregate { arg, .. } => {
                if let Some(a) = arg {
                    f(a);
                }
            }
        }
    }

    /// Rebuilds this node with every direct child replaced by `f(child)`.
    pub(crate) fn try_map_children(
        &self,
        f: &mut dyn FnMut(&Expr) -> SaciResult<Expr>,
    ) -> SaciResult<Expr> {
        let mut boxed = |e: &Expr| -> SaciResult<Box<Expr>> { Ok(Box::new(f(e)?)) };
        Ok(match self {
            Self::Column(_) | Self::Literal(_) => self.clone(),
            Self::Binary { left, op, right } => Self::Binary {
                left: boxed(left)?,
                op: *op,
                right: boxed(right)?,
            },
            Self::Unary { op, expr } => Self::Unary {
                op: *op,
                expr: boxed(expr)?,
            },
            Self::Cast { expr, data_type } => Self::Cast {
                expr: boxed(expr)?,
                data_type: data_type.clone(),
            },
            Self::Case {
                operand,
                when_then,
                else_expr,
            } => Self::Case {
                operand: operand.as_deref().map(&mut boxed).transpose()?,
                when_then: when_then
                    .iter()
                    .map(|(w, t)| Ok((*boxed(w)?, *boxed(t)?)))
                    .collect::<SaciResult<_>>()?,
                else_expr: else_expr.as_deref().map(&mut boxed).transpose()?,
            },
            Self::InList {
                expr,
                list,
                negated,
            } => Self::InList {
                expr: boxed(expr)?,
                list: list
                    .iter()
                    .map(|e| Ok(*boxed(e)?))
                    .collect::<SaciResult<_>>()?,
                negated: *negated,
            },
            Self::Between {
                expr,
                low,
                high,
                negated,
            } => Self::Between {
                expr: boxed(expr)?,
                low: boxed(low)?,
                high: boxed(high)?,
                negated: *negated,
            },
            Self::Call { func, args } => Self::Call {
                func: *func,
                args: args
                    .iter()
                    .map(|e| Ok(*boxed(e)?))
                    .collect::<SaciResult<_>>()?,
            },
            Self::Aggregate { op, arg } => Self::Aggregate {
                op: op.clone(),
                arg: arg.as_deref().map(&mut boxed).transpose()?,
            },
        })
    }

    /// True when an aggregate call appears anywhere in this expression.
    pub(crate) fn contains_aggregate(&self) -> bool {
        if matches!(self, Self::Aggregate { .. }) {
            return true;
        }
        let mut found = false;
        self.for_each_child(&mut |child| found = found || child.contains_aggregate());
        found
    }

    /// Infers the output Arrow [`DataType`] of this expression against `schema`.
    ///
    /// Evaluates the expression over a zero-row batch, so the answer is the
    /// type [`Self::evaluate`] produces, and a type error (a text literal that
    /// cannot be compared with its column, for one) surfaces here too.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::FieldNotFound`] for unknown columns or
    /// [`SaciError::Configuration`] on incompatible operands.
    pub fn data_type(&self, schema: &Schema) -> SaciResult<DataType> {
        let empty = RecordBatch::new_empty(Arc::new(schema.clone()));
        Ok(self.eval(&empty)?.data_type().clone())
    }

    /// Evaluates this expression over `batch`, returning an [`ArrayRef`] of length
    /// `batch.num_rows()`.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError`] if any referenced column is missing or a type cast /
    /// kernel execution fails.
    pub fn evaluate(&self, batch: &RecordBatch) -> SaciResult<ArrayRef> {
        self.eval(batch)?.into_array(batch.num_rows())
    }

    /// Evaluates this expression as a boolean predicate suitable for
    /// `arrow_select::filter::filter_record_batch`.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError`] if evaluation fails or the expression does not
    /// yield a boolean array.
    pub fn evaluate_predicate(&self, batch: &RecordBatch) -> SaciResult<BooleanArray> {
        let arr = self.eval(batch)?.into_array(batch.num_rows())?;
        as_bool_or_cast(&arr)
    }

    /// The evaluator: a constant stays a [`Value::Scalar`].
    pub(crate) fn eval(&self, batch: &RecordBatch) -> SaciResult<Value> {
        let len = batch.num_rows();
        match self {
            Self::Column(name) => {
                let idx = resolve_column_index(batch.schema_ref(), name)?;
                Ok(Value::Array(batch.column(idx).clone()))
            }
            Self::Literal(val) => Ok(Value::constant(val.to_array(1), len)),
            Self::Cast { expr, data_type } => expr.eval(batch)?.map(|a| cast_array(a, data_type)),
            Self::Unary { op, expr } => eval_unary(*op, &expr.eval(batch)?),
            Self::Binary { left, op, right } => eval_binary(*op, left, right, batch),
            Self::Case {
                operand,
                when_then,
                else_expr,
            } => eval_case(operand.as_deref(), when_then, else_expr.as_deref(), batch),
            Self::InList {
                expr,
                list,
                negated,
            } => eval_in_list(expr, list, *negated, batch),
            Self::Between {
                expr,
                low,
                high,
                negated,
            } => eval_between(expr, low, high, *negated, batch),
            Self::Call { func, args } => eval_call(*func, args, batch),
            Self::Aggregate { op, .. } => Err(SaciError::configuration(format!(
                "aggregate function '{op:?}' cannot be evaluated outside a SQL query"
            ))),
        }
    }
}

/// The literal an expression is, when it is one.
fn literal_of(expr: &Expr) -> Option<&ScalarValue> {
    match expr {
        Expr::Literal(v) => Some(v),
        _ => None,
    }
}

pub(crate) fn resolve_column_index(schema: &Schema, name: &str) -> SaciResult<usize> {
    if let Ok(idx) = schema.index_of(name) {
        return Ok(idx);
    }
    if !name.contains('.') {
        let suffix = format!(".{name}");
        let mut matches = schema
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, f)| f.name().ends_with(&suffix))
            .map(|(i, _)| i);
        if let Some(first) = matches.next() {
            if matches.next().is_some() {
                return Err(SaciError::configuration(format!(
                    "ambiguous column reference '{name}'"
                )));
            }
            return Ok(first);
        }
    }
    Err(SaciError::field_not_found("Expr", name))
}

// ---------------------------------------------------------------------------
// Values
// ---------------------------------------------------------------------------

/// An evaluated expression: a column of rows, or a constant held as one row.
///
/// A [`Self::Scalar`] meets arrays through Arrow's `Datum` kernels, so a
/// constant operand is never expanded into a column. [`Self::constant`] builds
/// a scalar only for a non-empty batch: a zero-row batch gets a zero-row
/// [`Self::Array`], so dead `CASE` branches and schema inference never fold
/// constants (`1 / 0` in an unmatched branch stays harmless).
#[derive(Debug, Clone)]
pub(crate) enum Value {
    /// One element per input row.
    Array(ArrayRef),
    /// A single element standing for every row.
    Scalar(ArrayRef),
}

impl Datum for Value {
    fn get(&self) -> (&dyn Array, bool) {
        match self {
            Self::Array(a) => (a.as_ref(), false),
            Self::Scalar(a) => (a.as_ref(), true),
        }
    }
}

impl Value {
    /// The constant `one` (a one-row array) over a batch of `len` rows.
    pub(crate) fn constant(one: ArrayRef, len: usize) -> Self {
        if len == 0 {
            Self::Array(one.slice(0, 0))
        } else {
            Self::Scalar(one)
        }
    }

    fn from_shape(arr: ArrayRef, scalar: bool) -> Self {
        if scalar {
            Self::Scalar(arr)
        } else {
            Self::Array(arr)
        }
    }

    /// The underlying array: every row, or the single scalar row.
    pub(crate) fn array(&self) -> &ArrayRef {
        match self {
            Self::Array(a) | Self::Scalar(a) => a,
        }
    }

    pub(crate) fn data_type(&self) -> &DataType {
        self.array().data_type()
    }

    pub(crate) fn is_scalar(&self) -> bool {
        matches!(self, Self::Scalar(_))
    }

    /// Applies an element-wise `f`, keeping the scalar-ness.
    pub(crate) fn map(
        &self,
        f: impl FnOnce(&ArrayRef) -> SaciResult<ArrayRef>,
    ) -> SaciResult<Self> {
        Ok(Self::from_shape(f(self.array())?, self.is_scalar()))
    }

    /// This value's shape over `one`, a one-row array standing in for a
    /// literal operand.
    fn with_array(&self, one: ArrayRef) -> Self {
        match self {
            Self::Scalar(_) => Self::Scalar(one),
            Self::Array(_) => Self::Array(one.slice(0, 0)),
        }
    }

    /// The rows `rows` of this value (a scalar is unchanged).
    fn take_rows(&self, rows: &UInt32Array) -> SaciResult<Self> {
        match self {
            Self::Scalar(_) => Ok(self.clone()),
            Self::Array(a) if a.len() == rows.len() => Ok(self.clone()),
            Self::Array(a) => {
                Ok(Self::Array(take(a.as_ref(), rows, None).map_err(|e| {
                    SaciError::generic(format!("take rows: {e}"))
                })?))
            }
        }
    }

    /// Materializes `len` rows.
    pub(crate) fn into_array(self, len: usize) -> SaciResult<ArrayRef> {
        match self {
            Self::Array(a) => Ok(a),
            Self::Scalar(a) if len == 1 => Ok(a),
            Self::Scalar(a) => take(a.as_ref(), &UInt32Array::from_value(0, len), None)
                .map_err(|e| SaciError::generic(format!("expand constant: {e}"))),
        }
    }
}

/// The shape of a result computed from `args`: one row when every argument is
/// a scalar, `len` rows otherwise (and always `len` for no arguments).
fn shape(args: &[&Value], len: usize) -> (usize, bool) {
    let scalar = !args.is_empty() && args.iter().all(|a| a.is_scalar());
    (if scalar { 1 } else { len }, scalar)
}

/// The shape of a kernel's result over two operands.
fn wrap(l: &Value, r: &Value, out: ArrayRef) -> Value {
    Value::from_shape(out, l.is_scalar() && r.is_scalar())
}

fn cast_array(arr: &ArrayRef, target: &DataType) -> SaciResult<ArrayRef> {
    if arr.data_type() == target {
        return Ok(arr.clone());
    }
    if matches!(arr.data_type(), DataType::Null) {
        return Ok(new_null_array(target, arr.len()));
    }
    let opts = CastOptions {
        safe: false,
        format_options: FormatOptions::default(),
    };
    cast_with_options(arr, target, &opts)
        .map_err(|e| SaciError::generic(format!("cast {:?} to {:?}: {e}", arr.data_type(), target)))
}

/// Casts to `target`, first refusing text a date or timestamp cast would
/// silently truncate.
fn cast_checked(arr: &ArrayRef, target: &DataType) -> SaciResult<ArrayRef> {
    if is_text(&normalize(arr.data_type())) && is_temporal(target) {
        let texts = to_utf8_array(arr)?;
        for text in texts.as_string::<i32>().iter().flatten() {
            if let Some(problem) = text_cast_problem(text, target) {
                return Err(SaciError::generic(format!(
                    "cannot cast '{text}' to {target}: {problem}"
                )));
            }
        }
    }
    cast_array(arr, target)
}

fn cast_value(v: Value, target: &DataType) -> SaciResult<Value> {
    if v.data_type() == target {
        return Ok(v);
    }
    v.map(|a| cast_checked(a, target))
}

/// `mask` with each NULL turned into `false`.
pub(crate) fn null_as_false(mask: &BooleanArray) -> BooleanArray {
    if mask.null_count() == 0 {
        mask.clone()
    } else {
        prep_null_mask_filter(mask)
    }
}

fn as_bool_or_cast(arr: &ArrayRef) -> SaciResult<BooleanArray> {
    if let Some(b) = arr.as_any().downcast_ref::<BooleanArray>() {
        return Ok(b.clone());
    }
    if matches!(arr.data_type(), DataType::Null) {
        return Ok(BooleanArray::new_null(arr.len()));
    }
    let c = cast_array(arr, &DataType::Boolean)?;
    Ok(c.as_boolean().clone())
}

// ---------------------------------------------------------------------------
// Type coercion
// ---------------------------------------------------------------------------

/// Maps the types the coercion table treats alike onto one: dictionaries to
/// their value type, `Float16` to `Float32`, `Decimal32`/`Decimal64` to
/// `Decimal128`.
fn normalize(dt: &DataType) -> DataType {
    match dt {
        DataType::Dictionary(_, value) => normalize(value),
        DataType::Float16 => DataType::Float32,
        DataType::Decimal32(p, s) | DataType::Decimal64(p, s) => DataType::Decimal128(*p, *s),
        other => other.clone(),
    }
}

fn is_text(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

fn is_float(dt: &DataType) -> bool {
    matches!(dt, DataType::Float32 | DataType::Float64)
}

fn is_temporal(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Timestamp(_, _) | DataType::Date32 | DataType::Date64
    )
}

fn decimal_parts(dt: &DataType) -> Option<(u8, i8)> {
    match dt {
        DataType::Decimal128(p, s) => Some((*p, *s)),
        _ => None,
    }
}

/// Decimal digits an integer type can hold.
fn int_digits(dt: &DataType) -> Option<u8> {
    match dt {
        DataType::Int8 | DataType::UInt8 => Some(3),
        DataType::Int16 | DataType::UInt16 => Some(5),
        DataType::Int32 | DataType::UInt32 => Some(10),
        DataType::Int64 => Some(19),
        DataType::UInt64 => Some(20),
        _ => None,
    }
}

fn int_bits(dt: &DataType) -> u8 {
    match dt {
        DataType::Int8 | DataType::UInt8 => 8,
        DataType::Int16 | DataType::UInt16 => 16,
        DataType::Int32 | DataType::UInt32 => 32,
        _ => 64,
    }
}

fn decimal_union(p1: u8, s1: i8, p2: u8, s2: i8) -> SaciResult<DataType> {
    let whole = (i16::from(p1) - i16::from(s1)).max(i16::from(p2) - i16::from(s2));
    let scale = i16::from(s1).max(i16::from(s2));
    let precision = (whole + scale).max(1);
    match (u8::try_from(precision), i8::try_from(scale)) {
        (Ok(p), Ok(s)) if p <= 38 => Ok(DataType::Decimal128(p, s)),
        _ => Err(SaciError::configuration(format!(
            "decimal({p1},{s1}) and decimal({p2},{s2}) need {precision} digits to compare; the limit is 38"
        ))),
    }
}

fn timestamp_union(left: &DataType, right: &DataType) -> DataType {
    let unit = |dt: &DataType| match dt {
        DataType::Timestamp(unit, _) => *unit,
        _ => TimeUnit::Millisecond,
    };
    let rank = |u: TimeUnit| match u {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 1,
        TimeUnit::Microsecond => 2,
        TimeUnit::Nanosecond => 3,
    };
    let (lu, ru) = (unit(left), unit(right));
    let finer = if rank(ru) > rank(lu) { ru } else { lu };
    let zone = match (left, right) {
        (DataType::Timestamp(_, Some(tz)), _) | (_, DataType::Timestamp(_, Some(tz))) => {
            Some(tz.clone())
        }
        _ => None,
    };
    DataType::Timestamp(finer, zone)
}

/// The type two operands of different types are compared (and joined) at.
///
/// Equal types stay as they are; `Null` yields the other side; integers widen
/// (a signed/unsigned mix that includes `UInt64` becomes `Decimal128(20,0)`,
/// any other mix `Int64`); an integer meets a float at `Float32` only for a
/// `Float32` against 8/16-bit integers, else `Float64`; decimals meet at the
/// smallest decimal holding both; text meets a boolean, number, date or
/// timestamp at the non-text type (text against a decimal needs an explicit
/// `CAST`); two timestamps or dates meet at the finer unit, in the zoned
/// side's time zone (the left's when both are zoned); a date or timestamp
/// meets an integer at the temporal type. Anything else is an error.
///
/// # Errors
///
/// Returns [`SaciError::Configuration`] for a pair with no common type.
pub(crate) fn common_type(left: &DataType, right: &DataType) -> SaciResult<DataType> {
    let (l, r) = (normalize(left), normalize(right));
    if l == r {
        return Ok(l);
    }
    let refuse = || SaciError::configuration(format!("cannot compare {left} with {right}"));
    if l == DataType::Null {
        return Ok(r);
    }
    if r == DataType::Null {
        return Ok(l);
    }
    if l.is_integer() && r.is_integer() {
        return Ok(if l.is_signed_integer() == r.is_signed_integer() {
            if int_bits(&l) >= int_bits(&r) { l } else { r }
        } else if l == DataType::UInt64 || r == DataType::UInt64 {
            DataType::Decimal128(20, 0)
        } else {
            DataType::Int64
        });
    }
    if is_float(&l) || is_float(&r) {
        let (float, other) = if is_float(&l) { (&l, &r) } else { (&r, &l) };
        return if is_float(other) || decimal_parts(other).is_some() {
            Ok(DataType::Float64)
        } else if other.is_integer() {
            Ok(if *float == DataType::Float32 && int_bits(other) <= 16 {
                DataType::Float32
            } else {
                DataType::Float64
            })
        } else if is_text(other) || *other == DataType::Boolean || is_temporal(other) {
            if is_temporal(other) {
                Err(refuse())
            } else if is_text(other) {
                Ok(float.clone())
            } else {
                Err(refuse())
            }
        } else {
            Err(refuse())
        };
    }
    match (decimal_parts(&l), decimal_parts(&r)) {
        (Some((p1, s1)), Some((p2, s2))) => return decimal_union(p1, s1, p2, s2),
        (Some((p, s)), None) => {
            if let Some(d) = int_digits(&r) {
                return decimal_union(p, s, d, 0);
            }
        }
        (None, Some((p, s))) => {
            if let Some(d) = int_digits(&l) {
                return decimal_union(p, s, d, 0);
            }
        }
        (None, None) => {}
    }
    if is_text(&l) || is_text(&r) {
        let (text, other) = if is_text(&l) { (&l, &r) } else { (&r, &l) };
        return if is_text(other) {
            Ok(DataType::Utf8)
        } else if *other == DataType::Boolean || other.is_integer() || is_temporal(other) {
            Ok(other.clone())
        } else if decimal_parts(other).is_some() {
            Err(SaciError::configuration(format!(
                "cannot compare {text} with {other}: CAST one side explicitly"
            )))
        } else {
            Err(refuse())
        };
    }
    if is_temporal(&l) && is_temporal(&r) {
        return Ok(timestamp_union(&l, &r));
    }
    if is_temporal(&l) && r.is_integer() {
        return Ok(l);
    }
    if is_temporal(&r) && l.is_integer() {
        return Ok(r);
    }
    Err(refuse())
}

/// The type a `CASE`, `COALESCE` or `IFNULL` result takes: `Null` is skipped;
/// numeric and temporal pairs use [`common_type`]; every other mix is `Utf8`.
fn unify_types(types: &[DataType]) -> SaciResult<DataType> {
    let is_number = |dt: &DataType| dt.is_integer() || is_float(dt) || decimal_parts(dt).is_some();
    let mut acc: Option<DataType> = None;
    for dt in types {
        let dt = normalize(dt);
        if dt == DataType::Null {
            continue;
        }
        acc = Some(match acc {
            None => dt,
            Some(prev) if prev == dt => prev,
            Some(prev) => {
                let numeric = is_number(&prev) && is_number(&dt);
                let temporal = (is_temporal(&prev) && (is_temporal(&dt) || dt.is_integer()))
                    || (is_temporal(&dt) && prev.is_integer());
                if numeric || temporal {
                    common_type(&prev, &dt)?
                } else {
                    DataType::Utf8
                }
            }
        });
    }
    Ok(acc.unwrap_or(DataType::Null))
}

/// Whether a comparison or an arithmetic operator is being coerced.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PairKind {
    Compare,
    Arith,
}

fn one_row_cast(one: &ArrayRef, target: &DataType) -> Option<ArrayRef> {
    let opts = CastOptions {
        safe: true,
        format_options: FormatOptions::default(),
    };
    cast_with_options(one, target, &opts)
        .ok()
        .filter(|a| !a.is_null(0))
}

/// `one` cast to `target`, when casting back gives the same value.
fn round_trip(one: &ArrayRef, target: &DataType) -> Option<ArrayRef> {
    let cast = one_row_cast(one, target)?;
    let back = one_row_cast(&cast, one.data_type())?;
    let same = not_distinct(one, &back).ok()?;
    same.value(0).then_some(cast)
}

fn narrow_int(v: i64, target: &DataType, kind: PairKind) -> Option<ArrayRef> {
    let one: ArrayRef = Arc::new(Int64Array::from(vec![v]));
    match target {
        t if t.is_integer() => one_row_cast(&one, t),
        DataType::Float32 => (v.unsigned_abs() <= 1 << 24)
            .then(|| Arc::new(Float32Array::from(vec![v as f32])) as ArrayRef),
        DataType::Float64 => (v.unsigned_abs() <= 1 << 53)
            .then(|| Arc::new(Float64Array::from(vec![v as f64])) as ArrayRef),
        _ if kind == PairKind::Arith => None,
        DataType::Decimal128(..)
        | DataType::Date32
        | DataType::Date64
        | DataType::Timestamp(_, _) => round_trip(&one, target),
        _ => None,
    }
}

fn narrow_float(v: f64, target: &DataType) -> Option<ArrayRef> {
    let one: ArrayRef = Arc::new(Float64Array::from(vec![v]));
    match target {
        DataType::Float32 => {
            let narrow = v as f32;
            (f64::from(narrow) == v).then(|| Arc::new(Float32Array::from(vec![narrow])) as ArrayRef)
        }
        t if t.is_integer() || decimal_parts(t).is_some() => round_trip(&one, t),
        _ => None,
    }
}

/// `v` as a one-row array of `target`, when that loses nothing.
///
/// `Int64` and `Float64` literals narrow into numeric targets (`Int64` also
/// into dates and timestamps), `Utf8` into a text target, and `Null` into
/// anything; a boolean never narrows, and a text target takes no non-text
/// literal. Arithmetic narrows only `Int64` into integer, `Float32` and
/// `Float64` targets, so a result type never depends on a float literal's
/// digits.
fn narrow_literal(v: &ScalarValue, target: &DataType, kind: PairKind) -> Option<ArrayRef> {
    let target = normalize(target);
    if v.data_type() == target {
        return Some(v.to_array(1));
    }
    match v {
        ScalarValue::Null => Some(new_null_array(&target, 1)),
        ScalarValue::Bool(_) => None,
        ScalarValue::Utf8(_) if kind == PairKind::Compare && is_text(&target) => {
            one_row_cast(&v.to_array(1), &target)
        }
        ScalarValue::Utf8(_) => None,
        ScalarValue::Int64(i) => narrow_int(*i, &target, kind),
        ScalarValue::Float64(f) if kind == PairKind::Compare => narrow_float(*f, &target),
        ScalarValue::Float64(_) => None,
    }
}

/// Parses `[+-]digits[.digits]` exactly into `(unscaled, precision, scale)`.
///
/// Arrow's own text-to-decimal cast rounds; a comparison against a literal
/// must not.
fn exact_decimal_literal(text: &str) -> Option<(i128, u8, i8)> {
    let t = text.trim();
    let (negative, digits) = match t.as_bytes().first()? {
        b'-' => (true, &t[1..]),
        b'+' => (false, &t[1..]),
        _ => (false, t),
    };
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    let all = || whole.bytes().chain(fraction.bytes());
    if whole.is_empty() && fraction.is_empty() || !all().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let count = whole.len() + fraction.len();
    if count > 38 {
        return None;
    }
    let mut raw: i128 = 0;
    for b in all() {
        raw = raw * 10 + i128::from(b - b'0');
    }
    Some((
        if negative { -raw } else { raw },
        u8::try_from(count.max(1)).ok()?,
        i8::try_from(fraction.len()).ok()?,
    ))
}

/// Why casting `text` to the date or timestamp type `target` would not keep
/// it whole, if so: arrow drops a date's time part and truncates fractional
/// seconds beyond the unit.
fn text_cast_problem(text: &str, target: &DataType) -> Option<String> {
    match target {
        DataType::Date32 | DataType::Date64 => (text.trim().chars().count() > 10)
            .then(|| "a date is YYYY-MM-DD with no time part".to_string()),
        DataType::Timestamp(unit, _) => {
            let allowed = match unit {
                TimeUnit::Second => 0,
                TimeUnit::Millisecond => 3,
                TimeUnit::Microsecond => 6,
                TimeUnit::Nanosecond => 9,
            };
            let from_time = &text[text.find(':')?..];
            let before_zone = from_time
                .find(['+', '-', 'Z', 'z'])
                .map_or(from_time, |cut| &from_time[..cut]);
            let fraction = &before_zone[before_zone.find('.')? + 1..];
            let digits: String = fraction.chars().take_while(char::is_ascii_digit).collect();
            (digits.trim_end_matches('0').len() > allowed)
                .then(|| format!("fractional seconds beyond the {unit:?} unit would be truncated"))
        }
        _ => None,
    }
}

/// The text literal `text` as a one-row array comparable with `other`: the
/// exact decimal for a decimal column, otherwise `other`'s own type.
fn text_literal_array(text: &str, other: &DataType) -> SaciResult<ArrayRef> {
    let other = normalize(other);
    let fail = |why: String| {
        SaciError::configuration(format!(
            "literal '{text}' cannot be compared with {other}: {why}"
        ))
    };
    if decimal_parts(&other).is_some() {
        let (raw, precision, scale) = exact_decimal_literal(text)
            .ok_or_else(|| fail("not an exact decimal number".to_string()))?;
        let arr = Decimal128Array::from(vec![raw])
            .with_precision_and_scale(precision, scale)
            .map_err(|e| fail(e.to_string()))?;
        return Ok(Arc::new(arr));
    }
    if !(other == DataType::Boolean
        || other.is_integer()
        || is_float(&other)
        || is_temporal(&other))
    {
        return Err(fail("the column's type has no text form".to_string()));
    }
    if let Some(problem) = text_cast_problem(text, &other) {
        return Err(fail(problem));
    }
    let one: ArrayRef = Arc::new(StringArray::from(vec![text]));
    cast_array(&one, &other).map_err(|e| fail(e.to_string()))
}

/// Coerces a text literal against a non-text `other`; returns `(other, literal)`.
fn apply_text_literal(other: Value, lit: &Value, text: &str) -> SaciResult<(Value, Value)> {
    let lit = lit.with_array(text_literal_array(text, other.data_type())?);
    if lit.data_type() == other.data_type() {
        return Ok((other, lit));
    }
    let target = common_type(other.data_type(), lit.data_type())?;
    Ok((cast_value(other, &target)?, cast_value(lit, &target)?))
}

fn check_arith_operand(dt: &DataType) -> SaciResult<()> {
    let n = normalize(dt);
    if n == DataType::Null || n.is_integer() || is_float(&n) || decimal_parts(&n).is_some() {
        Ok(())
    } else {
        Err(SaciError::configuration(format!(
            "arithmetic is not supported on {dt}"
        )))
    }
}

/// Coerces two arithmetic operands: a decimal meets an integer by widening
/// the integer to `Decimal128(d,0)` (the kernel works out the result scale),
/// two decimals meet as they are, anything else at [`common_type`].
fn arith_pair(l: Value, r: Value) -> SaciResult<(Value, Value)> {
    let (lt, rt) = (normalize(l.data_type()), normalize(r.data_type()));
    let (l, r) = (cast_value(l, &lt)?, cast_value(r, &rt)?);
    match (decimal_parts(&lt), decimal_parts(&rt)) {
        (Some(_), Some(_)) => return Ok((l, r)),
        (Some(_), None) => {
            if let Some(d) = int_digits(&rt) {
                return Ok((l, cast_value(r, &DataType::Decimal128(d, 0))?));
            }
        }
        (None, Some(_)) => {
            if let Some(d) = int_digits(&lt) {
                return Ok((cast_value(l, &DataType::Decimal128(d, 0))?, r));
            }
        }
        (None, None) => {}
    }
    let target = common_type(&lt, &rt)?;
    Ok((cast_value(l, &target)?, cast_value(r, &target)?))
}

/// Brings the two operands of a comparison or arithmetic operator to types
/// the Arrow kernels accept.
///
/// Order: equal types; `Null` (cast to the other side's type); the literal
/// rules (narrow a literal into the other operand's type, then parse a text
/// literal as the other operand's type); finally the table in
/// [`common_type`]. `ll` and `rl` are the operands' literals, if they are
/// literals: the decision never depends on the batch, so a zero-row batch
/// takes the same branch as a full one.
pub(crate) fn coerce_pair(
    l: Value,
    ll: Option<&ScalarValue>,
    r: Value,
    rl: Option<&ScalarValue>,
    kind: PairKind,
) -> SaciResult<(Value, Value)> {
    let (lt, rt) = (l.data_type().clone(), r.data_type().clone());
    if kind == PairKind::Arith {
        check_arith_operand(&lt)?;
        check_arith_operand(&rt)?;
    }
    if lt == rt {
        return Ok((l, r));
    }
    if lt == DataType::Null {
        return Ok((l.map(|a| cast_array(a, &rt))?, r));
    }
    if rt == DataType::Null {
        return Ok((l, r.map(|a| cast_array(a, &lt))?));
    }
    // A narrowed literal has the normalised type, so the column side is
    // brought to it as well (a dictionary to its values, `Float16` to
    // `Float32`, a narrow decimal to `Decimal128`).
    if let Some(one) = ll.and_then(|lit| narrow_literal(lit, &rt, kind)) {
        let r = cast_value(r, &normalize(&rt))?;
        return Ok((l.with_array(one), r));
    }
    if let Some(one) = rl.and_then(|lit| narrow_literal(lit, &lt, kind)) {
        let l = cast_value(l, &normalize(&lt))?;
        return Ok((l, r.with_array(one)));
    }
    if kind == PairKind::Compare {
        if let Some(ScalarValue::Utf8(text)) = rl
            && !is_text(&normalize(&lt))
        {
            return apply_text_literal(l, &r, text);
        }
        if let Some(ScalarValue::Utf8(text)) = ll
            && !is_text(&normalize(&rt))
        {
            let (other, lit) = apply_text_literal(r, &l, text)?;
            return Ok((lit, other));
        }
    }
    match kind {
        PairKind::Arith => arith_pair(l, r),
        PairKind::Compare => {
            let target = common_type(&lt, &rt)?;
            Ok((cast_value(l, &target)?, cast_value(r, &target)?))
        }
    }
}

// ---------------------------------------------------------------------------
// Operators
// ---------------------------------------------------------------------------

fn eval_unary(op: UnaryOp, v: &Value) -> SaciResult<Value> {
    match op {
        UnaryOp::Not => v.map(|a| {
            let b = as_bool_or_cast(a)?;
            let out = not(&b).map_err(|e| SaciError::generic(format!("NOT kernel: {e}")))?;
            Ok(Arc::new(out) as ArrayRef)
        }),
        UnaryOp::Neg => v.map(|a| {
            if matches!(a.data_type(), DataType::Null) {
                return Ok(a.clone());
            }
            neg(a.as_ref()).map_err(|e| SaciError::generic(format!("NEG kernel: {e}")))
        }),
        UnaryOp::IsNull => v.map(|a| {
            let out =
                is_null(a.as_ref()).map_err(|e| SaciError::generic(format!("IS NULL: {e}")))?;
            Ok(Arc::new(out) as ArrayRef)
        }),
        UnaryOp::IsNotNull => v.map(|a| {
            let out = is_not_null(a.as_ref())
                .map_err(|e| SaciError::generic(format!("IS NOT NULL: {e}")))?;
            Ok(Arc::new(out) as ArrayRef)
        }),
    }
}

fn eval_logic(op: BinaryOp, l: &Value, r: &Value, len: usize) -> SaciResult<Value> {
    let (n, scalar) = shape(&[l, r], len);
    let lb = as_bool_or_cast(&l.clone().into_array(n)?)?;
    let rb = as_bool_or_cast(&r.clone().into_array(n)?)?;
    let out = if op == BinaryOp::And {
        and_kleene(&lb, &rb)
    } else {
        or_kleene(&lb, &rb)
    }
    .map_err(|e| SaciError::generic(format!("boolean kernel: {e}")))?;
    Ok(Value::from_shape(Arc::new(out), scalar))
}

/// Compares two operands already at one type.
fn compare_values(op: BinaryOp, l: &Value, r: &Value) -> SaciResult<Value> {
    if matches!(l.data_type(), DataType::Null) && matches!(r.data_type(), DataType::Null) {
        let n = l.array().len().max(r.array().len());
        let out = match op {
            BinaryOp::IsDistinctFrom => BooleanArray::from(vec![false; n]),
            BinaryOp::IsNotDistinctFrom => BooleanArray::from(vec![true; n]),
            _ => BooleanArray::new_null(n),
        };
        return Ok(wrap(l, r, Arc::new(out)));
    }
    let out = match op {
        BinaryOp::Eq => eq(l, r),
        BinaryOp::Ne => neq(l, r),
        BinaryOp::Lt => lt(l, r),
        BinaryOp::Le => lt_eq(l, r),
        BinaryOp::Gt => gt(l, r),
        BinaryOp::Ge => gt_eq(l, r),
        BinaryOp::IsDistinctFrom => distinct(l, r),
        _ => not_distinct(l, r),
    }
    .map_err(|e| SaciError::generic(format!("comparison kernel {op:?}: {e}")))?;
    Ok(wrap(l, r, Arc::new(out)))
}

fn eval_compare(
    op: BinaryOp,
    l: Value,
    ll: Option<&ScalarValue>,
    r: Value,
    rl: Option<&ScalarValue>,
) -> SaciResult<Value> {
    let (l, r) = coerce_pair(l, ll, r, rl, PairKind::Compare)?;
    compare_values(op, &l, &r)
}

fn eval_arith(
    op: BinaryOp,
    l: Value,
    ll: Option<&ScalarValue>,
    r: Value,
    rl: Option<&ScalarValue>,
) -> SaciResult<Value> {
    if matches!(l.data_type(), DataType::Null) && matches!(r.data_type(), DataType::Null) {
        let n = l.array().len().max(r.array().len());
        return Ok(wrap(&l, &r, new_null_array(&DataType::Null, n)));
    }
    let (l, r) = coerce_pair(l, ll, r, rl, PairKind::Arith)?;
    let out = match op {
        BinaryOp::Add => add(&l, &r),
        BinaryOp::Sub => sub(&l, &r),
        BinaryOp::Mul => mul(&l, &r),
        BinaryOp::Div => div(&l, &r),
        _ => rem(&l, &r),
    }
    .map_err(|e| SaciError::generic(format!("arithmetic kernel {op:?}: {e}")))?;
    Ok(wrap(&l, &r, out))
}

fn eval_binary(op: BinaryOp, left: &Expr, right: &Expr, batch: &RecordBatch) -> SaciResult<Value> {
    let l = left.eval(batch)?;
    let r = right.eval(batch)?;
    let len = batch.num_rows();
    let (ll, rl) = (literal_of(left), literal_of(right));

    match op {
        BinaryOp::And | BinaryOp::Or => eval_logic(op, &l, &r, len),
        BinaryOp::Concat => eval_concat(&[&l, &r], len, false),
        BinaryOp::Like | BinaryOp::ILike | BinaryOp::NotLike | BinaryOp::NotILike => {
            let flags = RegexFlags {
                case_insensitive: matches!(op, BinaryOp::ILike | BinaryOp::NotILike),
                ..RegexFlags::default()
            };
            let negated = matches!(op, BinaryOp::NotLike | BinaryOp::NotILike);
            eval_pattern(&l, &r, None, PatternKind::Like, flags, negated, len)
        }
        BinaryOp::RegexMatch
        | BinaryOp::RegexIMatch
        | BinaryOp::NotRegexMatch
        | BinaryOp::NotRegexIMatch => {
            let flags = RegexFlags {
                case_insensitive: matches!(op, BinaryOp::RegexIMatch | BinaryOp::NotRegexIMatch),
                ..RegexFlags::default()
            };
            let negated = matches!(op, BinaryOp::NotRegexMatch | BinaryOp::NotRegexIMatch);
            eval_pattern(&l, &r, None, PatternKind::Regex, flags, negated, len)
        }
        BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div | BinaryOp::Mod => {
            eval_arith(op, l, ll, r, rl)
        }
        BinaryOp::Eq
        | BinaryOp::Ne
        | BinaryOp::Lt
        | BinaryOp::Le
        | BinaryOp::Gt
        | BinaryOp::Ge
        | BinaryOp::IsDistinctFrom
        | BinaryOp::IsNotDistinctFrom => eval_compare(op, l, ll, r, rl),
    }
}

/// The columns of `batch` that `exprs` read, at the `rows` ordinals.
///
/// Keeps the original field names, so each expression resolves its columns
/// exactly as it would on the full batch. The row count survives even when
/// no column is read.
fn sub_batch(batch: &RecordBatch, rows: &UInt32Array, exprs: &[&Expr]) -> SaciResult<RecordBatch> {
    if rows.len() == batch.num_rows() {
        return Ok(batch.clone());
    }
    let schema = batch.schema_ref();
    let mut indices: Vec<usize> = Vec::new();
    for expr in exprs {
        for name in expr.referenced_columns() {
            let idx = resolve_column_index(schema, &name)?;
            if !indices.contains(&idx) {
                indices.push(idx);
            }
        }
    }
    let mut fields = Vec::with_capacity(indices.len());
    let mut cols = Vec::with_capacity(indices.len());
    for &idx in &indices {
        fields.push(schema.field(idx).clone());
        cols.push(
            take(batch.column(idx).as_ref(), rows, None)
                .map_err(|e| SaciError::generic(format!("CASE rows: {e}")))?,
        );
    }
    RecordBatch::try_new_with_options(
        Arc::new(Schema::new(fields)),
        cols,
        &RecordBatchOptions::new().with_row_count(Some(rows.len())),
    )
    .map_err(|e| SaciError::generic(format!("CASE sub-batch: {e}")))
}

fn eval_case(
    operand: Option<&Expr>,
    when_then: &[(Expr, Expr)],
    else_expr: Option<&Expr>,
    batch: &RecordBatch,
) -> SaciResult<Value> {
    let len = batch.num_rows();
    let operand_value = operand.map(|o| o.eval(batch)).transpose()?;
    let operand_literal = operand.and_then(literal_of);
    let ordinals = u32::try_from(len)
        .map_err(|_| SaciError::generic("CASE input has more than u32::MAX rows"))?;
    // Rows no WHEN has claimed yet; each later WHEN sees only these.
    let mut pending = UInt32Array::from_iter_values(0..ordinals);
    let mut branches: Vec<(UInt32Array, Value)> = Vec::with_capacity(when_then.len() + 1);

    for (when, then) in when_then {
        let sub = sub_batch(batch, &pending, &[when])?;
        let cond = match &operand_value {
            Some(op) => {
                let (a, b) = coerce_pair(
                    op.take_rows(&pending)?,
                    operand_literal,
                    when.eval(&sub)?,
                    literal_of(when),
                    PairKind::Compare,
                )?;
                compare_values(BinaryOp::Eq, &a, &b)?
            }
            None => when.eval(&sub)?,
        };
        let cond = as_bool_or_cast(&cond.into_array(pending.len())?)?;
        let hit = null_as_false(&cond);
        let matched = filter(&pending, &hit)
            .map_err(|e| SaciError::generic(format!("CASE rows: {e}")))?
            .as_primitive::<UInt32Type>()
            .clone();
        let miss = not(&hit).map_err(|e| SaciError::generic(format!("CASE rows: {e}")))?;
        pending = filter(&pending, &miss)
            .map_err(|e| SaciError::generic(format!("CASE rows: {e}")))?
            .as_primitive::<UInt32Type>()
            .clone();
        let then_batch = sub_batch(batch, &matched, &[then])?;
        let value = then.eval(&then_batch)?;
        branches.push((matched, value));
    }
    if let Some(el) = else_expr {
        let else_batch = sub_batch(batch, &pending, &[el])?;
        let value = el.eval(&else_batch)?;
        branches.push((pending.clone(), value));
    }

    let types: Vec<DataType> = branches
        .iter()
        .map(|(_, v)| v.data_type().clone())
        .collect();
    let target = unify_types(&types)?;
    if let Some((_, value)) = branches.iter().find(|(rows, _)| rows.len() == len) {
        return value.map(|a| cast_array(a, &target));
    }

    // Pool slot 0 is NULL; every branch's values follow, and one `take` scatters
    // them to their rows. A scalar branch occupies a single slot.
    let mut pool: Vec<ArrayRef> = vec![new_null_array(&target, 1)];
    let mut scatter = vec![0u32; len];
    let mut offset = 1u32;
    for (rows, value) in &branches {
        if rows.is_empty() {
            continue;
        }
        let cast = cast_array(value.array(), &target)?;
        if value.is_scalar() {
            for &row in rows.values() {
                scatter[row as usize] = offset;
            }
            offset += 1;
        } else {
            for (k, &row) in rows.values().iter().enumerate() {
                scatter[row as usize] = offset + k as u32;
            }
            offset += cast.len() as u32;
        }
        pool.push(cast);
    }
    if pool.len() == 1 {
        return Ok(Value::Array(new_null_array(&target, len)));
    }
    let refs: Vec<&dyn Array> = pool.iter().map(ArrayRef::as_ref).collect();
    let pool = concat(&refs).map_err(|e| SaciError::generic(format!("CASE concat: {e}")))?;
    let out = take(pool.as_ref(), &UInt32Array::from(scatter), None)
        .map_err(|e| SaciError::generic(format!("CASE scatter take: {e}")))?;
    Ok(Value::Array(out))
}

fn or_all(parts: Vec<BooleanArray>) -> SaciResult<Option<BooleanArray>> {
    let mut acc: Option<BooleanArray> = None;
    for part in parts {
        acc = Some(match acc {
            None => part,
            Some(prev) => {
                or_kleene(&prev, &part).map_err(|e| SaciError::generic(format!("IN or: {e}")))?
            }
        });
    }
    Ok(acc)
}

fn eval_in_list(
    expr: &Expr,
    list: &[Expr],
    negated: bool,
    batch: &RecordBatch,
) -> SaciResult<Value> {
    let len = batch.num_rows();
    if list.is_empty() {
        return Ok(Value::constant(
            Arc::new(BooleanArray::from(vec![negated])),
            len,
        ));
    }
    let lhs = expr.eval(batch)?;
    if matches!(lhs.data_type(), DataType::Null) {
        return lhs.map(|a| Ok(Arc::new(BooleanArray::new_null(a.len())) as ArrayRef));
    }
    let lits: Option<Vec<&ScalarValue>> = list.iter().map(literal_of).collect();

    let hits = if let Some(lits) = &lits {
        if is_text(&normalize(lhs.data_type()))
            && lits
                .iter()
                .all(|l| matches!(l, ScalarValue::Utf8(_) | ScalarValue::Null))
        {
            // Text probe against text literals: one hash set for the batch.
            let probe = to_utf8_array(lhs.array())?;
            let set: FnvHashSet<&str> = lits
                .iter()
                .filter_map(|l| match l {
                    ScalarValue::Utf8(s) => Some(s.as_str()),
                    _ => None,
                })
                .collect();
            let has_null = lits.iter().any(|l| matches!(l, ScalarValue::Null));
            let out: BooleanArray = probe
                .as_string::<i32>()
                .iter()
                .map(|v| {
                    v.and_then(|s| {
                        if set.contains(s) {
                            Some(true)
                        } else if has_null {
                            None
                        } else {
                            Some(false)
                        }
                    })
                })
                .collect();
            Some(out)
        } else {
            let narrowed: Option<Vec<ArrayRef>> = lits
                .iter()
                .map(|l| narrow_literal(l, lhs.data_type(), PairKind::Compare))
                .collect();
            match narrowed {
                Some(items) => {
                    let probe = cast_value(lhs.clone(), &normalize(lhs.data_type()))?;
                    let mut parts = Vec::with_capacity(items.len());
                    for item in items {
                        parts.push(
                            eq(&probe, &Scalar::new(item))
                                .map_err(|e| SaciError::generic(format!("IN compare: {e}")))?,
                        );
                    }
                    or_all(parts)?
                }
                None => None,
            }
        }
    } else {
        None
    };

    let (hits, scalar) = match hits {
        Some(h) => (h, lhs.is_scalar()),
        None => {
            // Items that are not all literals narrowable to the probe: compare
            // each one with the literal rules.
            let mut values = Vec::with_capacity(list.len());
            for item in list {
                values.push((item.eval(batch)?, literal_of(item)));
            }
            let all: Vec<&Value> = std::iter::once(&lhs)
                .chain(values.iter().map(|(v, _)| v))
                .collect();
            let (n, scalar) = shape(&all, len);
            let mut parts = Vec::with_capacity(values.len());
            for (value, literal) in values {
                let (a, b) = coerce_pair(
                    lhs.clone(),
                    literal_of(expr),
                    value,
                    literal,
                    PairKind::Compare,
                )?;
                let cmp = compare_values(BinaryOp::Eq, &a, &b)?;
                parts.push(as_bool_or_cast(&cmp.into_array(n)?)?);
            }
            (
                or_all(parts)?.unwrap_or_else(|| BooleanArray::from(vec![false; n])),
                scalar,
            )
        }
    };
    let out = if negated {
        not(&hits).map_err(|e| SaciError::generic(format!("NOT IN: {e}")))?
    } else {
        hits
    };
    Ok(Value::from_shape(Arc::new(out), scalar))
}

fn eval_between(
    expr: &Expr,
    low: &Expr,
    high: &Expr,
    negated: bool,
    batch: &RecordBatch,
) -> SaciResult<Value> {
    let len = batch.num_rows();
    let v = expr.eval(batch)?;
    let lo = low.eval(batch)?;
    let hi = high.eval(batch)?;
    let (n, scalar) = shape(&[&v, &lo, &hi], len);
    let (v1, l1) = coerce_pair(
        v.clone(),
        literal_of(expr),
        lo,
        literal_of(low),
        PairKind::Compare,
    )?;
    let (v2, h2) = coerce_pair(v, literal_of(expr), hi, literal_of(high), PairKind::Compare)?;
    let ge = compare_values(BinaryOp::Ge, &v1, &l1)?;
    let le = compare_values(BinaryOp::Le, &v2, &h2)?;
    let mut inside = and_kleene(
        &as_bool_or_cast(&ge.into_array(n)?)?,
        &as_bool_or_cast(&le.into_array(n)?)?,
    )
    .map_err(|e| SaciError::generic(format!("BETWEEN and: {e}")))?;
    if negated {
        inside = not(&inside).map_err(|e| SaciError::generic(format!("NOT BETWEEN: {e}")))?;
    }
    Ok(Value::from_shape(Arc::new(inside), scalar))
}

// ---------------------------------------------------------------------------
// Functions
// ---------------------------------------------------------------------------

fn to_utf8_array(arr: &ArrayRef) -> SaciResult<ArrayRef> {
    match arr.data_type() {
        DataType::Utf8 => Ok(arr.clone()),
        DataType::Null => Ok(new_null_array(&DataType::Utf8, arr.len())),
        DataType::LargeUtf8 | DataType::Utf8View => cast_array(arr, &DataType::Utf8),
        _ => {
            let formatter = ArrayFormatter::try_new(arr.as_ref(), &FormatOptions::default())
                .map_err(|e| SaciError::generic(format!("format array to Utf8: {e}")))?;
            let vals: StringArray = (0..arr.len())
                .map(|i| {
                    if arr.is_null(i) {
                        None
                    } else {
                        Some(formatter.value(i).to_string())
                    }
                })
                .collect();
            Ok(Arc::new(vals))
        }
    }
}

/// A read-only view of a text column; a scalar repeats its single row.
struct StrCol<'a> {
    arr: &'a StringArray,
    scalar: bool,
}

impl<'a> StrCol<'a> {
    /// `arr` must be `Utf8` (see [`to_utf8_array`]).
    fn new(arr: &'a ArrayRef, scalar: bool) -> Self {
        Self {
            arr: arr.as_string::<i32>(),
            scalar,
        }
    }

    fn get(&self, i: usize) -> Option<&'a str> {
        let arr = self.arr;
        let i = if self.scalar { 0 } else { i };
        (!arr.is_null(i)).then(|| arr.value(i))
    }
}

/// A read-only view of a numeric column; a scalar repeats its single row.
struct NumCol<'a, T: ArrowPrimitiveType> {
    arr: &'a PrimitiveArray<T>,
    scalar: bool,
}

impl<'a, T: ArrowPrimitiveType> NumCol<'a, T> {
    fn new(arr: &'a ArrayRef, scalar: bool) -> Self {
        Self {
            arr: arr.as_primitive::<T>(),
            scalar,
        }
    }

    fn get(&self, i: usize) -> Option<T::Native> {
        let i = if self.scalar { 0 } else { i };
        (!self.arr.is_null(i)).then(|| self.arr.value(i))
    }
}

fn str_value(builder: &mut StringBuilder, scalar: bool) -> Value {
    Value::from_shape(Arc::new(builder.finish()), scalar)
}

fn str_unary(arg: &Value, len: usize, mut f: impl FnMut(&str, &mut String)) -> SaciResult<Value> {
    let (n, scalar) = shape(&[arg], len);
    let text = to_utf8_array(arg.array())?;
    let col = StrCol::new(&text, arg.is_scalar());
    let mut out = StringBuilder::with_capacity(n, 0);
    let mut buf = String::new();
    for i in 0..n {
        match col.get(i) {
            Some(s) => {
                buf.clear();
                f(s, &mut buf);
                out.append_value(&buf);
            }
            None => out.append_null(),
        }
    }
    Ok(str_value(&mut out, scalar))
}

fn str_predicate(
    a: &Value,
    b: &Value,
    len: usize,
    f: impl Fn(&str, &str) -> bool,
) -> SaciResult<Value> {
    let (n, scalar) = shape(&[a, b], len);
    let (ta, tb) = (to_utf8_array(a.array())?, to_utf8_array(b.array())?);
    let (ca, cb) = (
        StrCol::new(&ta, a.is_scalar()),
        StrCol::new(&tb, b.is_scalar()),
    );
    let out: BooleanArray = (0..n).map(|i| Some(f(ca.get(i)?, cb.get(i)?))).collect();
    Ok(Value::from_shape(Arc::new(out), scalar))
}

fn eval_concat(args: &[&Value], len: usize, skip_nulls: bool) -> SaciResult<Value> {
    let (n, scalar) = shape(args, len);
    let texts = args
        .iter()
        .map(|v| to_utf8_array(v.array()))
        .collect::<SaciResult<Vec<_>>>()?;
    let cols: Vec<StrCol<'_>> = texts
        .iter()
        .zip(args)
        .map(|(t, v)| StrCol::new(t, v.is_scalar()))
        .collect();
    let mut out = StringBuilder::with_capacity(n, 0);
    let mut buf = String::new();
    'rows: for i in 0..n {
        buf.clear();
        for col in &cols {
            match col.get(i) {
                Some(s) => buf.push_str(s),
                None if skip_nulls => {}
                None => {
                    out.append_null();
                    continue 'rows;
                }
            }
        }
        out.append_value(&buf);
    }
    Ok(str_value(&mut out, scalar))
}

/// `s` after dropping `skip` characters, cut to `take` characters if given.
fn char_slice(s: &str, skip: usize, take: Option<usize>) -> &str {
    let mut bounds = s.char_indices().map(|(at, _)| at).chain([s.len()]);
    let start = bounds.nth(skip).unwrap_or(s.len());
    let rest = &s[start..];
    match take {
        None => rest,
        Some(n) => {
            let end = rest
                .char_indices()
                .map(|(at, _)| at)
                .chain([rest.len()])
                .nth(n)
                .unwrap_or(rest.len());
            &rest[..end]
        }
    }
}

fn eval_substring(vals: &[Value], len: usize) -> SaciResult<Value> {
    let refs: Vec<&Value> = vals.iter().collect();
    let (n, scalar) = shape(&refs, len);
    let text = to_utf8_array(vals[0].array())?;
    let starts = cast_array(vals[1].array(), &DataType::Int64)?;
    let lengths = vals
        .get(2)
        .map(|v| cast_array(v.array(), &DataType::Int64))
        .transpose()?;
    let s_col = StrCol::new(&text, vals[0].is_scalar());
    let start_col = NumCol::<Int64Type>::new(&starts, vals[1].is_scalar());
    let len_col = lengths
        .as_ref()
        .zip(vals.get(2))
        .map(|(a, v)| NumCol::<Int64Type>::new(a, v.is_scalar()));
    let mut out = StringBuilder::with_capacity(n, 0);
    for i in 0..n {
        let (Some(s), Some(from)) = (s_col.get(i), start_col.get(i)) else {
            out.append_null();
            continue;
        };
        let count = match &len_col {
            None => None,
            Some(col) => match col.get(i) {
                Some(c) => Some(c),
                None => {
                    out.append_null();
                    continue;
                }
            },
        };
        if count.is_some_and(|c| c < 0) {
            return Err(SaciError::generic("negative substring length not allowed"));
        }
        // The characters at 1-based positions [from, from + count) that are >= 1.
        let first = from.max(1);
        let skip = usize::try_from(first - 1).unwrap_or(usize::MAX);
        let take_n = count
            .map(|c| usize::try_from(from.saturating_add(c).saturating_sub(first)).unwrap_or(0));
        out.append_value(char_slice(s, skip, take_n));
    }
    Ok(str_value(&mut out, scalar))
}

fn eval_replace(vals: &[Value], len: usize) -> SaciResult<Value> {
    let refs: Vec<&Value> = vals.iter().collect();
    let (n, scalar) = shape(&refs, len);
    let texts = vals
        .iter()
        .map(|v| to_utf8_array(v.array()))
        .collect::<SaciResult<Vec<_>>>()?;
    let cols: Vec<StrCol<'_>> = texts
        .iter()
        .zip(vals)
        .map(|(t, v)| StrCol::new(t, v.is_scalar()))
        .collect();
    let mut out = StringBuilder::with_capacity(n, 0);
    let mut buf = String::new();
    for i in 0..n {
        let (Some(s), Some(from), Some(to)) = (cols[0].get(i), cols[1].get(i), cols[2].get(i))
        else {
            out.append_null();
            continue;
        };
        if from.is_empty() {
            out.append_value(s);
            continue;
        }
        buf.clear();
        let mut last = 0;
        for (at, found) in s.match_indices(from) {
            buf.push_str(&s[last..at]);
            buf.push_str(to);
            last = at + found.len();
        }
        buf.push_str(&s[last..]);
        out.append_value(&buf);
    }
    Ok(str_value(&mut out, scalar))
}

fn unary_f64(v: &Value, f: impl Fn(f64) -> f64) -> SaciResult<Value> {
    v.map(|a| {
        let c = cast_array(a, &DataType::Float64)?;
        Ok(Arc::new(c.as_primitive::<Float64Type>().unary::<_, Float64Type>(f)) as ArrayRef)
    })
}

fn round_to(x: f64, places: i64) -> f64 {
    if places == 0 {
        x.round()
    } else {
        let factor = 10f64.powi(places.clamp(-15, 15) as i32);
        (x * factor).round() / factor
    }
}

fn abs_signed<T>(arr: &ArrayRef) -> SaciResult<ArrayRef>
where
    T: ArrowPrimitiveType,
    T::Native: ArrowNativeTypeOp,
{
    let out = arr
        .as_primitive::<T>()
        .try_unary::<_, T, _>(|v| {
            if v.is_lt(T::Native::ZERO) {
                v.neg_checked()
            } else {
                Ok(v)
            }
        })
        .map_err(|e| SaciError::generic(format!("ABS overflow: {e}")))?;
    Ok(Arc::new(out.with_data_type(arr.data_type().clone())))
}

/// `ABS` without a detour through `f64`: exact for every integer and decimal.
fn abs_array(arr: &ArrayRef) -> SaciResult<ArrayRef> {
    use arrow_array::types::{Int8Type, Int16Type, Int32Type};
    match arr.data_type() {
        DataType::Null
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => Ok(arr.clone()),
        DataType::Int8 => abs_signed::<Int8Type>(arr),
        DataType::Int16 => abs_signed::<Int16Type>(arr),
        DataType::Int32 => abs_signed::<Int32Type>(arr),
        DataType::Int64 => abs_signed::<Int64Type>(arr),
        DataType::Decimal128(..) => abs_signed::<Decimal128Type>(arr),
        DataType::Float32 => Ok(Arc::new(
            arr.as_primitive::<Float32Type>()
                .unary::<_, Float32Type>(f32::abs),
        )),
        DataType::Float64 => Ok(Arc::new(
            arr.as_primitive::<Float64Type>()
                .unary::<_, Float64Type>(f64::abs),
        )),
        other => {
            let norm = normalize(other);
            if norm == *other {
                Err(SaciError::configuration(format!(
                    "ABS is not defined for {other}"
                )))
            } else {
                abs_array(&cast_array(arr, &norm)?)
            }
        }
    }
}

fn eval_coalesce(vals: &[Value], len: usize) -> SaciResult<Value> {
    let refs: Vec<&Value> = vals.iter().collect();
    let (n, scalar) = shape(&refs, len);
    let types: Vec<DataType> = vals.iter().map(|v| v.data_type().clone()).collect();
    let target = unify_types(&types)?;
    let Some((last, rest)) = vals.split_last() else {
        return Ok(Value::from_shape(
            new_null_array(&DataType::Null, n),
            scalar,
        ));
    };
    if target == DataType::Null {
        return Ok(Value::from_shape(
            new_null_array(&DataType::Null, n),
            scalar,
        ));
    }
    let mut acc = cast_array(&last.clone().into_array(n)?, &target)?;
    for prev in rest.iter().rev() {
        let prev = cast_array(&prev.clone().into_array(n)?, &target)?;
        let present = is_not_null(prev.as_ref())
            .map_err(|e| SaciError::generic(format!("COALESCE is_not_null: {e}")))?;
        acc = zip(&present, &prev, &acc)
            .map_err(|e| SaciError::generic(format!("COALESCE zip: {e}")))?;
    }
    Ok(Value::from_shape(acc, scalar))
}

fn eval_nullif(args: &[Expr], vals: &[Value], len: usize) -> SaciResult<Value> {
    if matches!(vals[0].data_type(), DataType::Null) {
        return Ok(vals[0].clone());
    }
    let (n, scalar) = shape(&[&vals[0], &vals[1]], len);
    let (l, r) = coerce_pair(
        vals[0].clone(),
        literal_of(&args[0]),
        vals[1].clone(),
        literal_of(&args[1]),
        PairKind::Compare,
    )?;
    let equal = as_bool_or_cast(&compare_values(BinaryOp::Eq, &l, &r)?.into_array(n)?)?;
    let lhs = vals[0].clone().into_array(n)?;
    let nulls = new_null_array(lhs.data_type(), n);
    let out =
        zip(&equal, &nulls, &lhs).map_err(|e| SaciError::generic(format!("NULLIF zip: {e}")))?;
    Ok(Value::from_shape(out, scalar))
}

/// Seconds-and-below truncation step, in milliseconds.
fn trunc_step(unit: &str) -> SaciResult<i64> {
    const UNITS: [(&[&str], i64); 5] = [
        (&["millisecond", "milliseconds", "ms"], 1),
        (&["second", "seconds", "s"], 1_000),
        (&["minute", "minutes", "min"], 60_000),
        (&["hour", "hours", "h"], 3_600_000),
        (&["day", "days", "d"], 86_400_000),
    ];
    UNITS
        .iter()
        .find(|(names, _)| names.iter().any(|n| unit.eq_ignore_ascii_case(n)))
        .map(|(_, step)| *step)
        .ok_or_else(|| {
            SaciError::configuration(format!(
                "DATE_TRUNC unsupported unit '{unit}' (expected second, minute, hour, or day)"
            ))
        })
}

fn eval_date_trunc(unit: &Value, ts: &Value, len: usize) -> SaciResult<Value> {
    let (n, scalar) = shape(&[unit, ts], len);
    let units = to_utf8_array(unit.array())?;
    let unit_col = StrCol::new(&units, unit.is_scalar());
    let ms = epoch_ms_array(ts.array())?;
    let ms_col = NumCol::<Int64Type>::new(&ms, ts.is_scalar());
    let zone = match ts.data_type() {
        DataType::Timestamp(_, Some(name)) => {
            let tz = name.parse::<Tz>().map_err(|e| {
                SaciError::configuration(format!("DATE_TRUNC time zone '{name}': {e}"))
            })?;
            Some((name.clone(), tz))
        }
        _ => None,
    };
    let mut out: Vec<Option<i64>> = Vec::with_capacity(n);
    let mut step_of: Option<(&str, i64)> = None;
    for i in 0..n {
        let (Some(u), Some(t)) = (unit_col.get(i), ms_col.get(i)) else {
            out.push(None);
            continue;
        };
        let step = match step_of {
            Some((prev, step)) if prev == u => step,
            _ => {
                let step = trunc_step(u)?;
                step_of = Some((u, step));
                step
            }
        };
        let local = zone.as_ref().and_then(|(_, tz)| trunc_local(t, step, *tz));
        let truncated = match local {
            Some(v) => v,
            None => t
                .checked_sub(t.rem_euclid(step))
                .ok_or_else(|| SaciError::generic("DATE_TRUNC result out of range"))?,
        };
        out.push(Some(truncated));
    }
    let out = TimestampMillisecondArray::from(out).with_timezone_opt(zone.map(|(name, _)| name));
    Ok(Value::from_shape(Arc::new(out), scalar))
}

/// Wall-clock milliseconds in `tz` of the instant `utc_ms`.
fn local_ms(utc_ms: i64, tz: Tz) -> Option<i64> {
    as_datetime_with_timezone::<TimestampMillisecondType>(utc_ms, tz)
        .map(|d| d.naive_local().and_utc().timestamp_millis())
}

/// Truncates `utc_ms` to `step` in the wall time of `tz` and maps the result
/// back to UTC, taking the earlier instant when the local time occurs twice.
/// `None` when the truncated local time does not exist (a DST gap) or is out
/// of range; the caller then truncates in UTC.
fn trunc_local(utc_ms: i64, step: i64, tz: Tz) -> Option<i64> {
    const DAY_MS: i64 = 86_400_000;
    let local = local_ms(utc_ms, tz)?;
    let target = local.checked_sub(local.rem_euclid(step))?;
    // Zone offsets a day either side cover any single transition near
    // `target`; a candidate is valid when it reads back as `target`.
    [target.checked_sub(DAY_MS)?, target.checked_add(DAY_MS)?]
        .into_iter()
        .filter_map(|probe| {
            let offset = local_ms(probe, tz)? - probe;
            let candidate = target.checked_sub(offset)?;
            (local_ms(candidate, tz)? == target).then_some(candidate)
        })
        .min()
}

fn eval_call(func: ScalarFunc, args: &[Expr], batch: &RecordBatch) -> SaciResult<Value> {
    func.check_arity(args.len())?;
    let len = batch.num_rows();
    let mut vals = Vec::with_capacity(args.len());
    for arg in args {
        vals.push(arg.eval(batch)?);
    }
    match func {
        ScalarFunc::Lower => str_unary(&vals[0], len, |s, buf| {
            if s.is_ascii() {
                buf.push_str(s);
                buf.make_ascii_lowercase();
            } else {
                buf.push_str(&s.to_lowercase());
            }
        }),
        ScalarFunc::Upper => str_unary(&vals[0], len, |s, buf| {
            if s.is_ascii() {
                buf.push_str(s);
                buf.make_ascii_uppercase();
            } else {
                buf.push_str(&s.to_uppercase());
            }
        }),
        ScalarFunc::Trim => str_unary(&vals[0], len, |s, buf| buf.push_str(s.trim())),
        ScalarFunc::Length => {
            let (n, scalar) = shape(&[&vals[0]], len);
            let text = to_utf8_array(vals[0].array())?;
            let col = StrCol::new(&text, vals[0].is_scalar());
            let out: Int64Array = (0..n)
                .map(|i| col.get(i).map(|s| s.chars().count() as i64))
                .collect();
            Ok(Value::from_shape(Arc::new(out), scalar))
        }
        ScalarFunc::Substring => eval_substring(&vals, len),
        ScalarFunc::Concat => {
            let refs: Vec<&Value> = vals.iter().collect();
            eval_concat(&refs, len, true)
        }
        ScalarFunc::Replace => eval_replace(&vals, len),
        ScalarFunc::Contains => str_predicate(&vals[0], &vals[1], len, |s, p| s.contains(p)),
        ScalarFunc::StartsWith => str_predicate(&vals[0], &vals[1], len, |s, p| s.starts_with(p)),
        ScalarFunc::EndsWith => str_predicate(&vals[0], &vals[1], len, |s, p| s.ends_with(p)),
        ScalarFunc::RegexpLike => eval_pattern(
            &vals[0],
            &vals[1],
            vals.get(2),
            PatternKind::Regex,
            RegexFlags::default(),
            false,
            len,
        ),
        ScalarFunc::Abs => vals[0].map(abs_array),
        ScalarFunc::Ceil => unary_f64(&vals[0], f64::ceil),
        ScalarFunc::Floor => unary_f64(&vals[0], f64::floor),
        ScalarFunc::Sqrt => unary_f64(&vals[0], f64::sqrt),
        ScalarFunc::Round => {
            let refs: Vec<&Value> = vals.iter().collect();
            let (n, scalar) = shape(&refs, len);
            let xs = cast_array(vals[0].array(), &DataType::Float64)?;
            let x_col = NumCol::<Float64Type>::new(&xs, vals[0].is_scalar());
            let places = vals
                .get(1)
                .map(|v| cast_array(v.array(), &DataType::Int64))
                .transpose()?;
            let place_col = places
                .as_ref()
                .zip(vals.get(1))
                .map(|(a, v)| NumCol::<Int64Type>::new(a, v.is_scalar()));
            let out: Float64Array = (0..n)
                .map(|i| {
                    let x = x_col.get(i)?;
                    let p = match &place_col {
                        None => 0,
                        Some(col) => col.get(i)?,
                    };
                    Some(round_to(x, p))
                })
                .collect();
            Ok(Value::from_shape(Arc::new(out), scalar))
        }
        ScalarFunc::Power => {
            let (n, scalar) = shape(&[&vals[0], &vals[1]], len);
            let base = cast_array(vals[0].array(), &DataType::Float64)?;
            let exp = cast_array(vals[1].array(), &DataType::Float64)?;
            let b_col = NumCol::<Float64Type>::new(&base, vals[0].is_scalar());
            let e_col = NumCol::<Float64Type>::new(&exp, vals[1].is_scalar());
            let out: Float64Array = (0..n)
                .map(|i| Some(b_col.get(i)?.powf(e_col.get(i)?)))
                .collect();
            Ok(Value::from_shape(Arc::new(out), scalar))
        }
        ScalarFunc::Coalesce | ScalarFunc::IfNull => eval_coalesce(&vals, len),
        ScalarFunc::NullIf => eval_nullif(args, &vals, len),
        ScalarFunc::EpochMs => vals[0].map(epoch_ms_array),
        ScalarFunc::DateTrunc => eval_date_trunc(&vals[0], &vals[1], len),
    }
}

// ---------------------------------------------------------------------------
// LIKE and regular expressions
// ---------------------------------------------------------------------------

/// Which regex flags apply to a match.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
struct RegexFlags {
    case_insensitive: bool,
    multi_line: bool,
    dot_all: bool,
}

impl RegexFlags {
    /// These flags adjusted by a `REGEXP_LIKE` flags string: `i` ignores case,
    /// `c` respects it, `m` is multi-line, `s` lets `.` match a newline.
    fn with_flags(mut self, flags: &str) -> SaciResult<Self> {
        for flag in flags.chars() {
            match flag {
                'i' => self.case_insensitive = true,
                'c' => self.case_insensitive = false,
                'm' => self.multi_line = true,
                's' => self.dot_all = true,
                other => {
                    return Err(SaciError::configuration(format!(
                        "REGEXP_LIKE: unsupported flag '{other}' (expected i, c, m or s)"
                    )));
                }
            }
        }
        Ok(self)
    }
}

thread_local! {
    static REGEX_CACHE: RefCell<HashMap<RegexFlags, HashMap<String, regex::Regex>>> =
        RefCell::new(HashMap::new());
}

/// Compiles `pattern` under `flags`, reusing a compiled copy from a bounded
/// per-thread cache; a hit allocates nothing.
fn compile_regex_cached(pattern: &str, flags: RegexFlags) -> SaciResult<regex::Regex> {
    REGEX_CACHE.with(|cell| {
        let mut cache = cell.borrow_mut();
        if let Some(re) = cache.get(&flags).and_then(|m| m.get(pattern)) {
            return Ok(re.clone());
        }
        let compiled = regex::RegexBuilder::new(pattern)
            .case_insensitive(flags.case_insensitive)
            .multi_line(flags.multi_line)
            .dot_matches_new_line(flags.dot_all)
            .build()
            .map_err(|e| SaciError::configuration(format!("invalid regex '{pattern}': {e}")))?;
        if cache.values().map(HashMap::len).sum::<usize>() >= 64 {
            cache.clear();
        }
        cache
            .entry(flags)
            .or_default()
            .insert(pattern.to_string(), compiled.clone());
        Ok(compiled)
    })
}

/// The regex equivalent of a SQL `LIKE` pattern: `%` is any run, `_` any one
/// character, everything else literal (there is no escape character).
fn like_to_regex(pattern: &str) -> String {
    let mut out = String::with_capacity(pattern.len() + 12);
    out.push_str("(?s)\\A");
    let mut buf = [0u8; 4];
    for c in pattern.chars() {
        match c {
            '%' => out.push_str(".*"),
            '_' => out.push('.'),
            c if c.is_alphanumeric() || c == ' ' => out.push(c),
            c => out.push_str(&regex::escape(c.encode_utf8(&mut buf))),
        }
    }
    out.push_str("\\z");
    out
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PatternKind {
    Like,
    Regex,
}

/// `LIKE`, `ILIKE`, the `~` family and `REGEXP_LIKE`: match each row's text
/// against its pattern (and flags, for `REGEXP_LIKE`). A scalar pattern
/// compiles once; a pattern repeated in consecutive rows compiles once.
fn eval_pattern(
    text: &Value,
    pattern: &Value,
    flags: Option<&Value>,
    kind: PatternKind,
    base: RegexFlags,
    negated: bool,
    len: usize,
) -> SaciResult<Value> {
    let mut all = vec![text, pattern];
    all.extend(flags);
    let (n, scalar) = shape(&all, len);
    let t = to_utf8_array(text.array())?;
    let p = to_utf8_array(pattern.array())?;
    let f = flags.map(|v| to_utf8_array(v.array())).transpose()?;
    let text_col = StrCol::new(&t, text.is_scalar());
    let pattern_col = StrCol::new(&p, pattern.is_scalar());
    let flag_col = f
        .as_ref()
        .zip(flags)
        .map(|(a, v)| StrCol::new(a, v.is_scalar()));

    let mut current: Option<(String, RegexFlags, regex::Regex)> = None;
    let mut out: Vec<Option<bool>> = Vec::with_capacity(n);
    for i in 0..n {
        let (Some(s), Some(pat)) = (text_col.get(i), pattern_col.get(i)) else {
            out.push(None);
            continue;
        };
        let row_flags = match &flag_col {
            None => base,
            Some(col) => match col.get(i) {
                Some(spec) => base.with_flags(spec)?,
                None => {
                    out.push(None);
                    continue;
                }
            },
        };
        let hit = matches!(&current, Some((cp, cf, _)) if cp == pat && *cf == row_flags);
        if !hit {
            let compiled = match kind {
                PatternKind::Like => compile_regex_cached(&like_to_regex(pat), row_flags)?,
                PatternKind::Regex => compile_regex_cached(pat, row_flags)?,
            };
            current = Some((pat.to_owned(), row_flags, compiled));
        }
        let matched = current.as_ref().is_some_and(|(_, _, re)| re.is_match(s));
        out.push(Some(matched != negated));
    }
    Ok(Value::from_shape(Arc::new(BooleanArray::from(out)), scalar))
}

fn epoch_ms_array(arr: &ArrayRef) -> SaciResult<ArrayRef> {
    use arrow_array::types::Date32Type;
    let len = arr.len();
    match arr.data_type() {
        DataType::Null => Ok(new_null_array(&DataType::Int64, len)),
        DataType::Int64 | DataType::Timestamp(_, _) => Ok(Arc::new(super::time::to_ms_array(arr)?)),
        DataType::Date32 => {
            let a = arr.as_primitive::<Date32Type>();
            let out: Int64Array = a
                .iter()
                .map(|v| v.map(|d| i64::from(d) * 86_400_000))
                .collect();
            Ok(Arc::new(out))
        }
        DataType::Int32
        | DataType::Int16
        | DataType::Int8
        | DataType::UInt32
        | DataType::UInt16
        | DataType::UInt8
        | DataType::UInt64
        | DataType::Float64
        | DataType::Float32 => cast_array(arr, &DataType::Int64),
        DataType::Utf8 | DataType::LargeUtf8 => {
            let ts = cast_array(arr, &DataType::Timestamp(TimeUnit::Millisecond, None))?;
            Ok(Arc::new(super::time::to_ms_array(&ts)?))
        }
        other => Err(SaciError::configuration(format!(
            "EPOCH_MS cannot convert {other:?}"
        ))),
    }
}

/// Evaluates `CAST` target datatype names inside expressions and SQL.
pub(crate) fn parse_sql_type(name: &str) -> SaciResult<DataType> {
    match name.to_ascii_uppercase().as_str() {
        "BOOL" | "BOOLEAN" => Ok(DataType::Boolean),
        "TINYINT" | "INT8" => Ok(DataType::Int8),
        "SMALLINT" | "INT16" => Ok(DataType::Int16),
        "INT" | "INTEGER" | "INT32" => Ok(DataType::Int32),
        "BIGINT" | "INT64" => Ok(DataType::Int64),
        "UTINYINT" | "UINT8" => Ok(DataType::UInt8),
        "USMALLINT" | "UINT16" => Ok(DataType::UInt16),
        "UINT" | "UINT32" => Ok(DataType::UInt32),
        "UBIGINT" | "UINT64" => Ok(DataType::UInt64),
        "FLOAT" | "FLOAT32" | "REAL" => Ok(DataType::Float32),
        "DOUBLE" | "FLOAT64" => Ok(DataType::Float64),
        "TEXT" | "STRING" | "VARCHAR" | "UTF8" => Ok(DataType::Utf8),
        "DATE" | "DATE32" => Ok(DataType::Date32),
        "TIMESTAMP" | "TIMESTAMP_MS" => Ok(DataType::Timestamp(TimeUnit::Millisecond, None)),
        _ => Err(SaciError::configuration(format!(
            "unsupported SQL cast target type '{name}'"
        ))),
    }
}

// ---------------------------------------------------------------------------
// Tokenizer & recursive-descent expression parser
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Token {
    Ident(String),
    QuotedIdent(String),
    String(String),
    Int(u64),
    Float(f64),
    Plus,
    Minus,
    Star,
    Slash,
    Percent,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Tilde,
    TildeStar,
    BangTilde,
    BangTildeStar,
    Concat,
    DoubleColon,
    LParen,
    RParen,
    Comma,
    Dot,
}

impl fmt::Display for Token {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Ident(s) | Self::QuotedIdent(s) => f.write_str(s),
            Self::String(s) => write!(f, "'{s}'"),
            Self::Int(v) => write!(f, "{v}"),
            Self::Float(v) => write!(f, "{v}"),
            Self::Plus => f.write_str("+"),
            Self::Minus => f.write_str("-"),
            Self::Star => f.write_str("*"),
            Self::Slash => f.write_str("/"),
            Self::Percent => f.write_str("%"),
            Self::Eq => f.write_str("="),
            Self::Ne => f.write_str("!="),
            Self::Lt => f.write_str("<"),
            Self::Le => f.write_str("<="),
            Self::Gt => f.write_str(">"),
            Self::Ge => f.write_str(">="),
            Self::Tilde => f.write_str("~"),
            Self::TildeStar => f.write_str("~*"),
            Self::BangTilde => f.write_str("!~"),
            Self::BangTildeStar => f.write_str("!~*"),
            Self::Concat => f.write_str("||"),
            Self::DoubleColon => f.write_str("::"),
            Self::LParen => f.write_str("("),
            Self::RParen => f.write_str(")"),
            Self::Comma => f.write_str(","),
            Self::Dot => f.write_str("."),
        }
    }
}

pub(crate) fn tokenize(input: &str) -> SaciResult<Vec<Token>> {
    let chars: Vec<char> = input.chars().collect();
    let mut i = 0;
    let mut tokens = Vec::new();

    while i < chars.len() {
        let c = chars[i];
        if c.is_whitespace() {
            i += 1;
            continue;
        }
        // Single-line SQL comments `-- ...`
        if c == '-' && i + 1 < chars.len() && chars[i + 1] == '-' {
            while i < chars.len() && chars[i] != '\n' {
                i += 1;
            }
            continue;
        }
        // A `.` followed by a digit starts a number (`.5`), unless it follows
        // an identifier (`t.5` is a qualifier and a dot).
        let leading_dot = c == '.'
            && chars.get(i + 1).is_some_and(char::is_ascii_digit)
            && !matches!(tokens.last(), Some(Token::Ident(_) | Token::QuotedIdent(_)));
        match c {
            c if c.is_ascii_digit() || leading_dot => {
                let start = i;
                let mut is_float = false;
                while i < chars.len() && (chars[i].is_ascii_digit() || chars[i] == '_') {
                    i += 1;
                }
                if i < chars.len()
                    && chars[i] == '.'
                    && i + 1 < chars.len()
                    && chars[i + 1].is_ascii_digit()
                {
                    is_float = true;
                    i += 1;
                    while i < chars.len() && (chars[i].is_ascii_digit() || chars[i] == '_') {
                        i += 1;
                    }
                }
                if i < chars.len() && (chars[i] == 'e' || chars[i] == 'E') {
                    is_float = true;
                    i += 1;
                    if i < chars.len() && (chars[i] == '+' || chars[i] == '-') {
                        i += 1;
                    }
                    while i < chars.len() && chars[i].is_ascii_digit() {
                        i += 1;
                    }
                }
                let raw: String = chars[start..i].iter().filter(|ch| **ch != '_').collect();
                if is_float {
                    let v: f64 = raw.parse().map_err(|_| {
                        SaciError::configuration(format!("invalid float literal '{raw}'"))
                    })?;
                    tokens.push(Token::Float(v));
                } else {
                    let v: u64 = raw.parse().map_err(|_| {
                        SaciError::configuration(format!("invalid integer literal '{raw}'"))
                    })?;
                    tokens.push(Token::Int(v));
                }
            }
            '+' => {
                tokens.push(Token::Plus);
                i += 1;
            }
            '-' => {
                tokens.push(Token::Minus);
                i += 1;
            }
            '*' => {
                tokens.push(Token::Star);
                i += 1;
            }
            '/' => {
                tokens.push(Token::Slash);
                i += 1;
            }
            '%' => {
                tokens.push(Token::Percent);
                i += 1;
            }
            '(' => {
                tokens.push(Token::LParen);
                i += 1;
            }
            ')' => {
                tokens.push(Token::RParen);
                i += 1;
            }
            ',' => {
                tokens.push(Token::Comma);
                i += 1;
            }
            '.' => {
                tokens.push(Token::Dot);
                i += 1;
            }
            ';' => {
                i += 1;
            }
            '=' => {
                if i + 1 < chars.len() && chars[i + 1] == '=' {
                    i += 2;
                } else {
                    i += 1;
                }
                tokens.push(Token::Eq);
            }
            '!' => {
                if i + 1 < chars.len() && chars[i + 1] == '=' {
                    tokens.push(Token::Ne);
                    i += 2;
                } else if i + 1 < chars.len() && chars[i + 1] == '~' {
                    if i + 2 < chars.len() && chars[i + 2] == '*' {
                        tokens.push(Token::BangTildeStar);
                        i += 3;
                    } else {
                        tokens.push(Token::BangTilde);
                        i += 2;
                    }
                } else {
                    return Err(SaciError::configuration(format!(
                        "unexpected character '!' at position {i}"
                    )));
                }
            }
            '~' => {
                if i + 1 < chars.len() && chars[i + 1] == '*' {
                    tokens.push(Token::TildeStar);
                    i += 2;
                } else {
                    tokens.push(Token::Tilde);
                    i += 1;
                }
            }
            '<' => {
                if i + 1 < chars.len() && chars[i + 1] == '=' {
                    tokens.push(Token::Le);
                    i += 2;
                } else if i + 1 < chars.len() && chars[i + 1] == '>' {
                    tokens.push(Token::Ne);
                    i += 2;
                } else {
                    tokens.push(Token::Lt);
                    i += 1;
                }
            }
            '>' => {
                if i + 1 < chars.len() && chars[i + 1] == '=' {
                    tokens.push(Token::Ge);
                    i += 2;
                } else {
                    tokens.push(Token::Gt);
                    i += 1;
                }
            }
            '|' => {
                if i + 1 < chars.len() && chars[i + 1] == '|' {
                    tokens.push(Token::Concat);
                    i += 2;
                } else {
                    return Err(SaciError::configuration(
                        "unexpected '|' (did you mean '||')",
                    ));
                }
            }
            ':' => {
                if i + 1 < chars.len() && chars[i + 1] == ':' {
                    tokens.push(Token::DoubleColon);
                    i += 2;
                } else {
                    return Err(SaciError::configuration(
                        "unexpected ':' (did you mean '::')",
                    ));
                }
            }
            '\'' => {
                i += 1;
                let mut s = String::new();
                let mut closed = false;
                while i < chars.len() {
                    if chars[i] == '\'' {
                        if i + 1 < chars.len() && chars[i + 1] == '\'' {
                            s.push('\'');
                            i += 2;
                        } else {
                            i += 1;
                            closed = true;
                            break;
                        }
                    } else {
                        s.push(chars[i]);
                        i += 1;
                    }
                }
                if !closed {
                    return Err(SaciError::configuration("unterminated string literal"));
                }
                tokens.push(Token::String(s));
            }
            '"' | '`' => {
                let quote = c;
                i += 1;
                let mut s = String::new();
                let mut closed = false;
                while i < chars.len() {
                    if chars[i] == quote {
                        // A doubled quote is an escaped quote, as `''` is in
                        // a string literal.
                        if chars.get(i + 1) == Some(&quote) {
                            s.push(quote);
                            i += 2;
                            continue;
                        }
                        i += 1;
                        closed = true;
                        break;
                    }
                    s.push(chars[i]);
                    i += 1;
                }
                if !closed {
                    return Err(SaciError::configuration("unterminated quoted identifier"));
                }
                tokens.push(Token::QuotedIdent(s));
            }
            c if c.is_ascii_alphabetic() || c == '_' => {
                let start = i;
                while i < chars.len() && (chars[i].is_ascii_alphanumeric() || chars[i] == '_') {
                    i += 1;
                }
                let ident: String = chars[start..i].iter().collect();
                tokens.push(Token::Ident(ident));
            }
            other => {
                return Err(SaciError::configuration(format!(
                    "unexpected character '{other}' in expression"
                )));
            }
        }
    }

    Ok(tokens)
}

/// The aggregate function `name` names, if it names one. `APPROX_PERCENTILE`
/// and `STRING_AGG` carry placeholder payloads until their arguments parse.
fn aggregate_op(name: &str) -> Option<AggregateOp> {
    Some(match name.to_ascii_uppercase().as_str() {
        "COUNT" => AggregateOp::Count,
        "SUM" => AggregateOp::Sum,
        "MIN" => AggregateOp::Min,
        "MAX" => AggregateOp::Max,
        "AVG" | "MEAN" => AggregateOp::Mean,
        "VAR" | "VARIANCE" => AggregateOp::Variance,
        "STDDEV" | "STD" => AggregateOp::StdDev,
        "FIRST" => AggregateOp::First,
        "LAST" => AggregateOp::Last,
        "LIST_AGG" | "ARRAY_AGG" => AggregateOp::ListAgg,
        "APPROX_PERCENTILE" => AggregateOp::ApproxPercentile(0.5),
        "STRING_AGG" => AggregateOp::StringAgg {
            separator: ",".to_string(),
        },
        _ => return None,
    })
}

pub(crate) struct ExprParser<'a> {
    tokens: &'a [Token],
    pos: usize,
    /// Parser recursion: incremented in `parse_expr`, the one entry point
    /// parentheses, call arguments, `IN` lists, `CASE` parts, `CAST` and
    /// aggregate arguments all re-enter. Capped at [`MAX_PARSE_NESTING`].
    depth: usize,
    /// Height of the expression most recently built, capped at
    /// [`MAX_EXPR_DEPTH`]: the bound on the recursion `Clone`, `Drop` and the
    /// evaluator need.
    height: usize,
    aggregates: bool,
}

impl<'a> ExprParser<'a> {
    /// A parser that refuses aggregate calls.
    pub(crate) fn new(tokens: &'a [Token]) -> Self {
        Self {
            tokens,
            pos: 0,
            depth: 0,
            height: 0,
            aggregates: false,
        }
    }

    /// Allows or refuses aggregate calls.
    pub(crate) fn set_aggregates(&mut self, allowed: bool) {
        self.aggregates = allowed;
    }

    pub(crate) fn is_eof(&self) -> bool {
        self.pos >= self.tokens.len()
    }

    pub(crate) fn pos(&self) -> usize {
        self.pos
    }

    pub(crate) fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }

    pub(crate) fn peek_display(&self) -> String {
        self.peek()
            .map_or_else(|| "EOF".to_string(), ToString::to_string)
    }

    pub(crate) fn peek_keyword(&self, kw: &str) -> bool {
        matches!(self.peek(), Some(Token::Ident(s)) if s.eq_ignore_ascii_case(kw))
    }

    pub(crate) fn eat_keyword(&mut self, kw: &str) -> bool {
        if self.peek_keyword(kw) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    pub(crate) fn expect_keyword(&mut self, kw: &str) -> SaciResult<()> {
        if self.eat_keyword(kw) {
            Ok(())
        } else {
            Err(SaciError::configuration(format!(
                "expected keyword '{kw}', found '{}'",
                self.peek_display()
            )))
        }
    }

    pub(crate) fn eat(&mut self, expected: &Token) -> bool {
        if self.peek() == Some(expected) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    pub(crate) fn expect(&mut self, expected: &Token) -> SaciResult<()> {
        if self.eat(expected) {
            Ok(())
        } else {
            Err(SaciError::configuration(format!(
                "expected '{expected}', found '{}'",
                self.peek_display()
            )))
        }
    }

    /// A leaf expression was just built.
    fn leaf(&mut self) {
        self.height = 1;
    }

    /// A node over children of at most `child_height` was just built.
    fn node(&mut self, child_height: usize) -> SaciResult<()> {
        let height = child_height + 1;
        if height > MAX_EXPR_DEPTH {
            return Err(nested_too_deep());
        }
        self.height = height;
        Ok(())
    }

    /// `left op right`, where `right` was just parsed and `left_height` is the
    /// height `left` had.
    fn binary(
        &mut self,
        left: Expr,
        left_height: usize,
        op: BinaryOp,
        right: Expr,
    ) -> SaciResult<Expr> {
        self.node(left_height.max(self.height))?;
        Ok(Expr::binary(left, op, right))
    }

    pub(crate) fn parse_expr(&mut self) -> SaciResult<Expr> {
        self.depth += 1;
        if self.depth > MAX_PARSE_NESTING {
            return Err(SaciError::configuration(format!(
                "expression nests parentheses, calls or CASE more than {MAX_PARSE_NESTING} levels deep"
            )));
        }
        let expr = self.parse_or();
        self.depth -= 1;
        expr
    }

    fn parse_or(&mut self) -> SaciResult<Expr> {
        let mut left = self.parse_and()?;
        while self.eat_keyword("OR") {
            let lh = self.height;
            let right = self.parse_and()?;
            left = self.binary(left, lh, BinaryOp::Or, right)?;
        }
        Ok(left)
    }

    fn parse_and(&mut self) -> SaciResult<Expr> {
        let mut left = self.parse_not()?;
        while self.eat_keyword("AND") {
            let lh = self.height;
            let right = self.parse_not()?;
            left = self.binary(left, lh, BinaryOp::And, right)?;
        }
        Ok(left)
    }

    fn parse_not(&mut self) -> SaciResult<Expr> {
        let mut nots = 0usize;
        while self.eat_keyword("NOT") {
            nots += 1;
        }
        let mut expr = self.parse_comparison()?;
        for _ in 0..nots {
            self.node(self.height)?;
            expr = Expr::Unary {
                op: UnaryOp::Not,
                expr: Box::new(expr),
            };
        }
        Ok(expr)
    }

    fn comparison_op(&self) -> Option<BinaryOp> {
        Some(match self.peek()? {
            Token::Eq => BinaryOp::Eq,
            Token::Ne => BinaryOp::Ne,
            Token::Lt => BinaryOp::Lt,
            Token::Le => BinaryOp::Le,
            Token::Gt => BinaryOp::Gt,
            Token::Ge => BinaryOp::Ge,
            Token::Tilde => BinaryOp::RegexMatch,
            Token::TildeStar => BinaryOp::RegexIMatch,
            Token::BangTilde => BinaryOp::NotRegexMatch,
            Token::BangTildeStar => BinaryOp::NotRegexIMatch,
            _ => return None,
        })
    }

    fn parse_comparison(&mut self) -> SaciResult<Expr> {
        let mut left = self.parse_concat()?;
        loop {
            let lh = self.height;
            match self.comparison_suffix(left, lh)? {
                Ok(extended) => left = extended,
                Err(done) => return Ok(done),
            }
        }
    }

    /// One comparison-level suffix after `left`; `Err(left)` hands `left` back
    /// when none follows.
    fn comparison_suffix(&mut self, left: Expr, lh: usize) -> SaciResult<Result<Expr, Expr>> {
        if let Some(op) = self.comparison_op() {
            self.pos += 1;
            return self.parse_rhs(left, lh, op).map(Ok);
        }
        if self.eat_keyword("IS") {
            return self.parse_is(left, lh).map(Ok);
        }
        let saved = self.pos;
        let negated = self.eat_keyword("NOT");
        let parsed = if self.eat_keyword("IN") {
            self.parse_in_list(left, lh, negated)
        } else if self.eat_keyword("BETWEEN") {
            self.parse_between(left, lh, negated)
        } else if self.eat_keyword("LIKE") {
            let op = if negated {
                BinaryOp::NotLike
            } else {
                BinaryOp::Like
            };
            self.parse_rhs(left, lh, op)
        } else if self.eat_keyword("ILIKE") {
            let op = if negated {
                BinaryOp::NotILike
            } else {
                BinaryOp::ILike
            };
            self.parse_rhs(left, lh, op)
        } else {
            self.pos = saved;
            return Ok(Err(left));
        };
        parsed.map(Ok)
    }

    /// `left op <concat-level operand>`.
    fn parse_rhs(&mut self, left: Expr, lh: usize, op: BinaryOp) -> SaciResult<Expr> {
        let right = self.parse_concat()?;
        self.binary(left, lh, op, right)
    }

    /// The rest of `left IS [NOT] NULL` / `left IS [NOT] DISTINCT FROM right`.
    fn parse_is(&mut self, left: Expr, lh: usize) -> SaciResult<Expr> {
        let negated = self.eat_keyword("NOT");
        if self.eat_keyword("NULL") {
            self.node(lh)?;
            return Ok(Expr::Unary {
                op: if negated {
                    UnaryOp::IsNotNull
                } else {
                    UnaryOp::IsNull
                },
                expr: Box::new(left),
            });
        }
        if self.eat_keyword("DISTINCT") {
            self.expect_keyword("FROM")?;
            let op = if negated {
                BinaryOp::IsNotDistinctFrom
            } else {
                BinaryOp::IsDistinctFrom
            };
            return self.parse_rhs(left, lh, op);
        }
        Err(SaciError::configuration(format!(
            "expected NULL or DISTINCT FROM after IS, found '{}'",
            self.peek_display()
        )))
    }

    fn parse_in_list(&mut self, expr: Expr, expr_height: usize, negated: bool) -> SaciResult<Expr> {
        self.expect(&Token::LParen)?;
        let mut tallest = expr_height;
        let mut list = Vec::new();
        if !self.eat(&Token::RParen) {
            loop {
                list.push(self.parse_expr()?);
                tallest = tallest.max(self.height);
                if self.eat(&Token::Comma) {
                    continue;
                }
                self.expect(&Token::RParen)?;
                break;
            }
        }
        self.node(tallest)?;
        Ok(Expr::InList {
            expr: Box::new(expr),
            list,
            negated,
        })
    }

    fn parse_between(&mut self, expr: Expr, expr_height: usize, negated: bool) -> SaciResult<Expr> {
        let low = self.parse_concat()?;
        let low_height = self.height;
        self.expect_keyword("AND")?;
        let high = self.parse_concat()?;
        self.node(expr_height.max(low_height).max(self.height))?;
        Ok(Expr::Between {
            expr: Box::new(expr),
            low: Box::new(low),
            high: Box::new(high),
            negated,
        })
    }

    fn parse_concat(&mut self) -> SaciResult<Expr> {
        let mut left = self.parse_add()?;
        while self.eat(&Token::Concat) {
            let lh = self.height;
            let right = self.parse_add()?;
            left = self.binary(left, lh, BinaryOp::Concat, right)?;
        }
        Ok(left)
    }

    fn parse_add(&mut self) -> SaciResult<Expr> {
        let mut left = self.parse_mul()?;
        loop {
            let lh = self.height;
            let op = if self.eat(&Token::Plus) {
                BinaryOp::Add
            } else if self.eat(&Token::Minus) {
                BinaryOp::Sub
            } else {
                break;
            };
            let right = self.parse_mul()?;
            left = self.binary(left, lh, op, right)?;
        }
        Ok(left)
    }

    fn parse_mul(&mut self) -> SaciResult<Expr> {
        let mut left = self.parse_unary()?;
        loop {
            let lh = self.height;
            let op = if self.eat(&Token::Star) {
                BinaryOp::Mul
            } else if self.eat(&Token::Slash) {
                BinaryOp::Div
            } else if self.eat(&Token::Percent) {
                BinaryOp::Mod
            } else {
                break;
            };
            let right = self.parse_unary()?;
            left = self.binary(left, lh, op, right)?;
        }
        Ok(left)
    }

    fn parse_unary(&mut self) -> SaciResult<Expr> {
        // A run of signs is a loop, not recursion. A `-` directly before a
        // numeric literal folds into the literal, so `i64::MIN` is writable.
        let mut negations = 0usize;
        let mut last_was_minus = false;
        loop {
            if self.eat(&Token::Minus) {
                negations += 1;
                last_was_minus = true;
            } else if self.eat(&Token::Plus) {
                last_was_minus = false;
            } else {
                break;
            }
        }
        let mut expr = match self.peek() {
            Some(&Token::Int(v)) if last_was_minus => {
                self.pos += 1;
                negations -= 1;
                let value = 0i64.checked_sub_unsigned(v).ok_or_else(|| {
                    SaciError::configuration(format!(
                        "integer literal -{v} is out of range for a 64-bit integer"
                    ))
                })?;
                self.leaf();
                self.parse_postfix(Expr::Literal(ScalarValue::Int64(value)))?
            }
            Some(&Token::Float(v)) if last_was_minus => {
                self.pos += 1;
                negations -= 1;
                self.leaf();
                self.parse_postfix(Expr::Literal(ScalarValue::Float64(-v)))?
            }
            _ => {
                let primary = self.parse_primary()?;
                self.parse_postfix(primary)?
            }
        };
        for _ in 0..negations {
            self.node(self.height)?;
            expr = Expr::Unary {
                op: UnaryOp::Neg,
                expr: Box::new(expr),
            };
        }
        Ok(expr)
    }

    fn parse_postfix(&mut self, mut expr: Expr) -> SaciResult<Expr> {
        while self.eat(&Token::DoubleColon) {
            let dt = self.parse_type_name()?;
            self.node(self.height)?;
            expr = Expr::Cast {
                expr: Box::new(expr),
                data_type: dt,
            };
        }
        Ok(expr)
    }

    pub(crate) fn parse_type_name(&mut self) -> SaciResult<DataType> {
        match self.peek().cloned() {
            Some(Token::Ident(name)) => {
                self.pos += 1;
                parse_sql_type(&name)
            }
            _ => Err(SaciError::configuration(format!(
                "expected type name, found '{}'",
                self.peek_display()
            ))),
        }
    }

    // The parse functions below stay small and keep the cold paths in their own
    // functions: they are the recursion cycle, so every local in them costs
    // stack at each nesting level.
    fn parse_primary(&mut self) -> SaciResult<Expr> {
        match self.peek() {
            Some(Token::LParen) => self.parse_paren(),
            Some(Token::Ident(_)) => self.parse_word(),
            _ => self.parse_literal_or_quoted(),
        }
    }

    fn parse_paren(&mut self) -> SaciResult<Expr> {
        self.pos += 1;
        let expr = self.parse_expr()?;
        self.expect(&Token::RParen)?;
        self.node(self.height)?;
        Ok(expr)
    }

    fn parse_literal_or_quoted(&mut self) -> SaciResult<Expr> {
        match self.peek().cloned() {
            Some(Token::Int(v)) => {
                self.pos += 1;
                let value = i64::try_from(v).map_err(|_| {
                    SaciError::configuration(format!(
                        "integer literal {v} is out of range for a 64-bit integer"
                    ))
                })?;
                self.leaf();
                Ok(Expr::Literal(ScalarValue::Int64(value)))
            }
            Some(Token::Float(v)) => {
                self.pos += 1;
                self.leaf();
                Ok(Expr::Literal(ScalarValue::Float64(v)))
            }
            Some(Token::String(s)) => {
                self.pos += 1;
                self.leaf();
                Ok(Expr::Literal(ScalarValue::Utf8(s)))
            }
            Some(Token::QuotedIdent(name)) => {
                self.pos += 1;
                self.leaf();
                self.parse_qualified(name)
            }
            _ => Err(SaciError::configuration(format!(
                "unexpected token '{}' in expression",
                self.peek_display()
            ))),
        }
    }

    /// A column named `first`, or `first.second` when a `.` follows.
    fn parse_qualified(&mut self, first: String) -> SaciResult<Expr> {
        if self.eat(&Token::Dot) {
            let col = self.expect_ident_name()?;
            Ok(Expr::Column(format!("{first}.{col}")))
        } else {
            Ok(Expr::Column(first))
        }
    }

    fn parse_word(&mut self) -> SaciResult<Expr> {
        let Some(Token::Ident(word)) = self.peek().cloned() else {
            return self.parse_literal_or_quoted();
        };
        let literal = if word.eq_ignore_ascii_case("NULL") {
            Some(ScalarValue::Null)
        } else if word.eq_ignore_ascii_case("TRUE") {
            Some(ScalarValue::Bool(true))
        } else if word.eq_ignore_ascii_case("FALSE") {
            Some(ScalarValue::Bool(false))
        } else {
            None
        };
        if let Some(value) = literal {
            self.pos += 1;
            self.leaf();
            return Ok(Expr::Literal(value));
        }
        if word.eq_ignore_ascii_case("CASE") {
            self.pos += 1;
            return self.parse_case();
        }
        if word.eq_ignore_ascii_case("CAST")
            && matches!(self.tokens.get(self.pos + 1), Some(Token::LParen))
        {
            self.pos += 2;
            return self.parse_cast();
        }
        self.pos += 1;
        if self.eat(&Token::LParen) {
            return self.parse_call(&word);
        }
        self.leaf();
        self.parse_qualified(word)
    }

    /// The rest of `CAST(expr AS type)`, after `CAST(`.
    fn parse_cast(&mut self) -> SaciResult<Expr> {
        let inner = self.parse_expr()?;
        let inner_height = self.height;
        self.expect_keyword("AS")?;
        let dt = self.parse_type_name()?;
        self.expect(&Token::RParen)?;
        self.node(inner_height)?;
        Ok(Expr::Cast {
            expr: Box::new(inner),
            data_type: dt,
        })
    }

    /// The rest of a function or aggregate call, after its name and `(`.
    fn parse_call(&mut self, word: &str) -> SaciResult<Expr> {
        if let Some(op) = aggregate_op(word) {
            return self.parse_aggregate_call(word, op);
        }
        let func = ScalarFunc::from_name(word)?;
        let mut args = Vec::new();
        let mut tallest = 0;
        if !self.eat(&Token::RParen) {
            loop {
                args.push(self.parse_expr()?);
                tallest = tallest.max(self.height);
                if self.eat(&Token::Comma) {
                    continue;
                }
                self.expect(&Token::RParen)?;
                break;
            }
        }
        func.check_arity(args.len())?;
        if func == ScalarFunc::RegexpLike
            && let Some(Expr::Literal(ScalarValue::Utf8(spec))) = args.get(2)
        {
            RegexFlags::default().with_flags(spec)?;
        }
        self.node(tallest)?;
        Ok(Expr::Call { func, args })
    }

    /// The rest of an aggregate call, after its name and `(`.
    fn parse_aggregate_call(&mut self, name: &str, op: AggregateOp) -> SaciResult<Expr> {
        let upper = name.to_ascii_uppercase();
        if !self.aggregates {
            return Err(SaciError::configuration(format!(
                "aggregate function '{upper}' is not allowed in this expression"
            )));
        }
        // An aggregate's own argument may not hold another aggregate.
        self.aggregates = false;
        let parsed = self.parse_aggregate_args(&upper, op);
        self.aggregates = true;
        parsed
    }

    fn parse_aggregate_args(&mut self, upper: &str, op: AggregateOp) -> SaciResult<Expr> {
        if upper == "COUNT" && self.eat(&Token::Star) {
            self.expect(&Token::RParen)?;
            self.leaf();
            return Ok(Expr::Aggregate {
                op: AggregateOp::CountAll,
                arg: None,
            });
        }
        let mut op = if upper == "COUNT" && self.eat_keyword("DISTINCT") {
            AggregateOp::CountDistinct
        } else {
            op
        };
        let arg = self.parse_expr()?;
        let arg_height = self.height;
        match upper {
            "APPROX_PERCENTILE" => {
                self.expect(&Token::Comma)?;
                let quantile = match self.parse_expr()? {
                    Expr::Literal(ScalarValue::Float64(v)) => v,
                    Expr::Literal(ScalarValue::Int64(v)) => v as f64,
                    _ => {
                        return Err(SaciError::configuration(
                            "APPROX_PERCENTILE quantile must be a numeric literal",
                        ));
                    }
                };
                op = AggregateOp::ApproxPercentile(quantile);
            }
            "STRING_AGG" => {
                let separator = if self.eat(&Token::Comma) {
                    match self.parse_expr()? {
                        Expr::Literal(ScalarValue::Utf8(s)) => s,
                        _ => {
                            return Err(SaciError::configuration(
                                "STRING_AGG separator must be a string literal",
                            ));
                        }
                    }
                } else {
                    ",".to_string()
                };
                op = AggregateOp::StringAgg { separator };
            }
            _ => {}
        }
        self.expect(&Token::RParen)?;
        self.node(arg_height)?;
        Ok(Expr::Aggregate {
            op,
            arg: Some(Box::new(arg)),
        })
    }

    fn parse_case(&mut self) -> SaciResult<Expr> {
        let mut tallest = 0;
        let operand = if self.peek_keyword("WHEN") {
            None
        } else {
            let operand = self.parse_expr()?;
            tallest = tallest.max(self.height);
            Some(Box::new(operand))
        };
        let mut when_then = Vec::new();
        while self.eat_keyword("WHEN") {
            let cond = self.parse_expr()?;
            tallest = tallest.max(self.height);
            self.expect_keyword("THEN")?;
            let val = self.parse_expr()?;
            tallest = tallest.max(self.height);
            when_then.push((cond, val));
        }
        if when_then.is_empty() {
            return Err(SaciError::configuration("CASE requires at least one WHEN"));
        }
        let else_expr = if self.eat_keyword("ELSE") {
            let el = self.parse_expr()?;
            tallest = tallest.max(self.height);
            Some(Box::new(el))
        } else {
            None
        };
        self.expect_keyword("END")?;
        self.node(tallest)?;
        Ok(Expr::Case {
            operand,
            when_then,
            else_expr,
        })
    }

    pub(crate) fn expect_ident_name(&mut self) -> SaciResult<String> {
        match self.peek().cloned() {
            Some(Token::Ident(s)) | Some(Token::QuotedIdent(s)) => {
                self.pos += 1;
                Ok(s)
            }
            _ => Err(SaciError::configuration(format!(
                "expected identifier, found '{}'",
                self.peek_display()
            ))),
        }
    }

    pub(crate) fn expect_usize(&mut self) -> SaciResult<usize> {
        if let Some(&Token::Int(v)) = self.peek()
            && let Ok(n) = usize::try_from(v)
        {
            self.pos += 1;
            return Ok(n);
        }
        Err(SaciError::configuration(format!(
            "expected non-negative integer, found '{}'",
            self.peek_display()
        )))
    }
}

// ---------------------------------------------------------------------------
// FilterSystem
// ---------------------------------------------------------------------------

/// Filters rows in `source_component` matching a vectorized [`Expr`] predicate
/// and writes the kept rows into `target_component` (in-place by default).
#[derive(Debug, Clone)]
pub struct FilterSystem {
    source_component: &'static str,
    target_component: &'static str,
    predicate: Expr,
}

impl FilterSystem {
    /// Creates an in-place filter system over `component`.
    #[must_use]
    pub fn new(component: impl AsRef<str>, predicate: Expr) -> Self {
        let name = intern_component_name(component.as_ref());
        Self {
            source_component: name,
            target_component: name,
            predicate,
        }
    }

    /// Parses a SQL predicate string (for example `"amount > 100 AND status != 'void'"`)
    /// into a [`FilterSystem`].
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] when `predicate` fails to parse.
    pub fn parse(component: impl AsRef<str>, predicate: &str) -> SaciResult<Self> {
        Ok(Self::new(component, Expr::parse(predicate)?))
    }

    /// Writes the filtered batch to `target_component` instead of overwriting the
    /// source component.
    #[must_use]
    pub fn into_component(mut self, target_component: impl AsRef<str>) -> Self {
        self.target_component = intern_component_name(target_component.as_ref());
        self
    }

    /// Evaluates the filter predicate over `batch`.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError`] when evaluation or Arrow record-batch filtering fails.
    pub fn filter_batch(&self, batch: &RecordBatch) -> SaciResult<RecordBatch> {
        if batch.num_rows() == 0 {
            return Ok(RecordBatch::new_empty(batch.schema()));
        }
        let mask = self.predicate.evaluate_predicate(batch)?;
        filter_record_batch(batch, &mask)
            .map_err(|e| SaciError::generic(format!("FilterSystem: {e}")))
    }

    fn run_impl(&self, data: &mut Dataset) -> SaciResult<()> {
        let input = data.batch_named(self.source_component)?.clone();
        let filtered = self.filter_batch(&input)?;
        data.put_batch_named(self.target_component, filtered)
    }
}

#[async_trait]
impl System for FilterSystem {
    fn meta(&self) -> SystemMeta {
        SystemMeta::new("filter")
            .reads_all_named(self.source_component)
            .writes_all_named(self.target_component)
    }

    async fn run(&self, data: &mut Dataset) -> Result<(), SaciError> {
        self.run_impl(data)
    }

    fn run_sync(&self, data: &mut Dataset) -> Option<Result<(), SaciError>> {
        Some(self.run_impl(data))
    }
}

// ---------------------------------------------------------------------------
// ProjectSystem
// ---------------------------------------------------------------------------

/// A single output specification inside a [`ProjectSystem`].
#[derive(Debug, Clone, PartialEq)]
pub enum ProjectItem {
    /// Expands all columns of the input batch in order.
    Wildcard,
    /// Evaluates `expr` into output column `name`.
    Expr {
        /// Output column name.
        name: String,
        /// Vectorized expression.
        expr: Expr,
    },
}

/// Evaluates vectorized projection expressions over `source_component` and writes
/// the resulting [`RecordBatch`] into `target_component` (in-place by default).
#[derive(Debug, Clone)]
pub struct ProjectSystem {
    source_component: &'static str,
    target_component: &'static str,
    items: Vec<ProjectItem>,
}

impl ProjectSystem {
    /// Creates an in-place [`ProjectSystem`] from `(output_name, Expr)` pairs.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] when `projections` is empty or
    /// contains duplicate output column names.
    pub fn new<I, S>(component: impl AsRef<str>, projections: I) -> SaciResult<Self>
    where
        I: IntoIterator<Item = (S, Expr)>,
        S: Into<String>,
    {
        let items: Vec<ProjectItem> = projections
            .into_iter()
            .map(|(n, e)| ProjectItem::Expr {
                name: n.into(),
                expr: e,
            })
            .collect();
        Self::from_items(component, items)
    }

    /// Creates an in-place [`ProjectSystem`] from explicit [`ProjectItem`]s
    /// (allowing [`ProjectItem::Wildcard`] mixed with computed columns).
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] when `items` is empty or names collide.
    pub fn from_items(component: impl AsRef<str>, items: Vec<ProjectItem>) -> SaciResult<Self> {
        if items.is_empty() {
            return Err(SaciError::configuration(
                "ProjectSystem requires at least one projection",
            ));
        }
        let mut seen = HashSet::new();
        for item in &items {
            if let ProjectItem::Expr { name, .. } = item
                && !seen.insert(name.clone())
            {
                return Err(SaciError::configuration(format!(
                    "duplicate projection column '{name}'"
                )));
            }
        }
        let name = intern_component_name(component.as_ref());
        Ok(Self {
            source_component: name,
            target_component: name,
            items,
        })
    }

    /// Parses projection clauses (`"*"`, `"col"`, `"expr AS alias"`, ...) into a
    /// [`ProjectSystem`].
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] when any projection string fails to
    /// parse.
    pub fn parse<S: AsRef<str>>(component: impl AsRef<str>, clauses: &[S]) -> SaciResult<Self> {
        let mut items = Vec::with_capacity(clauses.len());
        for raw in clauses {
            let trimmed = raw.as_ref().trim();
            if trimmed == "*" {
                items.push(ProjectItem::Wildcard);
                continue;
            }
            let tokens = tokenize(trimmed)?;
            if tokens.is_empty() {
                return Err(SaciError::configuration("empty projection clause"));
            }
            let mut parser = ExprParser::new(&tokens);
            let expr = parser.parse_expr()?;
            let has_explicit_or_implicit_alias = parser.eat_keyword("AS")
                || (matches!(
                    parser.peek(),
                    Some(Token::Ident(_)) | Some(Token::QuotedIdent(_))
                ) && parser.pos() + 1 == tokens.len());
            let name = if has_explicit_or_implicit_alias {
                parser.expect_ident_name()?
            } else {
                expr.default_alias()
            };
            if !parser.is_eof() {
                return Err(SaciError::configuration(format!(
                    "unexpected trailing token '{}' in projection '{trimmed}'",
                    parser.peek_display()
                )));
            }
            items.push(ProjectItem::Expr { name, expr });
        }
        Self::from_items(component, items)
    }

    /// Writes the projected batch to `target_component`.
    #[must_use]
    pub fn into_component(mut self, target_component: impl AsRef<str>) -> Self {
        self.target_component = intern_component_name(target_component.as_ref());
        self
    }

    /// Computes the projected Arrow [`SchemaRef`] given `input_schema`.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError`] when any referenced input column is missing or a
    /// duplicate output column name is formed after wildcard expansion.
    pub fn output_schema(&self, input_schema: &Schema) -> SaciResult<SchemaRef> {
        let mut fields = Vec::new();
        let mut seen = HashSet::new();
        for item in &self.items {
            match item {
                ProjectItem::Wildcard => {
                    for f in input_schema.fields() {
                        if !seen.insert(f.name().clone()) {
                            return Err(SaciError::configuration(format!(
                                "duplicate projection column '{}'",
                                f.name()
                            )));
                        }
                        fields.push(f.as_ref().clone());
                    }
                }
                ProjectItem::Expr { name, expr } => {
                    if !seen.insert(name.clone()) {
                        return Err(SaciError::configuration(format!(
                            "duplicate projection column '{name}'"
                        )));
                    }
                    let dt = expr.data_type(input_schema)?;
                    fields.push(Field::new(name, dt, true));
                }
            }
        }
        Ok(Arc::new(Schema::new(fields)))
    }

    /// Evaluates every projection over `batch`.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError`] when evaluation fails or output columns collide.
    pub fn execute_batch(&self, batch: &RecordBatch) -> SaciResult<RecordBatch> {
        let mut fields = Vec::new();
        let mut cols = Vec::new();
        let mut seen = HashSet::new();

        for item in &self.items {
            match item {
                ProjectItem::Wildcard => {
                    for (idx, f) in batch.schema_ref().fields().iter().enumerate() {
                        if !seen.insert(f.name().clone()) {
                            return Err(SaciError::configuration(format!(
                                "duplicate projection column '{}'",
                                f.name()
                            )));
                        }
                        fields.push(f.as_ref().clone());
                        cols.push(batch.column(idx).clone());
                    }
                }
                ProjectItem::Expr { name, expr } => {
                    if !seen.insert(name.clone()) {
                        return Err(SaciError::configuration(format!(
                            "duplicate projection column '{name}'"
                        )));
                    }
                    let arr = expr.evaluate(batch)?;
                    fields.push(Field::new(name, arr.data_type().clone(), true));
                    cols.push(arr);
                }
            }
        }

        let schema = Arc::new(Schema::new(fields));
        // A projection that keeps no column (`*` over a zero-column batch)
        // still carries the input's row count.
        RecordBatch::try_new_with_options(
            schema,
            cols,
            &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
        )
        .map_err(|e| SaciError::generic(format!("ProjectSystem batch: {e}")))
    }

    fn run_impl(&self, data: &mut Dataset) -> SaciResult<()> {
        let input = data.batch_named(self.source_component)?.clone();
        let out = self.execute_batch(&input)?;
        data.put_batch_named(self.target_component, out)
    }
}

#[async_trait]
impl System for ProjectSystem {
    fn meta(&self) -> SystemMeta {
        SystemMeta::new("project")
            .reads_all_named(self.source_component)
            .writes_all_named(self.target_component)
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
    use arrow_array::Float64Array;

    fn sample_batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("qty", DataType::Int64, false),
            Field::new("price", DataType::Float64, true),
            Field::new("name", DataType::Utf8, true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
                Arc::new(Int64Array::from(vec![2, 5, 1, 0])),
                Arc::new(Float64Array::from(vec![
                    Some(10.5),
                    Some(20.0),
                    None,
                    Some(5.0),
                ])),
                Arc::new(StringArray::from(vec![
                    Some("  Widget A "),
                    Some("Gadget B"),
                    Some("widget c"),
                    None,
                ])),
            ],
        )
        .unwrap()
    }

    #[test]
    fn test_expr_arithmetic_boolean_and_functions() {
        let batch = sample_batch();
        let e = Expr::parse("qty * COALESCE(price, 0.0) + 1").unwrap();
        let out = e.evaluate(&batch).unwrap();
        let f = out.as_primitive::<Float64Type>();
        assert_eq!(f.values(), &[22.0, 101.0, 1.0, 1.0]);

        let p = Expr::parse("LOWER(TRIM(name)) LIKE 'widget%' AND qty > 1").unwrap();
        let mask = p.evaluate_predicate(&batch).unwrap();
        assert_eq!(
            mask.iter().collect::<Vec<_>>(),
            vec![Some(true), Some(false), Some(false), Some(false)]
        );
    }

    #[test]
    fn test_expr_case_in_between_cast() {
        let batch = sample_batch();
        let c = Expr::parse(
            "CASE WHEN qty BETWEEN 2 AND 5 THEN 'mid' WHEN id IN (3, 4) THEN 'tail' ELSE 'other' END",
        )
        .unwrap();
        let arr = c.evaluate(&batch).unwrap();
        let sa = arr.as_string::<i32>();
        assert_eq!(
            sa.iter().collect::<Vec<_>>(),
            vec![Some("mid"), Some("mid"), Some("tail"), Some("tail")]
        );

        let casted = Expr::parse("id::FLOAT64 + 0.5").unwrap();
        let farr = casted.evaluate(&batch).unwrap();
        assert_eq!(
            farr.as_primitive::<Float64Type>().values(),
            &[1.5, 2.5, 3.5, 4.5]
        );
    }

    #[test]
    fn test_filter_and_project_systems() {
        let batch = sample_batch();
        let schema = batch.schema();

        let mut ds = Dataset::new();
        ds.register_schema("orders", schema).unwrap();
        ds.set_batch_named("orders", batch).unwrap();

        let filter = FilterSystem::parse("orders", "price IS NOT NULL AND qty >= 2").unwrap();
        filter.run_sync(&mut ds).unwrap().unwrap();
        assert_eq!(ds.batch_named("orders").unwrap().num_rows(), 2);

        let project = ProjectSystem::parse(
            "orders",
            &[
                "id",
                "qty * price AS total",
                "UPPER(TRIM(name)) AS upper_name",
            ],
        )
        .unwrap();
        project.run_sync(&mut ds).unwrap().unwrap();
        let out = ds.batch_named("orders").unwrap();
        assert_eq!(out.num_columns(), 3);
        assert_eq!(out.schema().field(1).name(), "total");
        assert_eq!(
            out.column(1).as_primitive::<Float64Type>().values(),
            &[21.0, 100.0]
        );
        assert_eq!(
            out.column(2).as_string::<i32>().iter().collect::<Vec<_>>(),
            vec![Some("WIDGET A"), Some("GADGET B")]
        );
    }

    #[test]
    fn case_when_short_circuits_division_by_zero_and_invalid_cast() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("n", DataType::Int64, false),
            Field::new("d", DataType::Int64, false),
            Field::new("raw", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![10, 20, 30])) as ArrayRef,
                Arc::new(Int64Array::from(vec![2, 0, 5])) as ArrayRef,
                Arc::new(StringArray::from(vec!["12", "not_a_num", "19"])) as ArrayRef,
            ],
        )
        .unwrap();

        let div_case = Expr::parse("CASE WHEN d != 0 THEN n / d ELSE 0 END").unwrap();
        let div_out = div_case.evaluate(&batch).unwrap();
        assert_eq!(div_out.as_primitive::<Int64Type>().values(), &[5, 0, 6]);

        let cast_case =
            Expr::parse("CASE WHEN raw LIKE '1%' THEN CAST(raw AS INT) ELSE -1 END").unwrap();
        let cast_out = cast_case.evaluate(&batch).unwrap();
        let cast_vals: Vec<i64> = (0..cast_out.len())
            .map(|i| {
                cast_array(&cast_out, &DataType::Int64)
                    .unwrap()
                    .as_primitive::<Int64Type>()
                    .value(i)
            })
            .collect();
        assert_eq!(cast_vals, vec![12, -1, 19]);
    }

    #[test]
    fn kleene_three_valued_logic_truth_tables() {
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, true)]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int64Array::from(vec![None, Some(1)])) as ArrayRef],
        )
        .unwrap();

        let eval_bool = |s: &str| -> Vec<Option<bool>> {
            Expr::parse(s)
                .unwrap()
                .evaluate_predicate(&batch)
                .unwrap()
                .iter()
                .collect()
        };

        assert_eq!(eval_bool("NULL AND FALSE"), vec![Some(false), Some(false)]);
        assert_eq!(eval_bool("NULL AND TRUE"), vec![None, None]);
        assert_eq!(eval_bool("NULL OR TRUE"), vec![Some(true), Some(true)]);
        assert_eq!(eval_bool("NULL OR FALSE"), vec![None, None]);
        assert_eq!(eval_bool("NOT (x = 1)"), vec![None, Some(false)]);
        assert_eq!(
            eval_bool("x IS DISTINCT FROM NULL"),
            vec![Some(false), Some(true)]
        );
        assert_eq!(eval_bool("x IN (1, NULL)"), vec![None, Some(true)]);
        assert_eq!(eval_bool("x IN (2, NULL)"), vec![None, None]);
    }

    #[test]
    fn regex_cache_evaluates_repeated_sensitive_and_insensitive_matches() {
        let schema = Arc::new(Schema::new(vec![Field::new("code", DataType::Utf8, false)]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(StringArray::from(vec!["ORD-10", "ord-20", "misc"])) as ArrayRef],
        )
        .unwrap();
        let cs = Expr::parse("code ~ '^ORD-[0-9]+$'").unwrap();
        let ci = Expr::parse("code ~* '^ord-[0-9]+$'").unwrap();
        for _ in 0..2 {
            let p1 = cs.evaluate_predicate(&batch).unwrap();
            let p2 = ci.evaluate_predicate(&batch).unwrap();
            assert_eq!(
                p1.iter().collect::<Vec<_>>(),
                vec![Some(true), Some(false), Some(false)]
            );
            assert_eq!(
                p2.iter().collect::<Vec<_>>(),
                vec![Some(true), Some(true), Some(false)]
            );
        }
    }
}

#[cfg(test)]
mod semantics_tests {
    use super::*;
    use arrow_array::{
        Date32Array, Decimal128Array, Float32Array, Int32Array, RecordBatchOptions,
        TimestampMillisecondArray, UInt64Array,
    };

    fn batch(cols: Vec<(&str, ArrayRef)>) -> RecordBatch {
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

    fn eval_sql(b: &RecordBatch, sql: &str) -> SaciResult<ArrayRef> {
        Expr::parse(sql)?.evaluate(b)
    }

    fn bools(b: &RecordBatch, sql: &str) -> Vec<Option<bool>> {
        eval_sql(b, sql)
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .as_boolean()
            .iter()
            .collect()
    }

    fn one_row() -> RecordBatch {
        batch(vec![("x", Arc::new(Int64Array::from(vec![1])) as ArrayRef)])
    }

    fn decimals(raw: Vec<i128>, precision: u8, scale: i8) -> ArrayRef {
        Arc::new(
            Decimal128Array::from(raw)
                .with_precision_and_scale(precision, scale)
                .unwrap(),
        )
    }

    const T_10: i64 = 1_704_103_200_000; // 2024-01-01T10:00:00Z
    const T_13: i64 = 1_704_114_000_000; // 2024-01-01T13:00:00Z
    const DAY: i32 = 19_723; // 2024-01-01

    #[test]
    fn typed_vs_string_comparison() {
        let b = batch(vec![
            (
                "amount",
                Arc::new(Float64Array::from(vec![50.0, 150.0])) as ArrayRef,
            ),
            (
                "ts",
                Arc::new(TimestampMillisecondArray::from(vec![T_10, T_13])) as ArrayRef,
            ),
            ("n", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
        ]);
        assert_eq!(bools(&b, "amount > '100'"), [Some(false), Some(true)]);
        assert_eq!(
            bools(&b, "ts <= '2024-01-01 12:00:00'"),
            [Some(true), Some(false)]
        );
        for bad in ["n = 'abc'", "n = '10.5'"] {
            let err = eval_sql(&b, bad).unwrap_err();
            assert_eq!(err.category(), "configuration", "{bad}: {err}");
            assert!(!err.is_retryable(), "{bad}");
        }
    }

    #[test]
    fn text_literal_rules_hold_for_zero_rows() {
        let dec = Schema::new(vec![Field::new(
            "amount",
            DataType::Decimal128(12, 2),
            true,
        )]);
        let out = ProjectSystem::parse("c", &["amount > '100' AS big"])
            .unwrap()
            .output_schema(&dec)
            .unwrap();
        assert_eq!(out.field(0).name(), "big");
        assert_eq!(out.field(0).data_type(), &DataType::Boolean);
        assert!(
            ProjectSystem::parse("c", &["amount > 'abc' AS big"])
                .unwrap()
                .output_schema(&dec)
                .is_err()
        );

        let ts = Schema::new(vec![Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            true,
        )]);
        for bad in [
            "ts = '2024-01-01 10:00:00.0005' AS x",
            "ts = '2024-01-01 10:00:00.1234+02:00' AS x",
        ] {
            assert!(
                ProjectSystem::parse("c", &[bad])
                    .unwrap()
                    .output_schema(&ts)
                    .is_err(),
                "{bad}"
            );
        }
        ProjectSystem::parse("c", &["ts = '2024-01-01 10:00:00.100+02:00' AS x"])
            .unwrap()
            .output_schema(&ts)
            .unwrap();
    }

    #[test]
    fn text_vs_decimal_date_timestamp_values() {
        let b = batch(vec![
            ("x", decimals(vec![1000, 1001], 12, 2)),
            (
                "s",
                Arc::new(StringArray::from(vec!["10.00", "10.01"])) as ArrayRef,
            ),
            ("d", Arc::new(Date32Array::from(vec![DAY, DAY])) as ArrayRef),
            (
                "ts",
                Arc::new(TimestampMillisecondArray::from(vec![T_10 + 500, T_10])) as ArrayRef,
            ),
        ]);
        assert_eq!(bools(&b, "x = '10.005'"), [Some(false), Some(false)]);
        assert_eq!(bools(&b, "x < '10.005'"), [Some(true), Some(false)]);
        assert_eq!(bools(&b, "x > '100'"), [Some(false), Some(false)]);
        assert!(eval_sql(&b, "s = x").is_err());

        assert!(eval_sql(&b, "d = '2024-01-01 10:00:00'").is_err());
        assert_eq!(bools(&b, "d = '2024-01-01'"), [Some(true), Some(true)]);
        assert_eq!(
            bools(&b, "ts = '2024-01-01 10:00:00.500000'"),
            [Some(true), Some(false)]
        );
    }

    #[test]
    fn naive_and_utc_timestamps_compare_by_instant() {
        let b = batch(vec![
            (
                "naive",
                Arc::new(TimestampMillisecondArray::from(vec![T_10])) as ArrayRef,
            ),
            (
                "utc",
                Arc::new(TimestampMillisecondArray::from(vec![T_10]).with_timezone("UTC"))
                    as ArrayRef,
            ),
            ("d", Arc::new(Date32Array::from(vec![DAY])) as ArrayRef),
            (
                "midnight",
                Arc::new(
                    TimestampMillisecondArray::from(vec![1_704_067_200_000]).with_timezone("UTC"),
                ) as ArrayRef,
            ),
        ]);
        assert_eq!(bools(&b, "naive = utc"), [Some(true)]);
        assert_eq!(bools(&b, "d = midnight"), [Some(true)]);
    }

    #[test]
    fn decimal_and_u64_with_integer_literals() {
        let b = batch(vec![
            ("x", decimals(vec![1050, 10_000], 12, 2)),
            (
                "id",
                Arc::new(UInt64Array::from(vec![5, u64::MAX])) as ArrayRef,
            ),
        ]);
        assert_eq!(bools(&b, "x > 100"), [Some(false), Some(false)]);
        assert_eq!(bools(&b, "x >= 100"), [Some(false), Some(true)]);
        let product = eval_sql(&b, "x * 2").unwrap();
        assert_eq!(product.data_type(), &DataType::Decimal128(32, 2));
        assert_eq!(
            product
                .as_primitive::<arrow_array::types::Decimal128Type>()
                .values(),
            &[2100, 20_000]
        );
        assert_eq!(bools(&b, "id = 5"), [Some(true), Some(false)]);
        let rem = eval_sql(&b, "id % 1000").unwrap();
        assert_eq!(rem.data_type(), &DataType::UInt64);
        assert_eq!(
            rem.as_primitive::<arrow_array::types::UInt64Type>()
                .values(),
            &[5, 615]
        );
    }

    #[test]
    fn integer_literal_adapts_to_column_type() {
        let b = batch(vec![(
            "x",
            Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef,
        )]);
        assert_eq!(eval_sql(&b, "x + 5").unwrap().data_type(), &DataType::Int32);
        assert_eq!(
            eval_sql(&b, "x + 5000000000").unwrap().data_type(),
            &DataType::Int64
        );
        let schema = b.schema();
        assert_eq!(
            Expr::parse("x + 5").unwrap().data_type(&schema).unwrap(),
            DataType::Int32
        );
    }

    #[test]
    fn data_type_equals_evaluated_type() {
        let b = batch(vec![
            (
                "f32",
                Arc::new(Float32Array::from(vec![1.5, 2.5])) as ArrayRef,
            ),
            ("i32", Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef),
            ("dec", decimals(vec![1050, 2000], 12, 2)),
            ("u", Arc::new(UInt64Array::from(vec![1, 2])) as ArrayRef),
            ("s", Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef),
            (
                "ts",
                Arc::new(TimestampMillisecondArray::from(vec![T_10, T_13])) as ArrayRef,
            ),
        ]);
        let exprs = [
            "f32 / f32",
            "f32 / i32",
            "f32 + 1",
            "dec * 2",
            "dec + dec",
            "dec > 3",
            "COALESCE(i32, 0)",
            "COALESCE(s, 'x')",
            "CASE WHEN i32 > 1 THEN f32 ELSE 0 END",
            "CASE WHEN i32 > 1 THEN 1 ELSE 2.5 END",
            "ABS(i32)",
            "ABS(dec)",
            "DATE_TRUNC('hour', ts)",
            "i32 % 3",
            "u + 1",
            "-f32",
            "NULLIF(i32, 0)",
            "LENGTH(s)",
            "s || 'x'",
            "ROUND(f32, 1)",
            "i32 IN (1, 2)",
            "i32 BETWEEN 1 AND 2",
        ];
        for e in exprs {
            let system = ProjectSystem::parse("c", &[format!("{e} AS out")]).unwrap();
            let planned = system.output_schema(&b.schema()).unwrap();
            let executed = system.execute_batch(&b).unwrap();
            assert_eq!(&planned, &executed.schema(), "{e}");
        }
    }

    #[test]
    fn nesting_beyond_limit_is_rejected() {
        let deep_parens = format!("{}x{}", "(".repeat(10_000), ")".repeat(10_000));
        let deep_not = format!("{}x", "NOT ".repeat(10_000));
        let deep_neg = format!("{}x", "- ".repeat(10_000));
        let long_sum = vec!["x"; 10_000].join(" + ");
        for text in [deep_parens, deep_not, deep_neg, long_sum] {
            assert!(Expr::parse(&text).is_err(), "{}", &text[..20]);
        }
        Expr::parse(&vec!["x"; 100].join(" + ")).unwrap();
    }

    #[test]
    fn arity_and_aggregates_at_parse_time() {
        for bad in [
            "LOWER(name, 'x')",
            "COALESCE()",
            "ROUND(price, 2, 1)",
            "SUBSTRING(a)",
            "IFNULL(a)",
        ] {
            assert!(Expr::parse(bad).is_err(), "{bad}");
        }
        Expr::parse("COALESCE(a)").unwrap();
        Expr::parse("CONCAT()").unwrap();
        for text in ["SUM(x) > 1", "COUNT(*) = 2"] {
            let err = Expr::parse(text).unwrap_err();
            assert!(
                err.to_string().contains("aggregate function"),
                "{text}: {err}"
            );
        }
        assert!(FilterSystem::parse("c", "SUM(x) > 1").is_err());
    }

    #[test]
    fn abs_is_exact_for_unsigned_decimal_and_min() {
        let big = 9_007_199_254_740_993_u64;
        let dec_raw = 12_345_678_901_234_567_890_123_i128;
        let b = batch(vec![
            ("u", Arc::new(UInt64Array::from(vec![big])) as ArrayRef),
            ("d", decimals(vec![dec_raw], 38, 10)),
            ("m", Arc::new(Int64Array::from(vec![i64::MIN])) as ArrayRef),
            ("n", Arc::new(Int64Array::from(vec![-7])) as ArrayRef),
        ]);
        let u = eval_sql(&b, "ABS(u)").unwrap();
        assert_eq!(
            u.as_primitive::<arrow_array::types::UInt64Type>().value(0),
            big
        );
        let d = eval_sql(&b, "ABS(d)").unwrap();
        assert_eq!(
            d.as_primitive::<arrow_array::types::Decimal128Type>()
                .value(0),
            dec_raw
        );
        assert_eq!(
            eval_sql(&b, "ABS(n)")
                .unwrap()
                .as_primitive::<Int64Type>()
                .value(0),
            7
        );
        assert!(eval_sql(&b, "ABS(m)").is_err());
    }

    #[test]
    fn case_later_when_sees_only_unmatched_rows() {
        let b = batch(vec![
            ("qty", Arc::new(Int64Array::from(vec![0, 5, 2])) as ArrayRef),
            (
                "total",
                Arc::new(Int64Array::from(vec![10, 100, 10])) as ArrayRef,
            ),
        ]);
        let out = eval_sql(
            &b,
            "CASE WHEN qty = 0 THEN 'none' WHEN total / qty > 10 THEN 'big' ELSE 'small' END",
        )
        .unwrap();
        assert_eq!(
            out.as_string::<i32>().iter().collect::<Vec<_>>(),
            [Some("none"), Some("big"), Some("small")]
        );
    }

    #[test]
    fn in_list_keeps_three_valued_logic() {
        let b = batch(vec![
            (
                "c",
                Arc::new(StringArray::from(vec![
                    Some("US"),
                    Some("CA"),
                    None,
                    Some("FR"),
                ])) as ArrayRef,
            ),
            (
                "n",
                Arc::new(Int32Array::from(vec![1, 2, 3, 1])) as ArrayRef,
            ),
        ]);
        assert_eq!(
            bools(&b, "c IN ('US', 'CA')"),
            [Some(true), Some(true), None, Some(false)]
        );
        assert_eq!(
            bools(&b, "c NOT IN ('US', NULL)"),
            [Some(false), None, None, None]
        );
        assert_eq!(
            bools(&b, "n IN (1, 2)"),
            [Some(true), Some(true), Some(false), Some(true)]
        );
    }

    #[test]
    fn pattern_functions() {
        let one = one_row();
        assert_eq!(bools(&one, "'a.c' LIKE 'a.c'"), [Some(true)]);
        assert_eq!(bools(&one, "'abc' LIKE 'a.c'"), [Some(false)]);
        assert_eq!(bools(&one, "'a\nb' LIKE 'a%b'"), [Some(true)]);
        assert_eq!(bools(&one, "'ABC' ILIKE 'a_c'"), [Some(true)]);

        let b = batch(vec![
            (
                "text",
                Arc::new(StringArray::from(vec!["ABC", "ABC"])) as ArrayRef,
            ),
            (
                "pat",
                Arc::new(StringArray::from(vec!["abc", "abc"])) as ArrayRef,
            ),
            (
                "flags",
                Arc::new(StringArray::from(vec!["i", ""])) as ArrayRef,
            ),
        ]);
        assert_eq!(
            bools(&b, "REGEXP_LIKE(text, pat, flags)"),
            [Some(true), Some(false)]
        );
        assert!(eval_sql(&b, "REGEXP_LIKE(text, pat, 'z')").is_err());
    }

    #[test]
    fn string_function_semantics() {
        let one = one_row();
        let text = |sql: &str| -> Option<String> {
            let arr = eval_sql(&one, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
            let strings = arr.as_string::<i32>();
            (!strings.is_null(0)).then(|| strings.value(0).to_string())
        };
        assert_eq!(text("CONCAT('a', NULL, 'b')").as_deref(), Some("ab"));
        assert_eq!(text("'a' || NULL"), None);
        assert_eq!(text("SUBSTRING('abcdef', 0, 3)").as_deref(), Some("ab"));
        assert_eq!(text("SUBSTRING('abcdef', -1, 3)").as_deref(), Some("a"));
        assert_eq!(text("SUBSTRING('abcdef', 2)").as_deref(), Some("bcdef"));
        assert_eq!(text("SUBSTRING('abcdef', 2, 0)").as_deref(), Some(""));
        assert!(eval_sql(&one, "SUBSTRING('abcdef', 2, -1)").is_err());
        assert_eq!(text("REPLACE('abc', '', 'x')").as_deref(), Some("abc"));

        let extreme = batch(vec![(
            "ts",
            Arc::new(Int64Array::from(vec![i64::MIN])) as ArrayRef,
        )]);
        assert!(eval_sql(&extreme, "DATE_TRUNC('hour', ts)").is_err());
    }

    #[test]
    fn lexer_and_resolution_edges() {
        let one = one_row();
        let half = eval_sql(&one, ".5 + 1").unwrap();
        assert!((half.as_primitive::<Float64Type>().value(0) - 1.5).abs() < 1e-12);
        let min = eval_sql(&one, "-9223372036854775808").unwrap();
        assert_eq!(min.as_primitive::<Int64Type>().value(0), i64::MIN);
        assert!(Expr::parse("9223372036854775808").is_err());

        let col = batch(vec![(
            "col",
            Arc::new(Int64Array::from(vec![1])) as ArrayRef,
        )]);
        let err = eval_sql(&col, "foo.col").unwrap_err();
        assert_eq!(err.category(), "field_not_found");
        assert!(eval_sql(&col, "col").is_ok());

        let no_columns = RecordBatch::try_new_with_options(
            Arc::new(Schema::empty()),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(3)),
        )
        .unwrap();
        let star = ProjectSystem::parse("c", &["*"]).unwrap();
        assert_eq!(star.execute_batch(&no_columns).unwrap().num_rows(), 3);
    }

    #[test]
    fn limit_deep_expression_survives_one_mib_stack() {
        // The deepest the parser recurses (parentheses) around a chain that
        // brings the whole tree to the height limit.
        let parens = 62;
        let terms = MAX_EXPR_DEPTH - parens - 1;
        let text = format!(
            "{}x{}{}",
            "(".repeat(parens),
            " + x".repeat(terms - 1),
            ")".repeat(parens)
        );
        let summed = std::thread::Builder::new()
            .stack_size(1 << 20)
            .spawn(move || {
                let expr = Expr::parse(&text).unwrap();
                let b = batch(vec![(
                    "x",
                    Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
                )]);
                let out = expr.evaluate(&b).unwrap();
                let copy = expr.clone();
                assert_eq!(copy, expr);
                drop(copy);
                drop(expr);
                out.as_primitive::<Int64Type>().iter().collect::<Vec<_>>()
            })
            .unwrap()
            .join()
            .unwrap();
        assert_eq!(
            summed,
            [Some(terms as i64), Some(2 * terms as i64)],
            "x + x + ... over {terms} terms"
        );
    }

    #[test]
    fn constant_expression_is_scalar_until_the_public_boundary() {
        let b = batch(vec![(
            "x",
            Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
        )]);
        let sum = Expr::parse("1 + 2").unwrap();
        match sum.eval(&b).unwrap() {
            Value::Scalar(one) => assert_eq!(one.len(), 1),
            Value::Array(_) => panic!("a constant expression must stay a scalar"),
        }
        assert_eq!(sum.evaluate(&b).unwrap().len(), 3);

        // A zero-row batch never folds constants: `1 / 0` is not evaluated.
        let empty = RecordBatch::new_empty(b.schema());
        match Expr::parse("1 / 0").unwrap().eval(&empty).unwrap() {
            Value::Array(rows) => assert!(rows.is_empty()),
            Value::Scalar(_) => panic!("a zero-row batch must not hold a scalar"),
        }
    }

    #[test]
    fn common_type_follows_the_coercion_table() {
        use DataType::*;
        let zoned = |unit, tz: &str| Timestamp(unit, Some(tz.into()));
        assert_eq!(common_type(&Int64, &UInt64).unwrap(), Decimal128(20, 0));
        assert_eq!(common_type(&Int32, &UInt8).unwrap(), Int64);
        assert_eq!(common_type(&UInt8, &UInt32).unwrap(), UInt32);
        assert_eq!(common_type(&Int16, &Float32).unwrap(), Float32);
        assert_eq!(common_type(&Int32, &Float32).unwrap(), Float64);
        assert_eq!(common_type(&Float32, &Decimal128(12, 2)).unwrap(), Float64);
        assert_eq!(
            common_type(&Decimal128(12, 2), &Int64).unwrap(),
            Decimal128(21, 2)
        );
        assert_eq!(
            common_type(&Decimal128(12, 2), &Decimal128(10, 4)).unwrap(),
            Decimal128(14, 4)
        );
        assert_eq!(
            common_type(&Decimal128(38, 0), &Decimal128(10, 5))
                .unwrap_err()
                .category(),
            "configuration"
        );
        assert_eq!(common_type(&Utf8, &Int32).unwrap(), Int32);
        assert!(common_type(&Utf8, &Decimal128(12, 2)).is_err());
        assert_eq!(common_type(&Null, &Date32).unwrap(), Date32);
        assert_eq!(
            common_type(
                &Timestamp(TimeUnit::Second, None),
                &zoned(TimeUnit::Nanosecond, "UTC")
            )
            .unwrap(),
            zoned(TimeUnit::Nanosecond, "UTC")
        );
        assert_eq!(
            common_type(
                &zoned(TimeUnit::Millisecond, "+02:00"),
                &zoned(TimeUnit::Second, "UTC")
            )
            .unwrap(),
            zoned(TimeUnit::Millisecond, "+02:00")
        );
        assert_eq!(common_type(&Date32, &Int64).unwrap(), Date32);
        assert!(common_type(&Boolean, &Int32).is_err());
        assert!(common_type(&Float64, &Date32).is_err());
        assert_eq!(
            common_type(&Dictionary(Box::new(Int32), Box::new(Utf8)), &Utf8).unwrap(),
            Utf8
        );
    }

    #[test]
    fn case_operand_null_conditions_and_mixed_branch_types() {
        let b = batch(vec![
            ("x", Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef),
            (
                "s",
                Arc::new(StringArray::from(vec![Some("a"), None, Some("c")])) as ArrayRef,
            ),
        ]);
        let simple = eval_sql(&b, "CASE x WHEN 1 THEN 'one' WHEN 2 THEN 'two' END").unwrap();
        assert_eq!(
            simple.as_string::<i32>().iter().collect::<Vec<_>>(),
            [Some("one"), Some("two"), None]
        );
        let mixed = eval_sql(&b, "CASE WHEN x > 1 THEN 1.5 ELSE 0 END").unwrap();
        assert_eq!(mixed.data_type(), &DataType::Float64);
        assert_eq!(
            mixed.as_primitive::<Float64Type>().values(),
            &[0.0, 1.5, 1.5]
        );
        let null_condition = eval_sql(&b, "CASE WHEN s = 'a' THEN 1 ELSE 2 END").unwrap();
        assert_eq!(
            null_condition.as_primitive::<Int64Type>().values(),
            &[1, 2, 2]
        );
    }

    #[test]
    fn between_in_nullif_coalesce_and_nulls_over_mixed_operands() {
        let b = batch(vec![
            ("x", Arc::new(Int64Array::from(vec![1, 5, 10])) as ArrayRef),
            (
                "d",
                Arc::new(Float64Array::from(vec![0.5, 5.0, 9.5])) as ArrayRef,
            ),
            (
                "n",
                Arc::new(Int64Array::from(vec![Some(1), None, Some(3)])) as ArrayRef,
            ),
        ]);
        assert_eq!(
            bools(&b, "x BETWEEN 2 AND 9"),
            [Some(false), Some(true), Some(false)]
        );
        assert_eq!(
            bools(&b, "x NOT BETWEEN 2 AND 9"),
            [Some(true), Some(false), Some(true)]
        );
        assert_eq!(
            bools(&b, "x BETWEEN d AND 6"),
            [Some(true), Some(true), Some(false)]
        );
        assert_eq!(
            bools(&b, "x IN (1, d)"),
            [Some(true), Some(true), Some(false)]
        );
        assert_eq!(
            bools(&b, "x IN (1, 2.5, 10)"),
            [Some(true), Some(false), Some(true)]
        );
        assert_eq!(
            bools(&b, "1 IN (x, 2)"),
            [Some(true), Some(false), Some(false)]
        );
        assert_eq!(bools(&b, "x = NULL"), [None, None, None]);
        assert_eq!(bools(&b, "NULL = NULL"), [None, None, None]);
        assert_eq!(
            bools(&b, "NULL IS NOT DISTINCT FROM NULL"),
            [Some(true), Some(true), Some(true)]
        );

        let nullif = eval_sql(&b, "NULLIF(x, 5)").unwrap();
        assert_eq!(
            nullif
                .as_primitive::<Int64Type>()
                .iter()
                .collect::<Vec<_>>(),
            [Some(1), None, Some(10)]
        );
        let coalesced = eval_sql(&b, "COALESCE(n, 0)").unwrap();
        assert_eq!(coalesced.as_primitive::<Int64Type>().values(), &[1, 0, 3]);
        let null_sum = eval_sql(&b, "NULL + 1").unwrap();
        assert_eq!(null_sum.data_type(), &DataType::Int64);
        assert_eq!(null_sum.null_count(), 3);
    }

    #[test]
    fn case_sub_batches_take_only_the_columns_an_expression_reads() {
        let b = batch(vec![
            (
                "a",
                Arc::new(Int64Array::from(vec![10, 20, 30])) as ArrayRef,
            ),
            ("b", Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef),
            (
                "c",
                Arc::new(StringArray::from(vec!["x", "y", "z"])) as ArrayRef,
            ),
        ]);
        let rows = UInt32Array::from(vec![2u32, 0]);
        let a_plus_one = Expr::parse("a + 1").unwrap();
        let sub = sub_batch(&b, &rows, &[&a_plus_one]).unwrap();
        assert_eq!(sub.num_columns(), 1);
        assert_eq!(sub.schema().field(0).name(), "a");
        assert_eq!(
            sub.column(0).as_primitive::<Int64Type>().values(),
            &[30, 10]
        );

        // An expression that reads no column still sees the row count.
        let constant = Expr::parse("1").unwrap();
        let none = sub_batch(&b, &rows, &[&constant]).unwrap();
        assert_eq!((none.num_columns(), none.num_rows()), (0, 2));

        // Every row taken in order is the batch itself, not a copy.
        let all = UInt32Array::from(vec![0u32, 1, 2]);
        let same = sub_batch(&b, &all, &[&a_plus_one]).unwrap();
        assert!(Arc::ptr_eq(same.column(0), b.column(0)));
        assert_eq!(same.num_columns(), 3);
    }

    #[test]
    fn a_narrowed_literal_meets_a_normalised_column() {
        let dec64: ArrayRef = Arc::new(
            arrow_array::Decimal64Array::from(vec![1050_i64, 10000])
                .with_precision_and_scale(10, 2)
                .unwrap(),
        );
        let half: ArrayRef =
            arrow_cast::cast(&Float32Array::from(vec![0.5, 2.0]), &DataType::Float16).unwrap();
        let dict: ArrayRef = Arc::new(
            arrow_array::DictionaryArray::<arrow_array::types::Int8Type>::try_new(
                arrow_array::Int8Array::from(vec![0, 1]),
                Arc::new(Int64Array::from(vec![1, 2])),
            )
            .unwrap(),
        );
        let b = batch(vec![("x", dec64), ("f", half), ("d", dict)]);
        // 10.50 and 100.00.
        assert_eq!(bools(&b, "x > 50"), [Some(false), Some(true)]);
        assert_eq!(bools(&b, "50 < x"), [Some(false), Some(true)]);
        assert_eq!(bools(&b, "x IN (100)"), [Some(false), Some(true)]);
        assert_eq!(bools(&b, "f > 1"), [Some(false), Some(true)]);
        let sum = eval_sql(&b, "d + 1").unwrap();
        let sum = arrow_cast::cast(&sum, &DataType::Int64).unwrap();
        assert_eq!(
            sum.as_primitive::<Int64Type>().iter().collect::<Vec<_>>(),
            [Some(2), Some(3)]
        );
    }

    #[test]
    fn date_trunc_truncates_in_the_inputs_zone() {
        let zoned = |zone: &str, ms: Vec<i64>| -> ArrayRef {
            Arc::new(TimestampMillisecondArray::from(ms).with_timezone(zone))
        };
        // 06:00 and 06:15 wall time at +05:30.
        let b = batch(vec![(
            "ts",
            zoned("+05:30", vec![1_767_227_400_000, 1_767_228_300_000]),
        )]);
        assert_eq!(
            bools(&b, "DATE_TRUNC('hour', ts) = ts"),
            [Some(true), Some(false)]
        );
        let expected = DataType::Timestamp(TimeUnit::Millisecond, Some("+05:30".into()));
        let out = eval_sql(&b, "DATE_TRUNC('hour', ts)").unwrap();
        assert_eq!(out.data_type(), &expected);
        assert_eq!(
            Expr::parse("DATE_TRUNC('hour', ts)")
                .unwrap()
                .data_type(&b.schema())
                .unwrap(),
            expected
        );

        // 2026-03-08T15:00Z is 11:00 EDT on the day New York moves its
        // clocks forward; local midnight was still EST, 05:00Z.
        let b = batch(vec![(
            "ts",
            zoned("America/New_York", vec![1_772_982_000_000]),
        )]);
        let out = eval_sql(&b, "DATE_TRUNC('day', ts)").unwrap();
        assert_eq!(
            out.as_primitive::<arrow_array::types::TimestampMillisecondType>()
                .value(0),
            1_772_946_000_000
        );
    }
}
