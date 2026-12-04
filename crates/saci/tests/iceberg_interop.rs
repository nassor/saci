#![cfg(all(feature = "connector-file", feature = "codec-parquet"))]
//! Iceberg v2 interoperability: PyIceberg and DuckDB read tables saci writes,
//! and saci reads a table PyIceberg writes (with a delete, a renamed column and
//! an added column).
//!
//! These need external tools, so the binary is left out of the default nextest
//! profile and runs under `ci`. A missing tool fails the test with the install
//! command:
//!
//! ```text
//! python -m pip install --user -r crates/saci/tests/fixtures/iceberg/requirements.txt
//! ```

use std::path::Path;
use std::process::Command;
use std::sync::Arc;

use arrow_array::{
    Array, Date32Array, Decimal128Array, Int64Array, RecordBatch, StringArray,
    TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use serde_json::{Value, json};
use tempfile::TempDir;

use saci::codec::Codec;
use saci::codec::parquet::ParquetCodec;
use saci::connector::file::{
    FileRotateConfig, FileSink, FileSinkConfig, FileSource, FileSourceConfig,
};
use saci::connector::table_format::{
    TableFormatKind, TableFormatSinkConfig, TableFormatSourceConfig, TableWriteMode,
};
use saci::io::{Sink, Source};

const INSTALL: &str =
    "python -m pip install --user -r crates/saci/tests/fixtures/iceberg/requirements.txt";

fn fixture(name: &str) -> String {
    format!(
        "{}/tests/fixtures/iceberg/{name}",
        env!("CARGO_MANIFEST_DIR")
    )
}

/// The interpreter: `python3`, else `python`.
fn python() -> &'static str {
    for candidate in ["python3", "python"] {
        if Command::new(candidate)
            .arg("--version")
            .output()
            .is_ok_and(|o| o.status.success())
        {
            return candidate;
        }
    }
    panic!("no Python interpreter on PATH; install Python, then run: {INSTALL}");
}

/// Run Python with `args`; panics with the output when it fails.
fn run_python(args: &[&str]) -> String {
    let output = Command::new(python())
        .args(args)
        .output()
        .expect("python starts");
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    assert!(
        output.status.success(),
        "python {args:?} failed ({}):\nstdout: {stdout}\nstderr: {}\n(tools missing? run: {INSTALL})",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    stdout
}

fn file_uri(path: &Path) -> String {
    let text = path.to_string_lossy().replace('\\', "/");
    if text.starts_with('/') {
        format!("file://{text}")
    } else {
        format!("file:///{text}")
    }
}

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, true),
        Field::new("amount", DataType::Decimal128(10, 2), true),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
        Field::new("d", DataType::Date32, true),
    ]))
}

/// `(id, region, unscaled amount, timestamp µs, date days)`.
type Row = (i64, &'static str, i128, i64, i32);

/// 2026-01-01T00:00:00Z in microseconds, and 2026-01-01 in days.
const T0: i64 = 1_767_225_600_000_000;
const DAY0: i32 = 20_454;
const DAY_US: i64 = 86_400_000_000;

fn run_one() -> Vec<Row> {
    vec![
        (1, "us", 1050, T0, DAY0),
        (2, "eu", 2025, T0 + DAY_US, DAY0 + 1),
        (3, "eu", 3000, T0 + 2 * DAY_US, DAY0 + 2),
        (4, "us", 4010, T0 + 3 * DAY_US, DAY0 + 3),
        (5, "ap", 5005, T0 + 4 * DAY_US, DAY0 + 4),
    ]
}

/// Run 2 replaces every `eu` row.
fn run_two() -> Vec<Row> {
    vec![
        (2, "eu", 2100, T0 + 10 * DAY_US, DAY0 + 10),
        (6, "eu", 6100, T0 + 11 * DAY_US, DAY0 + 11),
    ]
}

fn batch(rows: &[Row]) -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))),
            Arc::new(
                Decimal128Array::from_iter_values(rows.iter().map(|r| r.2))
                    .with_precision_and_scale(10, 2)
                    .unwrap(),
            ),
            Arc::new(
                TimestampMicrosecondArray::from_iter_values(rows.iter().map(|r| r.3))
                    .with_timezone("UTC"),
            ),
            Arc::new(Date32Array::from_iter_values(rows.iter().map(|r| r.4))),
        ],
    )
    .unwrap()
}

/// The JSON form `read_with_pyiceberg.py` compares: sorted by id.
fn expected_json(rows: &[Row]) -> Value {
    let mut rows = rows.to_vec();
    rows.sort_by_key(|r| r.0);
    Value::Array(
        rows.iter()
            .map(|&(id, region, amount, ts, d)| {
                let secs = ts.div_euclid(1_000_000);
                let (days, rest) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
                let date = |days: i64| {
                    let z = days + 719_468;
                    let era = z.div_euclid(146_097);
                    let doe = z.rem_euclid(146_097);
                    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
                    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
                    let mp = (5 * doy + 2) / 153;
                    let day = doy - (153 * mp + 2) / 5 + 1;
                    let month = if mp < 10 { mp + 3 } else { mp - 9 };
                    let year = yoe + era * 400 + i64::from(month <= 2);
                    format!("{year:04}-{month:02}-{day:02}")
                };
                json!({
                    "id": id,
                    "region": region,
                    "amount": format!("{}.{:02}", amount / 100, amount % 100),
                    "ts": format!(
                        "{}T{:02}:{:02}:{:02}+00:00",
                        date(days),
                        rest / 3600,
                        (rest / 60) % 60,
                        rest % 60
                    ),
                    "d": date(i64::from(d)),
                })
            })
            .collect(),
    )
}

fn sink_config(dir: &Path, mode: TableWriteMode) -> FileSinkConfig {
    let mut config = FileSinkConfig::new(dir);
    config.partition_by = vec!["region".to_string()];
    config.include_partition_columns = true;
    config.rotate = Some(FileRotateConfig {
        suffix: ".parquet".to_string(),
        ..Default::default()
    });
    config.table_format = Some(TableFormatSinkConfig {
        kind: TableFormatKind::Iceberg,
        write_mode: mode,
        merge_keys: Vec::new(),
        schema_evolution: false,
        compact_min_files: None,
        compact_target_bytes: 134_217_728,
        max_commit_retries: 5,
    });
    config
}

async fn write_run(dir: &Path, mode: TableWriteMode, rows: &[Row]) {
    let mut sink = FileSink::new(
        sink_config(dir, mode),
        schema(),
        Arc::new(ParquetCodec::new()),
    )
    .expect("sink");
    sink.write_batch(&batch(rows)).await.expect("write");
    sink.finish().await.expect("finish");
}

/// Two runs: an append of five rows, then an overwrite of region `eu`.
async fn saci_table() -> TempDir {
    let dir = TempDir::new().unwrap();
    write_run(dir.path(), TableWriteMode::Append, &run_one()).await;
    write_run(dir.path(), TableWriteMode::Overwrite, &run_two()).await;
    dir
}

fn final_rows() -> Vec<Row> {
    let mut rows: Vec<Row> = run_one().into_iter().filter(|r| r.1 != "eu").collect();
    rows.extend(run_two());
    rows
}

#[tokio::test]
async fn pyiceberg_reads_saci_table() {
    let dir = saci_table().await;
    let expected = TempDir::new().unwrap();
    let expected_path = expected.path().join("expected.json");
    let final_rows = final_rows();
    std::fs::write(
        &expected_path,
        json!({
            "final": expected_json(&final_rows),
            "first": expected_json(&run_one()),
            "eu_count": final_rows.iter().filter(|r| r.1 == "eu").count(),
            "operations": ["append", "overwrite"],
        })
        .to_string(),
    )
    .unwrap();
    let metadata = file_uri(&dir.path().join("metadata/v2.metadata.json"));
    let out = run_python(&[
        &fixture("read_with_pyiceberg.py"),
        &metadata,
        expected_path.to_str().unwrap(),
    ]);
    assert_eq!(out.trim(), "OK");
}

#[tokio::test]
async fn duckdb_reads_saci_table() {
    let dir = saci_table().await;
    let table = dir.path().to_string_lossy().replace('\\', "/");
    let code = r#"
import json, sys
import duckdb

con = duckdb.connect()
con.execute("INSTALL iceberg")
con.execute("LOAD iceberg")
scan = "iceberg_scan('" + sys.argv[1] + "')"
count, total = con.execute(f"SELECT count(*), sum(id) FROM {scan}").fetchone()
groups = con.execute(f"SELECT region, count(*) FROM {scan} GROUP BY region ORDER BY region").fetchall()
print(json.dumps({"count": count, "sum": int(total), "groups": groups}))
"#;
    let out = run_python(&["-c", code, &table]);
    let got: Value = serde_json::from_str(out.lines().last().unwrap()).unwrap();
    let rows = final_rows();
    assert_eq!(got["count"], rows.len());
    assert_eq!(got["sum"], rows.iter().map(|r| r.0).sum::<i64>());
    let mut groups: Vec<(&str, usize)> = Vec::new();
    for region in ["ap", "eu", "us"] {
        groups.push((region, rows.iter().filter(|r| r.1 == region).count()));
    }
    let want: Vec<Value> = groups.iter().map(|(r, n)| json!([r, n])).collect();
    assert_eq!(got["groups"], Value::Array(want));
}

async fn read_table(
    path: &Path,
    version: Option<u64>,
) -> Vec<(i64, Option<String>, Option<f64>, Option<String>)> {
    let mut config = FileSourceConfig::new(path);
    config.table_format = Some(TableFormatSourceConfig {
        kind: TableFormatKind::Iceberg,
        version,
        timestamp_as_of: None,
        schema_evolution: false,
    });
    let codec: Arc<dyn Codec> = Arc::new(ParquetCodec::new());
    let mut source = FileSource::new_async(config, None, codec)
        .await
        .expect("source");
    let mut rows = Vec::new();
    while let Some(batch) = source.next_batch().await.expect("batch") {
        let ids = batch
            .column_by_name("id")
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .expect("id");
        let regions = batch
            .column_by_name("region")
            .and_then(|c| c.as_any().downcast_ref::<StringArray>())
            .expect("region");
        // The measure is `amount` before the rename and `total` after.
        let measure = batch
            .column_by_name("total")
            .or_else(|| batch.column_by_name("amount"))
            .expect("amount or total");
        let measure = arrow_cast::cast(measure, &DataType::Float64).unwrap();
        let measure = measure
            .as_any()
            .downcast_ref::<arrow_array::Float64Array>()
            .unwrap()
            .clone();
        let notes = batch
            .column_by_name("note")
            .and_then(|c| c.as_any().downcast_ref::<StringArray>().cloned());
        for i in 0..batch.num_rows() {
            rows.push((
                ids.value(i),
                regions.is_valid(i).then(|| regions.value(i).to_string()),
                measure.is_valid(i).then(|| measure.value(i)),
                notes
                    .as_ref()
                    .and_then(|n| n.is_valid(i).then(|| n.value(i).to_string())),
            ));
        }
    }
    rows.sort_by_key(|r| r.0);
    rows
}

#[tokio::test]
async fn saci_reads_pyiceberg_table() {
    let warehouse = TempDir::new().unwrap();
    let out = run_python(&[
        &fixture("write_with_pyiceberg.py"),
        warehouse.path().to_str().unwrap(),
    ]);
    let made: Value = serde_json::from_str(out.lines().last().unwrap()).unwrap();
    let location = made["location"].as_str().unwrap();
    let first = made["first_snapshot_id"].as_u64().expect("a snapshot id");
    let path = location
        .strip_prefix("file://")
        .unwrap_or(location)
        .to_string();
    // `file:///C:/x` carries a slash before the drive letter.
    let path = if cfg!(windows) {
        path.trim_start_matches('/').to_string()
    } else {
        path
    };
    let path = Path::new(&path);

    // The table has no hint and a catalog-style metadata name; the delete of
    // id 2, the rename of `amount` and the new `note` column all show.
    let rows = read_table(path, None).await;
    let ids: Vec<i64> = rows.iter().map(|r| r.0).collect();
    assert_eq!(ids, [1, 3, 4, 5, 6]);
    let notes: Vec<Option<&str>> = rows.iter().map(|r| r.3.as_deref()).collect();
    assert_eq!(notes, [None, None, None, None, Some("late")]);
    let totals: Vec<Option<f64>> = rows.iter().map(|r| r.2).collect();
    assert_eq!(
        totals,
        [Some(1.5), Some(3.5), Some(4.5), Some(5.5), Some(6.5)]
    );

    // The first snapshot reads as it was: ids 1 to 3, `amount`, no `note`.
    let early = read_table(path, Some(first)).await;
    let ids: Vec<i64> = early.iter().map(|r| r.0).collect();
    assert_eq!(ids, [1, 2, 3]);
    assert!(early.iter().all(|r| r.3.is_none()));
}
