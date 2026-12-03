//! The `polling` read strategy.

#![cfg(feature = "connector-turso")]

#[path = "common/turso.rs"]
mod common;

use saci::connector::turso::{TursoSource, TursoSourceConfig};

fn source(path: &str, batch_rows: usize) -> TursoSource {
    let body = format!(
        "name \"orders\"\n\
         batch_rows {batch_rows}\n\
         connection path=\"{}\"\n\
         mode kind=\"polling\" table=\"orders\" cursor_column=\"id\"\n\
         field \"id\" type=\"int64\" nullable=#false\n\
         field \"total\" type=\"float64\" nullable=#true\n",
        common::kdl_path(path)
    );
    let config: TursoSourceConfig = common::config_from_kdl(&body);
    TursoSource::new(config).expect("source builds")
}

async fn seed(path: &std::path::Path, ids: std::ops::RangeInclusive<i64>) {
    let conn = common::connect(path).await;
    for id in ids {
        common::exec(
            &conn,
            &format!("INSERT INTO orders (id, total) VALUES ({id}, {id}.5)"),
        )
        .await;
    }
}

#[tokio::test]
async fn polling_resumes_from_its_durable_offset() {
    let db = common::temp_db();
    let conn = common::connect(&db.path).await;
    common::exec(
        &conn,
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, total REAL)",
    )
    .await;
    drop(conn);
    seed(&db.path, 1..=5).await;

    // One cycle reads every row, however the batches fall.
    let mut first = source(&db.path_str(), 2);
    assert_eq!(common::drain(&mut first).await, 5);
    // A second cycle is caught up.
    assert_eq!(common::drain(&mut first).await, 0);
    drop(first);

    // The committed cursor is durable.
    let conn = common::connect(&db.path).await;
    assert_eq!(
        common::scalar_text(
            &conn,
            "SELECT cursor_value FROM saci_source_offsets WHERE source_name = 'orders'"
        )
        .await,
        "5"
    );
    drop(conn);

    seed(&db.path, 6..=8).await;

    // A fresh instance resumes past the five rows already delivered.
    let mut second = source(&db.path_str(), 2);
    assert_eq!(common::drain(&mut second).await, 3);
}

#[tokio::test]
async fn polling_rejects_an_empty_offset_table_row_gracefully() {
    let db = common::temp_db();
    let conn = common::connect(&db.path).await;
    common::exec(
        &conn,
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, total REAL)",
    )
    .await;
    drop(conn);

    // No rows at all: the first cycle is simply empty.
    let mut src = source(&db.path_str(), 4);
    assert_eq!(common::drain(&mut src).await, 0);
}

#[tokio::test]
async fn an_origin_seek_clears_the_offset_and_rereads_the_table() {
    use saci::io::{SeekOutcome, SeekTarget, Source};

    let db = common::temp_db();
    let conn = common::connect(&db.path).await;
    common::exec(
        &conn,
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, total REAL)",
    )
    .await;
    drop(conn);
    seed(&db.path, 1..=3).await;

    let mut src = source(&db.path_str(), 2);
    assert_eq!(common::drain(&mut src).await, 3);
    // Caught up: the second cycle also commits the cursor.
    assert_eq!(common::drain(&mut src).await, 0);

    let outcome = src
        .seek(&SeekTarget {
            unix_ms: 0,
            position: None,
        })
        .await
        .expect("seek");
    assert!(
        matches!(outcome, SeekOutcome::Rewound { .. }),
        "{outcome:?}"
    );

    // The offset row is gone, so the table is read again from its first row.
    let conn = common::connect(&db.path).await;
    assert_eq!(
        common::scalar_i64(
            &conn,
            "SELECT COUNT(*) FROM saci_source_offsets WHERE source_name = 'orders'"
        )
        .await,
        0
    );
    drop(conn);
    assert_eq!(common::drain(&mut src).await, 3);
}

#[tokio::test]
async fn a_token_seek_resumes_after_the_position_it_names() {
    use saci::io::{SeekOutcome, SeekTarget, Source};

    let db = common::temp_db();
    let conn = common::connect(&db.path).await;
    common::exec(
        &conn,
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, total REAL)",
    )
    .await;
    drop(conn);
    seed(&db.path, 1..=5).await;

    let mut src = source(&db.path_str(), 2);
    let token = serde_json::to_vec(&("2", None::<String>)).expect("token");
    let outcome = src
        .seek(&SeekTarget {
            unix_ms: 1,
            position: Some(token),
        })
        .await
        .expect("seek");
    assert!(
        matches!(outcome, SeekOutcome::Rewound { .. }),
        "{outcome:?}"
    );
    assert_eq!(
        common::drain(&mut src).await,
        3,
        "rows 3..=5 follow cursor 2"
    );
    assert!(src.position().is_some());
}
