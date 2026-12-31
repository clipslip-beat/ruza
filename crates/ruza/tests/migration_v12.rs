#[path = "support/schema_fixture.rs"]
mod schema_fixture;
use ruza::{Registry, Runtime};
use sqlx::{SqlitePool, sqlite::SqliteConnectOptions};
use std::{path::Path, time::Duration};

async fn inspect(path: &Path) -> SqlitePool {
    sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(SqliteConnectOptions::new().filename(path))
        .await
        .unwrap()
}

async fn v11_fixture(path: &Path, archived: Option<serde_json::Value>) -> ruza::ThreadId {
    let runtime = Runtime::open(path, Registry::new()).await.unwrap();
    let thread = runtime
        .create_thread(Some("legacy thread".into()), None)
        .await
        .unwrap();
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);
    let pool = inspect(path).await;
    schema_fixture::strip_v15(&pool).await;
    for table in [
        "invocation_commands",
        "inbound_invocations",
        "child_invocations",
        "workspace_identity",
    ] {
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE {table}")))
            .execute(&pool)
            .await
            .unwrap();
    }
    sqlx::query("ALTER TABLE retrieval_documents DROP COLUMN metadata")
        .execute(&pool)
        .await
        .unwrap();
    let mut data = serde_json::to_value(&thread).unwrap();
    data.as_object_mut().unwrap().remove("archived");
    if let Some(value) = archived {
        data["archived"] = value;
    }
    sqlx::query("UPDATE threads SET data=? WHERE id=?")
        .bind(data.to_string())
        .bind(&thread.id)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO retrieval_documents(scope_kind,scope_id,source_id,version,model,dimensions,deleted,mode) VALUES ('resource','local','legacy',1,NULL,NULL,0,'keyword')").execute(&pool).await.unwrap();
    sqlx::query("ALTER TABLE calls DROP COLUMN kind")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("PRAGMA user_version=11")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    thread.id
}

fn backup_path(path: &Path) -> std::path::PathBuf {
    std::fs::read_dir(path.parent().unwrap())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|entry| {
            entry
                .file_name()
                .unwrap()
                .to_string_lossy()
                .contains(".pre-v12-")
        })
        .unwrap()
}

#[tokio::test]
async fn v12_migrates_old_metadata_and_keeps_a_v11_backup() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.sqlite");
    let id = v11_fixture(&path, None).await;
    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    assert!(!runtime.get_thread(&id).await.unwrap().archived);
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);
    let pool = inspect(&path).await;
    assert_eq!(
        sqlx::query_scalar::<_, i64>("PRAGMA user_version")
            .fetch_one(&pool)
            .await
            .unwrap(),
        23
    );
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT metadata FROM retrieval_documents")
            .fetch_one(&pool)
            .await
            .unwrap(),
        "{}"
    );
    for metadata in [
        "[]".to_owned(),
        "null".to_owned(),
        "broken".to_owned(),
        format!("{{\"x\":\"{}\"}}", "中".repeat(6000)),
    ] {
        assert!(
            sqlx::query("UPDATE retrieval_documents SET metadata=?")
                .bind(metadata)
                .execute(&pool)
                .await
                .is_err()
        );
    }
    pool.close().await;
    let backup = inspect(&backup_path(&path)).await;
    assert_eq!(
        sqlx::query_scalar::<_, i64>("PRAGMA user_version")
            .fetch_one(&backup)
            .await
            .unwrap(),
        11
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM pragma_table_info('retrieval_documents') WHERE name='metadata'"
        )
        .fetch_one(&backup)
        .await
        .unwrap(),
        0
    );
    backup.close().await;
    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[tokio::test]
async fn v12_invalid_thread_rolls_back_schema_and_version() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.sqlite");
    v11_fixture(&path, Some(serde_json::json!("invalid"))).await;
    assert!(Runtime::open(&path, Registry::new()).await.is_err());
    let pool = inspect(&path).await;
    assert_eq!(
        sqlx::query_scalar::<_, i64>("PRAGMA user_version")
            .fetch_one(&pool)
            .await
            .unwrap(),
        11
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM pragma_table_info('retrieval_documents') WHERE name='metadata'"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT json_extract(data,'$.archived') FROM threads")
            .fetch_one(&pool)
            .await
            .unwrap(),
        "invalid"
    );
    assert!(backup_path(&path).exists());
    pool.close().await;
}

#[tokio::test]
async fn v12_rejects_missing_metadata_column_without_repairing_silently() {
    for missing_column in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("workspace.sqlite");
        v11_fixture(&path, Some(serde_json::json!(false))).await;
        let pool = inspect(&path).await;
        if !missing_column {
            sqlx::query(
                "ALTER TABLE retrieval_documents ADD COLUMN metadata TEXT NOT NULL DEFAULT '{}'",
            )
            .execute(&pool)
            .await
            .unwrap();
        }
        sqlx::query("PRAGMA user_version=12")
            .execute(&pool)
            .await
            .unwrap();
        pool.close().await;
        assert!(Runtime::open(&path, Registry::new()).await.is_err());
        let pool = inspect(&path).await;
        assert_eq!(
            sqlx::query_scalar::<_, i64>("PRAGMA user_version")
                .fetch_one(&pool)
                .await
                .unwrap(),
            12
        );
        pool.close().await;
    }
}
