use ruza::{CallId, Registry, RunId, Runtime, ThreadId, schemars};
use serde_json::json;

#[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
struct Typed {
    run: RunId,
    thread: Option<ThreadId>,
    calls: Vec<CallId>,
}
#[derive(schemars::JsonSchema)]
#[schemars(rename = "Typed")]
#[allow(dead_code)]
struct Plain {
    run: String,
    thread: Option<String>,
    calls: Vec<String>,
}

#[test]
fn typed_ids_look_like_plain_strings_in_json_and_schemas() {
    let value = json!({"run": "run_1", "thread": null, "calls": ["call_1", "call_2"]});
    let typed: Typed = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(typed.run, "run_1");
    assert_eq!(typed.calls[1].as_str(), "call_2");
    assert_eq!(value["run"], typed.run);
    assert_eq!(format!("{:>7}", typed.run), "  run_1");
    assert_eq!(serde_json::to_value(&typed).unwrap(), value);
    assert_eq!(schemars::schema_for!(Typed), schemars::schema_for!(Plain));
}

#[tokio::test]
async fn an_id_from_outside_finds_the_same_thread() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db"), Registry::new())
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let text: String = thread.id.clone().into();
    let found = runtime.get_thread(&ThreadId::from(text)).await.unwrap();
    assert_eq!(found.id, thread.id);
    let missing = runtime.get_thread(&"missing".into()).await;
    assert!(matches!(missing, Err(ruza::Error::NotFound(_))));
}
