#![cfg(feature = "wasm")]
//! Integration tests for capability-sandboxed WASM plugin tools, AOT caching, resource bounds,
//! and interoperability with durable Agents and Code Mode.

use ruza::{
    AgentDefinition, AgentModel, Registry, RunStatus, Runtime, ScriptedTurn, StartRun, Target,
    TargetKind,
    wasm_tools::{WasmAbi, WasmCapabilities, WasmTool, WasmToolLimits, WasmToolManifest},
};
use serde_json::json;
use std::{fs, path::PathBuf, time::Duration};

/// Builds a tiny, valid Core WebAssembly module (`ruza_tool_v1`) in pure Rust with zero external
/// build tools. Encodes custom `execute` behavior cleanly for deterministic CI testing.
mod tiny_wasm {
    fn leb_u32(mut v: u32, out: &mut Vec<u8>) {
        loop {
            let mut b = (v & 0x7f) as u8;
            v >>= 7;
            if v != 0 {
                b |= 0x80;
            }
            out.push(b);
            if v == 0 {
                break;
            }
        }
    }

    fn leb_i32(mut v: i32, out: &mut Vec<u8>) {
        loop {
            let byte = (v & 0x7f) as u8;
            v >>= 7;
            let done = (v == 0 && (byte & 0x40) == 0) || (v == -1 && (byte & 0x40) != 0);
            out.push(if done { byte } else { byte | 0x80 });
            if done {
                break;
            }
        }
    }

    fn section(id: u8, payload: &[u8], out: &mut Vec<u8>) {
        out.push(id);
        leb_u32(payload.len() as u32, out);
        out.extend_from_slice(payload);
    }

    fn str_enc(s: &str, out: &mut Vec<u8>) {
        leb_u32(s.len() as u32, out);
        out.extend_from_slice(s.as_bytes());
    }

    fn func_type(params: &[u8], results: &[u8], out: &mut Vec<u8>) {
        out.push(0x60);
        leb_u32(params.len() as u32, out);
        out.extend_from_slice(params);
        leb_u32(results.len() as u32, out);
        out.extend_from_slice(results);
    }

    const I32: u8 = 0x7f;

    /// Echoes the JSON input back via `ruza_host.set_output` and emits a `progress` line.
    pub fn echo_with_progress(progress_msg: &str) -> Vec<u8> {
        let mut wasm = b"\0asm\x01\x00\x00\x00".to_vec();

        // Types:
        // 0: (i32, i32) -> i32  [set_output, execute]
        // 1: (i32, i32) -> ()   [progress]
        // 2: (i32) -> i32       [alloc]
        let mut types = Vec::new();
        leb_u32(3, &mut types);
        func_type(&[I32, I32], &[I32], &mut types);
        func_type(&[I32, I32], &[], &mut types);
        func_type(&[I32], &[I32], &mut types);
        section(1, &types, &mut wasm);

        // Imports: func 0 = ruza_host.set_output (type 0), func 1 = ruza_host.progress (type 1)
        let mut imports = Vec::new();
        leb_u32(2, &mut imports);
        str_enc("ruza_host", &mut imports);
        str_enc("set_output", &mut imports);
        imports.push(0x00);
        leb_u32(0, &mut imports);
        str_enc("ruza_host", &mut imports);
        str_enc("progress", &mut imports);
        imports.push(0x00);
        leb_u32(1, &mut imports);
        section(2, &imports, &mut wasm);

        // Functions: func 2 = alloc (type 2), func 3 = execute (type 0)
        let mut funcs = Vec::new();
        leb_u32(2, &mut funcs);
        leb_u32(2, &mut funcs);
        leb_u32(0, &mut funcs);
        section(3, &funcs, &mut wasm);

        // Memory: 1 page (64 KiB)
        let mut mem = Vec::new();
        leb_u32(1, &mut mem);
        mem.push(0x00);
        leb_u32(1, &mut mem);
        section(5, &mem, &mut wasm);

        // Exports: memory, alloc (func 2), execute (func 3)
        let mut exports = Vec::new();
        leb_u32(3, &mut exports);
        str_enc("memory", &mut exports);
        exports.push(0x02);
        leb_u32(0, &mut exports);
        str_enc("alloc", &mut exports);
        exports.push(0x00);
        leb_u32(2, &mut exports);
        str_enc("execute", &mut exports);
        exports.push(0x00);
        leb_u32(3, &mut exports);
        section(7, &exports, &mut wasm);

        // Code:
        // alloc(_len): return 1024
        let mut body_alloc = vec![0x00]; // 0 locals
        body_alloc.push(0x41); // i32.const 1024
        leb_i32(1024, &mut body_alloc);
        body_alloc.push(0x0b); // end

        // execute(ptr, len):
        //   call progress(0, progress_msg.len())
        //   call set_output(ptr, len)
        //   return 0
        let mut body_exec = vec![0x00];
        body_exec.push(0x41);
        leb_i32(0, &mut body_exec);
        body_exec.push(0x41);
        leb_i32(progress_msg.len() as i32, &mut body_exec);
        body_exec.push(0x10); // call 1 (progress)
        leb_u32(1, &mut body_exec);
        body_exec.push(0x20); // local.get 0 (ptr)
        leb_u32(0, &mut body_exec);
        body_exec.push(0x20); // local.get 1 (len)
        leb_u32(1, &mut body_exec);
        body_exec.push(0x10); // call 0 (set_output)
        leb_u32(0, &mut body_exec);
        body_exec.push(0x1a); // drop
        body_exec.push(0x41); // i32.const 0
        leb_i32(0, &mut body_exec);
        body_exec.push(0x0b); // end

        let mut code = Vec::new();
        leb_u32(2, &mut code);
        leb_u32(body_alloc.len() as u32, &mut code);
        code.extend_from_slice(&body_alloc);
        leb_u32(body_exec.len() as u32, &mut code);
        code.extend_from_slice(&body_exec);
        section(10, &code, &mut wasm);

        // Data segment at offset 0 holding progress_msg
        let mut data = Vec::new();
        leb_u32(1, &mut data);
        data.push(0x00); // active memory 0
        data.push(0x41); // i32.const 0
        leb_i32(0, &mut data);
        data.push(0x0b);
        leb_u32(progress_msg.len() as u32, &mut data);
        data.extend_from_slice(progress_msg.as_bytes());
        section(11, &data, &mut wasm);

        wasm
    }

    /// Reads a fixed path via `ruza_host.read_file` and emits it verbatim via `set_output`.
    pub fn read_file_module(path: &str) -> Vec<u8> {
        let mut wasm = b"\0asm\x01\x00\x00\x00".to_vec();

        // Types:
        // 0: (i32, i32) -> i32             [set_output, execute]
        // 1: (i32, i32, i32, i32) -> i32   [read_file]
        // 2: (i32) -> i32                  [alloc]
        let mut types = Vec::new();
        leb_u32(3, &mut types);
        func_type(&[I32, I32], &[I32], &mut types);
        func_type(&[I32, I32, I32, I32], &[I32], &mut types);
        func_type(&[I32], &[I32], &mut types);
        section(1, &types, &mut wasm);

        let mut imports = Vec::new();
        leb_u32(2, &mut imports);
        str_enc("ruza_host", &mut imports);
        str_enc("set_output", &mut imports);
        imports.push(0x00);
        leb_u32(0, &mut imports);
        str_enc("ruza_host", &mut imports);
        str_enc("read_file", &mut imports);
        imports.push(0x00);
        leb_u32(1, &mut imports);
        section(2, &imports, &mut wasm);

        let mut funcs = Vec::new();
        leb_u32(2, &mut funcs);
        leb_u32(2, &mut funcs);
        leb_u32(0, &mut funcs);
        section(3, &funcs, &mut wasm);

        let mut mem = Vec::new();
        leb_u32(1, &mut mem);
        mem.push(0x00);
        leb_u32(1, &mut mem);
        section(5, &mem, &mut wasm);

        let mut exports = Vec::new();
        leb_u32(3, &mut exports);
        str_enc("memory", &mut exports);
        exports.push(0x02);
        leb_u32(0, &mut exports);
        str_enc("alloc", &mut exports);
        exports.push(0x00);
        leb_u32(2, &mut exports);
        str_enc("execute", &mut exports);
        exports.push(0x00);
        leb_u32(3, &mut exports);
        section(7, &exports, &mut wasm);

        let mut body_alloc = vec![0x00, 0x41];
        leb_i32(4096, &mut body_alloc);
        body_alloc.push(0x0b);

        // execute(_ptr, _len):
        //   local 2 = read_file(0, path.len(), 2048, 2048)
        //   if local 2 < 0 { return 1 }
        //   set_output(2048, local 2); return 0
        let mut body_exec = vec![0x01, 0x01, I32]; // 1 i32 local (index 2)
        body_exec.push(0x41);
        leb_i32(0, &mut body_exec);
        body_exec.push(0x41);
        leb_i32(path.len() as i32, &mut body_exec);
        body_exec.push(0x41);
        leb_i32(2048, &mut body_exec);
        body_exec.push(0x41);
        leb_i32(2048, &mut body_exec);
        body_exec.push(0x10); // call 1 (read_file)
        leb_u32(1, &mut body_exec);
        body_exec.push(0x22); // local.tee 2
        leb_u32(2, &mut body_exec);
        body_exec.push(0x41);
        leb_i32(0, &mut body_exec);
        body_exec.push(0x48); // i32.lt_s
        body_exec.push(0x04); // if (result i32)
        body_exec.push(I32);
        body_exec.push(0x41);
        leb_i32(1, &mut body_exec);
        body_exec.push(0x05); // else
        body_exec.push(0x41);
        leb_i32(2048, &mut body_exec);
        body_exec.push(0x20);
        leb_u32(2, &mut body_exec);
        body_exec.push(0x10); // call 0 (set_output)
        leb_u32(0, &mut body_exec);
        body_exec.push(0x1a); // drop
        body_exec.push(0x41);
        leb_i32(0, &mut body_exec);
        body_exec.push(0x0b); // end if
        body_exec.push(0x0b); // end func

        let mut code = Vec::new();
        leb_u32(2, &mut code);
        leb_u32(body_alloc.len() as u32, &mut code);
        code.extend_from_slice(&body_alloc);
        leb_u32(body_exec.len() as u32, &mut code);
        code.extend_from_slice(&body_exec);
        section(10, &code, &mut wasm);

        let mut data = Vec::new();
        leb_u32(1, &mut data);
        data.push(0x00);
        data.push(0x41);
        leb_i32(0, &mut data);
        data.push(0x0b);
        leb_u32(path.len() as u32, &mut data);
        data.extend_from_slice(path.as_bytes());
        section(11, &data, &mut wasm);

        wasm
    }

    /// Writes `payload` to `path` via `ruza_host.write_file` and outputs `{"written":true}`.
    pub fn write_file_module(path: &str, payload: &str) -> Vec<u8> {
        let mut wasm = b"\0asm\x01\x00\x00\x00".to_vec();
        let ok_json = r#"{"written":true}"#;
        let path_off = 0i32;
        let payload_off = 256i32;
        let ok_off = 512i32;

        let mut types = Vec::new();
        leb_u32(3, &mut types);
        func_type(&[I32, I32], &[I32], &mut types);
        func_type(&[I32, I32, I32, I32], &[I32], &mut types);
        func_type(&[I32], &[I32], &mut types);
        section(1, &types, &mut wasm);

        let mut imports = Vec::new();
        leb_u32(2, &mut imports);
        str_enc("ruza_host", &mut imports);
        str_enc("set_output", &mut imports);
        imports.push(0x00);
        leb_u32(0, &mut imports);
        str_enc("ruza_host", &mut imports);
        str_enc("write_file", &mut imports);
        imports.push(0x00);
        leb_u32(1, &mut imports);
        section(2, &imports, &mut wasm);

        let mut funcs = Vec::new();
        leb_u32(2, &mut funcs);
        leb_u32(2, &mut funcs);
        leb_u32(0, &mut funcs);
        section(3, &funcs, &mut wasm);

        let mut mem = Vec::new();
        leb_u32(1, &mut mem);
        mem.push(0x00);
        leb_u32(1, &mut mem);
        section(5, &mem, &mut wasm);

        let mut exports = Vec::new();
        leb_u32(3, &mut exports);
        str_enc("memory", &mut exports);
        exports.push(0x02);
        leb_u32(0, &mut exports);
        str_enc("alloc", &mut exports);
        exports.push(0x00);
        leb_u32(2, &mut exports);
        str_enc("execute", &mut exports);
        exports.push(0x00);
        leb_u32(3, &mut exports);
        section(7, &exports, &mut wasm);

        let mut body_alloc = vec![0x00, 0x41];
        leb_i32(4096, &mut body_alloc);
        body_alloc.push(0x0b);

        let mut body_exec = vec![0x00];
        body_exec.push(0x41);
        leb_i32(path_off, &mut body_exec);
        body_exec.push(0x41);
        leb_i32(path.len() as i32, &mut body_exec);
        body_exec.push(0x41);
        leb_i32(payload_off, &mut body_exec);
        body_exec.push(0x41);
        leb_i32(payload.len() as i32, &mut body_exec);
        body_exec.push(0x10); // call 1 (write_file)
        leb_u32(1, &mut body_exec);
        body_exec.push(0x45); // i32.eqz
        body_exec.push(0x04); // if (result i32)
        body_exec.push(I32);
        body_exec.push(0x41);
        leb_i32(ok_off, &mut body_exec);
        body_exec.push(0x41);
        leb_i32(ok_json.len() as i32, &mut body_exec);
        body_exec.push(0x10); // call 0 (set_output)
        leb_u32(0, &mut body_exec);
        body_exec.push(0x1a);
        body_exec.push(0x41);
        leb_i32(0, &mut body_exec);
        body_exec.push(0x05); // else
        body_exec.push(0x41);
        leb_i32(1, &mut body_exec);
        body_exec.push(0x0b); // end if
        body_exec.push(0x0b); // end func

        let mut code = Vec::new();
        leb_u32(2, &mut code);
        leb_u32(body_alloc.len() as u32, &mut code);
        code.extend_from_slice(&body_alloc);
        leb_u32(body_exec.len() as u32, &mut code);
        code.extend_from_slice(&body_exec);
        section(10, &code, &mut wasm);

        let mut data = Vec::new();
        leb_u32(3, &mut data);
        for (off, bytes) in [
            (path_off, path.as_bytes()),
            (payload_off, payload.as_bytes()),
            (ok_off, ok_json.as_bytes()),
        ] {
            data.push(0x00);
            data.push(0x41);
            leb_i32(off, &mut data);
            data.push(0x0b);
            leb_u32(bytes.len() as u32, &mut data);
            data.extend_from_slice(bytes);
        }
        section(11, &data, &mut wasm);

        wasm
    }

    /// Runs an infinite loop to verify fuel/epoch interruption.
    pub fn infinite_loop_module() -> Vec<u8> {
        let mut wasm = b"\0asm\x01\x00\x00\x00".to_vec();
        let mut types = Vec::new();
        leb_u32(2, &mut types);
        func_type(&[I32], &[I32], &mut types);
        func_type(&[I32, I32], &[I32], &mut types);
        section(1, &types, &mut wasm);

        let mut funcs = Vec::new();
        leb_u32(2, &mut funcs);
        leb_u32(0, &mut funcs);
        leb_u32(1, &mut funcs);
        section(3, &funcs, &mut wasm);

        let mut mem = Vec::new();
        leb_u32(1, &mut mem);
        mem.push(0x00);
        leb_u32(1, &mut mem);
        section(5, &mem, &mut wasm);

        let mut exports = Vec::new();
        leb_u32(3, &mut exports);
        str_enc("memory", &mut exports);
        exports.push(0x02);
        leb_u32(0, &mut exports);
        str_enc("alloc", &mut exports);
        exports.push(0x00);
        leb_u32(0, &mut exports);
        str_enc("execute", &mut exports);
        exports.push(0x00);
        leb_u32(1, &mut exports);
        section(7, &exports, &mut wasm);

        let mut body_alloc = vec![0x00, 0x41];
        leb_i32(1024, &mut body_alloc);
        body_alloc.push(0x0b);

        // loop { br 0 }
        let body_exec = vec![0x00, 0x03, 0x40, 0x0c, 0x00, 0x0b, 0x41, 0x00, 0x0b];
        let mut code = Vec::new();
        leb_u32(2, &mut code);
        leb_u32(body_alloc.len() as u32, &mut code);
        code.extend_from_slice(&body_alloc);
        leb_u32(body_exec.len() as u32, &mut code);
        code.extend_from_slice(&body_exec);
        section(10, &code, &mut wasm);
        wasm
    }
}

fn manifest(id: &str, read_only: bool) -> WasmToolManifest {
    WasmToolManifest {
        id: id.into(),
        version: "1".into(),
        description: format!("test wasm plugin {id}"),
        title: None,
        input_schema: json!({"type": "object"}),
        output_schema: json!({}),
        require_approval: None,
        read_only,
        strict: false,
    }
}

async fn settle(runtime: &Runtime, id: &ruza::RunId) -> ruza::Run {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if !matches!(run.status, RunStatus::Waiting | RunStatus::Running) {
                return run;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn wasm_tool_aot_cache_progress_and_durable_agent_execution() {
    let dir = tempfile::tempdir().unwrap();
    let cache_dir = dir.path().join("aot-cache");
    let wasm_path = dir.path().join("echo.wasm");
    fs::write(&wasm_path, tiny_wasm::echo_with_progress("wasm-step-1")).unwrap();

    let first = WasmTool::load_cached(
        manifest("wasm_echo", true),
        &wasm_path,
        WasmCapabilities::default(),
        WasmToolLimits::default(),
        &cache_dir,
    )
    .unwrap();
    assert_eq!(first.abi(), WasmAbi::CoreModule);
    assert!(!first.loaded_from_cache());

    // Second load hits the verified AOT cache on disk.
    let second = WasmTool::load_cached(
        manifest("wasm_echo", true),
        &wasm_path,
        WasmCapabilities::default(),
        WasmToolLimits::default(),
        &cache_dir,
    )
    .unwrap();
    assert!(second.loaded_from_cache());
    assert_eq!(first.sha256(), second.sha256());

    // Corrupting the cached artifact triggers integrity detection and clean recompilation.
    let cache_entry: PathBuf = fs::read_dir(&cache_dir)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let mut bytes = fs::read(&cache_entry).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 0xff;
    fs::write(&cache_entry, bytes).unwrap();
    let third = WasmTool::load_cached(
        manifest("wasm_echo", true),
        &wasm_path,
        WasmCapabilities::default(),
        WasmToolLimits::default(),
        &cache_dir,
    )
    .unwrap();
    assert!(!third.loaded_from_cache());

    let mut registry = Registry::new();
    registry.register_wasm_tool(third).unwrap();
    registry
        .register_agent(
            AgentDefinition::new(
                "wasm-agent",
                "1",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::tool_call("c1", "wasm_echo", json!({"n": 42})),
                        ScriptedTurn::text("done"),
                    ],
                },
            )
            .with_tools(["wasm_echo"]),
        )
        .unwrap();

    let runtime = Runtime::open(dir.path().join("db"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "wasm-req",
            thread.id,
            Target::new(TargetKind::Agent, "wasm-agent"),
            json!("run wasm"),
        ))
        .await
        .unwrap();
    let done = settle(&runtime, &run.id).await;
    assert_eq!(done.status, RunStatus::Success, "{done:?}");
    let events = runtime.events(&run.id, 0, 100).await.unwrap();
    let tool_res = events
        .events
        .iter()
        .find(|e| e.event_type == "tool-result")
        .unwrap();
    assert_eq!(tool_res.payload["result"], json!({"n": 42}));
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

#[tokio::test]
async fn wasm_tool_enforces_fs_capabilities_git_protection_approval_and_fuel() {
    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("workspace");
    fs::create_dir_all(ws.join(".git/hooks")).unwrap();
    fs::write(ws.join("data.json"), r#"{"secret":99}"#).unwrap();

    // 1. Read denied when allow_read_fs = false, allowed when allow_read_fs = true.
    let read_bytes = tiny_wasm::read_file_module("data.json");
    let denied_read = WasmTool::from_bytes(
        manifest("reader_denied", true),
        &read_bytes,
        WasmCapabilities::default(),
        WasmToolLimits::default(),
        None,
    )
    .unwrap();
    let allowed_read = WasmTool::from_bytes(
        manifest("reader_ok", true),
        &read_bytes,
        WasmCapabilities {
            workspace_root: Some(ws.clone()),
            allow_read_fs: true,
            ..Default::default()
        },
        WasmToolLimits::default(),
        None,
    )
    .unwrap();
    // 2. Traversal outside workspace is rejected even when allow_read_fs = true.
    let escape_bytes = tiny_wasm::read_file_module("../outside.txt");
    let escape_read = WasmTool::from_bytes(
        manifest("reader_escape", true),
        &escape_bytes,
        WasmCapabilities {
            workspace_root: Some(ws.clone()),
            allow_read_fs: true,
            ..Default::default()
        },
        WasmToolLimits::default(),
        None,
    )
    .unwrap();
    // 3. Writing .git/hooks is rejected even when allow_write_fs = true.
    let git_bytes = tiny_wasm::write_file_module(".git/hooks/pre-commit", "evil");
    let git_write = WasmTool::from_bytes(
        manifest("git_writer", false),
        &git_bytes,
        WasmCapabilities {
            workspace_root: Some(ws.clone()),
            allow_write_fs: true,
            ..Default::default()
        },
        WasmToolLimits::default(),
        None,
    )
    .unwrap();
    assert!(
        git_write.definition().require_approval,
        "write capability must default to require_approval = true"
    );
    // 4. Writing normal workspace file succeeds after approval.
    let ok_write_bytes = tiny_wasm::write_file_module("out/result.txt", "hello-wasm");
    let ok_write = WasmTool::from_bytes(
        manifest("ok_writer", false),
        &ok_write_bytes,
        WasmCapabilities {
            workspace_root: Some(ws.clone()),
            allow_write_fs: true,
            ..Default::default()
        },
        WasmToolLimits::default(),
        None,
    )
    .unwrap();
    // 5. Infinite loop is terminated cleanly by fuel exhaustion.
    let loop_tool = WasmTool::from_bytes(
        manifest("looper", true),
        &tiny_wasm::infinite_loop_module(),
        WasmCapabilities::default(),
        WasmToolLimits {
            max_fuel: 50_000,
            timeout_ms: 1_000,
            ..Default::default()
        },
        None,
    )
    .unwrap();

    let mut registry = Registry::new();
    for plugin in [
        denied_read,
        allowed_read,
        escape_read,
        git_write,
        ok_write,
        loop_tool,
    ] {
        registry.register_wasm_tool(plugin).unwrap();
    }
    let runtime = Runtime::open(dir.path().join("db"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();

    let denied_run = runtime
        .invoke_tool("req-denied", &thread.id, "reader_denied", json!({}))
        .await
        .unwrap();
    assert_eq!(denied_run.status, RunStatus::Failed, "{denied_run:?}");

    let ok_run = runtime
        .invoke_tool("req-ok", &thread.id, "reader_ok", json!({}))
        .await
        .unwrap();
    assert_eq!(ok_run.status, RunStatus::Success, "{ok_run:?}");
    assert_eq!(ok_run.output, Some(json!({"secret": 99})));

    let escape_run = runtime
        .invoke_tool("req-escape", &thread.id, "reader_escape", json!({}))
        .await
        .unwrap();
    assert_eq!(escape_run.status, RunStatus::Failed, "{escape_run:?}");

    // Write-capable WASM plugins default to require_approval = true, so they suspend first.
    let git_suspended = runtime
        .invoke_tool("req-git", &thread.id, "git_writer", json!({}))
        .await
        .unwrap();
    assert_eq!(git_suspended.status, RunStatus::Suspended);
    runtime
        .approve_tool_call(
            &git_suspended.id,
            &git_suspended.pending_approvals[0].call_id,
        )
        .await
        .unwrap();
    let git_done = settle(&runtime, &git_suspended.id).await;
    assert_eq!(git_done.status, RunStatus::Failed, "{git_done:?}");
    assert!(!ws.join(".git/hooks/pre-commit").exists());

    let write_suspended = runtime
        .invoke_tool("req-write", &thread.id, "ok_writer", json!({}))
        .await
        .unwrap();
    assert_eq!(write_suspended.status, RunStatus::Suspended);
    runtime
        .approve_tool_call(
            &write_suspended.id,
            &write_suspended.pending_approvals[0].call_id,
        )
        .await
        .unwrap();
    let write_done = settle(&runtime, &write_suspended.id).await;
    assert_eq!(write_done.status, RunStatus::Success, "{write_done:?}");
    assert_eq!(write_done.output, Some(json!({"written": true})));
    assert_eq!(
        fs::read_to_string(ws.join("out/result.txt")).unwrap(),
        "hello-wasm"
    );

    let loop_run = runtime
        .invoke_tool("req-loop", &thread.id, "looper", json!({}))
        .await
        .unwrap();
    assert_eq!(loop_run.status, RunStatus::Failed, "{loop_run:?}");
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

#[cfg(feature = "code-mode")]
#[tokio::test]
async fn read_only_wasm_plugin_works_inside_parallel_code_mode() {
    let dir = tempfile::tempdir().unwrap();
    let plugin = WasmTool::from_bytes(
        manifest("wasm_echo", true),
        &tiny_wasm::echo_with_progress("cm-wasm"),
        WasmCapabilities::default(),
        WasmToolLimits::default(),
        None,
    )
    .unwrap();
    let mut registry = Registry::new();
    registry.register_code_mode("execute_js", "1").unwrap();
    registry.register_wasm_tool(plugin).unwrap();
    registry
        .register_agent(
            AgentDefinition::new(
                "combo",
                "1",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::tool_call(
                            "script",
                            "execute_js",
                            json!({
                                "code": "const [a, b] = await Promise.all([tools.wasm_echo({v: 10}), tools.wasm_echo({v: 32})]); return a.v + b.v;"
                            }),
                        ),
                        ScriptedTurn::text("42"),
                    ],
                },
            )
            .with_tools(["execute_js", "wasm_echo"]),
        )
        .unwrap();
    let runtime = Runtime::open(dir.path().join("db"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "combo-req",
            thread.id,
            Target::new(TargetKind::Agent, "combo"),
            json!("combine code mode and wasm plugin"),
        ))
        .await
        .unwrap();
    let done = settle(&runtime, &run.id).await;
    assert_eq!(done.status, RunStatus::Success, "{done:?}");
    let calls = runtime.list_code_mode_calls(&run.id, None).await.unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].output, Some(json!({"v": 10})));
    assert_eq!(calls[1].output, Some(json!({"v": 32})));
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}
