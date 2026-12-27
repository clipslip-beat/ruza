//! Minimal WebAssembly plugin tool using the zero-toolchain `ruza_tool_v1` Core Module ABI.
//!
//! Build with:
//! `cargo build --release --target wasm32-unknown-unknown`

use std::alloc::Layout;

#[link(wasm_import_module = "ruza_host")]
unsafe extern "C" {
    fn set_output(ptr: i32, len: i32) -> i32;
    fn set_error(ptr: i32, len: i32) -> i32;
    fn read_file(path_ptr: i32, path_len: i32, out_ptr: i32, out_cap: i32) -> i32;
    fn progress(ptr: i32, len: i32);
}

#[unsafe(no_mangle)]
pub extern "C" fn alloc(len: i32) -> i32 {
    if len <= 0 {
        return 0;
    }
    let layout = Layout::from_size_align(len as usize, 1).expect("valid layout");
    unsafe { std::alloc::alloc(layout) as i32 }
}

#[unsafe(no_mangle)]
pub extern "C" fn execute(ptr: i32, len: i32) -> i32 {
    let input = unsafe {
        let slice = std::slice::from_raw_parts(ptr as *const u8, len.max(0) as usize);
        match std::str::from_utf8(slice) {
            Ok(s) => s,
            Err(_) => {
                let msg = "input must be UTF-8 JSON";
                set_error(msg.as_ptr() as i32, msg.len() as i32);
                return 1;
            }
        }
    };
    let note = "analyzing workspace file";
    unsafe { progress(note.as_ptr() as i32, note.len() as i32) };

    // Extract `"path":"..."` from the JSON input without pulling heavy dependencies.
    let Some(path) = extract_json_string(input, "path") else {
        let msg = "missing string field `path`";
        unsafe { set_error(msg.as_ptr() as i32, msg.len() as i32) };
        return 1;
    };

    let mut buf = vec![0u8; 256 * 1024];
    let n = unsafe {
        read_file(
            path.as_ptr() as i32,
            path.len() as i32,
            buf.as_mut_ptr() as i32,
            buf.len() as i32,
        )
    };
    if n < 0 {
        let msg = "cannot read file from workspace capability";
        unsafe { set_error(msg.as_ptr() as i32, msg.len() as i32) };
        return 1;
    }
    let text = std::str::from_utf8(&buf[..n as usize]).unwrap_or("");
    let lines = text.lines().count();
    let words = text.split_whitespace().count();
    let bytes = text.len();
    let out = format!(r#"{{"lines":{lines},"words":{words},"bytes":{bytes}}}"#);
    unsafe { set_output(out.as_ptr() as i32, out.len() as i32) };
    0
}

fn extract_json_string<'a>(json: &'a str, key: &str) -> Option<&'a str> {
    let needle = format!("\"{key}\"");
    let pos = json.find(&needle)?;
    let rest = &json[pos + needle.len()..];
    let colon = rest.find(':')?;
    let after_colon = rest[colon + 1..].trim_start();
    let after_quote = after_colon.strip_prefix('"')?;
    let end = after_quote.find('"')?;
    Some(&after_quote[..end])
}
