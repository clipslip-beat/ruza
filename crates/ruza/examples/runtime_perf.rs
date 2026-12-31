//! Reproducible SDK overhead measurement: cargo run -p ruza --release --no-default-features --example runtime_perf
//! Fixed sleeps only simulate async I/O; no real model is called or measured. The JSON output includes samples, machine info and verification results.

use futures::{FutureExt, StreamExt, TryStreamExt, stream};
use ruza::{
    Error, Registry, Run, RunStatus, Runtime, StartRun, Target, TargetKind, Workflow, WorkflowNode,
};
use serde_json::{Value, json};
use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

#[derive(Default)]
struct Counts {
    active: AtomicUsize,
    peak: AtomicUsize,
    calls: AtomicUsize,
    io_us: AtomicU64,
}

impl Counts {
    fn reset(&self) {
        assert_eq!(self.active.load(Ordering::SeqCst), 0);
        self.peak.store(0, Ordering::SeqCst);
        self.calls.store(0, Ordering::SeqCst);
        self.io_us.store(0, Ordering::SeqCst);
    }
}

fn registry(io_ms: u64, counts: Arc<Counts>) -> ruza::Result<Registry> {
    let mut registry = Registry::new();
    registry.register_async_tool::<u64, u64, _, _>("fixed-io", "1", false, move |_, value| {
        let counts = counts.clone();
        async move {
            let active = counts.active.fetch_add(1, Ordering::SeqCst) + 1;
            counts.peak.fetch_max(active, Ordering::SeqCst);
            let began = Instant::now();
            tokio::time::sleep(Duration::from_millis(io_ms)).await;
            counts
                .io_us
                .fetch_add(began.elapsed().as_micros() as u64, Ordering::SeqCst);
            counts.active.fetch_sub(1, Ordering::SeqCst);
            counts.calls.fetch_add(1, Ordering::SeqCst);
            Ok(value)
        }
    })?;
    registry.register_workflow(Workflow::new(
        "io",
        "1",
        WorkflowNode::tool("io", "fixed-io"),
    ))?;
    registry.register_workflow(Workflow::new(
        "idle",
        "1",
        WorkflowNode::wait_input::<String>("input", "Perf acceptance wait ticket"),
    ))?;
    Ok(registry)
}

fn request(thread: &str, id: &str, target: &str, value: u64) -> StartRun {
    StartRun::new(
        id,
        thread,
        Target::new(TargetKind::Workflow, target),
        json!(value),
    )
}

async fn wait_for(
    runtime: &Runtime,
    run_id: &ruza::RunId,
    status: RunStatus,
) -> ruza::Result<(Run, usize)> {
    let mut watch = runtime.watch_run(run_id);
    tokio::time::timeout(Duration::from_secs(60), async {
        let mut updates = 0;
        loop {
            let run = runtime.get_run(run_id).await?;
            if run.status == status {
                while watch.last_seq() < run.last_seq {
                    assert!(
                        watch.changed().await,
                        "run notification closed unexpectedly"
                    );
                    updates += 1;
                }
                return Ok((run, updates));
            }
            assert!(
                !matches!(
                    run.status,
                    RunStatus::Failed
                        | RunStatus::Canceled
                        | RunStatus::Tripwire
                        | RunStatus::OutcomeUnknown
                ),
                "run error: {run:?}"
            );
            assert!(
                watch.changed().await,
                "run notification closed unexpectedly"
            );
            updates += 1;
        }
    })
    .await
    .map_err(|_| Error::Internal("perf sample execution timed out".into()))?
}

fn distribution(values: &[f64]) -> Value {
    assert!(!values.is_empty());
    let mut sorted = values.to_vec();
    sorted.sort_by(f64::total_cmp);
    let percentile = |p: usize| sorted[(sorted.len() * p).div_ceil(100).saturating_sub(1)];
    json!({"min":sorted[0],"mean":values.iter().sum::<f64>() / values.len() as f64,"p50":percentile(50),"p95":percentile(95),"max":sorted[sorted.len()-1]})
}

async fn verify_events(runtime: &Runtime, run: &Run) -> ruza::Result<u64> {
    let page = runtime.events(&run.id, 0, 1000).await?;
    assert!(!page.has_more);
    assert_eq!(page.events.len() as u64, run.last_seq);
    for (index, event) in page.events.iter().enumerate() {
        assert_eq!(event.seq, index as u64 + 1);
        assert_eq!(event.run_id, run.id);
    }
    for kind in ["tool-call", "tool-result"] {
        assert_eq!(
            page.events
                .iter()
                .filter(|event| event.event_type == kind)
                .count(),
            1,
            "tool event missing or duplicated: {kind}"
        );
    }
    assert_eq!(page.next_seq, run.last_seq);
    assert!(
        runtime
            .events(&run.id, run.last_seq, 1000)
            .await?
            .events
            .is_empty()
    );
    Ok(run.last_seq)
}

async fn batch(
    runtime: &Runtime,
    counts: &Counts,
    label: &str,
    concurrency: usize,
    samples: usize,
    io_ms: u64,
) -> ruza::Result<(Value, String)> {
    // Creating the thread and reading back all events after completion are excluded from this throughput timing.
    let mut threads = Vec::with_capacity(samples);
    for _ in 0..samples {
        threads.push(runtime.create_thread(None, None).await?.id);
    }
    counts.reset();
    let began = Instant::now();
    let completed: Vec<(Run, f64, usize)> = stream::iter(threads.into_iter().enumerate())
        .map(|(index, thread)| async move {
            let began = Instant::now();
            let run = runtime
                .start(request(
                    &thread,
                    &format!("{label}-{index}"),
                    "io",
                    index as u64,
                ))
                .await?;
            let (run, updates) = wait_for(runtime, &run.id, RunStatus::Success).await?;
            assert_eq!(run.output, Some(json!(index)));
            Ok::<_, Error>((run, began.elapsed().as_secs_f64() * 1000.0, updates))
        })
        .buffer_unordered(concurrency)
        .try_collect()
        .await?;
    let elapsed = began.elapsed();
    let peak = counts.peak.load(Ordering::SeqCst);
    assert!(peak > 0 && peak <= concurrency);
    assert_eq!(counts.calls.load(Ordering::SeqCst), samples);
    assert_eq!(counts.active.load(Ordering::SeqCst), 0);
    let mut events = 0;
    for (run, _, _) in &completed {
        events += verify_events(runtime, run).await?;
    }
    let latency = completed
        .iter()
        .map(|(_, latency, _)| *latency)
        .collect::<Vec<_>>();
    let mean_latency = latency.iter().sum::<f64>() / samples as f64;
    let mean_io = counts.io_us.load(Ordering::SeqCst) as f64 / samples as f64 / 1000.0;
    Ok((
        json!({
            "concurrency":concurrency,"samples":samples,"requested_io_ms":io_ms,
            "wall_ms":elapsed.as_secs_f64()*1000.0,"runs_per_second":samples as f64/elapsed.as_secs_f64(),
            "latency_ms":distribution(&latency),"mean_observed_io_ms":mean_io,
            "mean_latency_minus_observed_io_ms":mean_latency-mean_io,"peak_inflight_tools":peak,
            "completed_tool_calls":samples,"contiguous_events_verified":events,
            "own_run_watch_updates":completed.iter().map(|(_,_,updates)| updates).sum::<usize>()
        }),
        completed.last().unwrap().0.id.to_string(),
    ))
}

async fn serial_admission(runtime: &Runtime, counts: &Counts) -> ruza::Result<Value> {
    let thread = runtime.create_thread(None, None).await?;
    let held = runtime
        .start(request(&thread.id, "serial-held", "idle", 0))
        .await?;
    wait_for(runtime, &held.id, RunStatus::Suspended).await?;
    counts.reset();
    let rejected: Vec<f64> = stream::iter(0..32)
        .map(|index| {
            let thread_id = &thread.id;
            async move {
                let began = Instant::now();
                assert!(matches!(
                    runtime
                        .start(request(
                            thread_id,
                            &format!("serial-conflict-{index}"),
                            "io",
                            index
                        ))
                        .await,
                    Err(Error::Conflict(_))
                ));
                began.elapsed().as_secs_f64() * 1000.0
            }
        })
        .buffer_unordered(32)
        .collect()
        .await;
    assert_eq!(counts.calls.load(Ordering::SeqCst), 0);
    assert_eq!(counts.peak.load(Ordering::SeqCst), 0);
    runtime.cancel(&held.id).await?;
    for index in 0..2 {
        let run = runtime
            .start(request(
                &thread.id,
                &format!("serial-after-{index}"),
                "io",
                index,
            ))
            .await?;
        let (run, _) = wait_for(runtime, &run.id, RunStatus::Success).await?;
        verify_events(runtime, &run).await?;
    }
    assert_eq!(counts.calls.load(Ordering::SeqCst), 2);
    assert_eq!(counts.peak.load(Ordering::SeqCst), 1);
    Ok(
        json!({"contending_requests":32,"conflicts":32,"rejected_requests_tool_calls":0,"conflict_latency_ms":distribution(&rejected),"subsequent_serial_successes":2,"serial_peak_tools":1}),
    )
}

async fn cold_child(db: &Path, probe: &ruza::RunId, io_ms: u64) -> ruza::Result<()> {
    let counts = Arc::new(Counts::default());
    let registry = registry(io_ms, counts.clone())?;
    let began = Instant::now();
    let runtime = Runtime::open(db, registry).await?;
    let open_ms = began.elapsed().as_secs_f64() * 1000.0;
    let read = Instant::now();
    let run = runtime.get_run(probe).await?;
    assert_eq!(run.status, RunStatus::Success);
    let events = verify_events(&runtime, &run).await?;
    let verification_ms = read.elapsed().as_secs_f64() * 1000.0;
    runtime.shutdown(Duration::from_secs(5)).await?;
    assert_eq!(counts.calls.load(Ordering::SeqCst), 0);
    println!(
        "{}",
        json!({"runtime_open_ms":open_ms,"verification_ms":verification_ms,"probe_events":events,"reexecuted_tools":0})
    );
    Ok(())
}

fn command_output(command: &str, args: &[&str]) -> Option<String> {
    std::process::Command::new(command)
        .args(args)
        .output()
        .ok()
        .filter(|output| output.status.success())
        .map(|output| String::from_utf8_lossy(&output.stdout).trim().to_owned())
        .filter(|value| !value.is_empty())
}

fn machine_value(command: &str, args: &[&str]) -> String {
    command_output(command, args).unwrap_or_else(|| "unavailable".into())
}

fn cpu_model() -> String {
    if let Some(cpu) = command_output("sysctl", &["-n", "machdep.cpu.brand_string"]) {
        return cpu;
    }
    #[cfg(target_os = "linux")]
    if let Ok(cpuinfo) = std::fs::read_to_string("/proc/cpuinfo") {
        for key in ["model name", "Hardware", "Processor", "cpu model"] {
            if let Some(value) = cpuinfo
                .lines()
                .find_map(|line| {
                    let (k, v) = line.split_once(':')?;
                    (k.trim() == key).then(|| v.trim())
                })
                .filter(|v| !v.is_empty())
            {
                return value.to_owned();
            }
        }
    }
    "unavailable".into()
}

fn os_version() -> String {
    if let Some(version) = command_output("sw_vers", &["-productVersion"]) {
        return version;
    }
    #[cfg(target_os = "linux")]
    if let Ok(release) = std::fs::read_to_string("/etc/os-release") {
        for key in ["PRETTY_NAME", "VERSION_ID", "NAME"] {
            if let Some(value) = release
                .lines()
                .find_map(|line| {
                    let (k, v) = line.split_once('=')?;
                    (k.trim() == key).then(|| v.trim().trim_matches('"'))
                })
                .filter(|v| !v.is_empty())
            {
                return value.to_owned();
            }
        }
    }
    "unavailable".into()
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> ruza::Result<()> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    if args.first().map(String::as_str) == Some("--cold-child") && args.len() == 4 {
        return cold_child(
            Path::new(&args[1]),
            &args[2].as_str().into(),
            args[3]
                .parse()
                .map_err(|_| Error::Invalid("invalid io-ms".into()))?,
        )
        .await;
    }
    let (mut samples, mut io_ms, mut cold_samples) = (64usize, 50u64, 5usize);
    if !args.len().is_multiple_of(2) {
        return Err(Error::Invalid(
            "arguments are --samples N --io-ms N --cold-samples N".into(),
        ));
    }
    for pair in args.chunks_exact(2) {
        match pair[0].as_str() {
            "--samples" => {
                samples = pair[1]
                    .parse()
                    .map_err(|_| Error::Invalid("invalid samples".into()))?
            }
            "--io-ms" => {
                io_ms = pair[1]
                    .parse()
                    .map_err(|_| Error::Invalid("invalid io-ms".into()))?
            }
            "--cold-samples" => {
                cold_samples = pair[1]
                    .parse()
                    .map_err(|_| Error::Invalid("invalid cold-samples".into()))?
            }
            _ => return Err(Error::Invalid("unknown perf argument".into())),
        }
    }
    if !(32..=1024).contains(&samples)
        || !(1..=1000).contains(&io_ms)
        || !(1..=20).contains(&cold_samples)
    {
        return Err(Error::Invalid(
            "samples must be 32..1024, io-ms must be 1..1000, cold-samples must be 1..20".into(),
        ));
    }
    let counts = Arc::new(Counts::default());
    let dir = tempfile::tempdir()?;
    let db = dir.path().join("perf.sqlite");
    let runtime = Runtime::open(&db, registry(io_ms, counts.clone())?).await?;
    let mut idle_watches = Vec::new();
    for index in 0..32 {
        let thread = runtime.create_thread(None, None).await?;
        let idle = runtime
            .start(request(&thread.id, &format!("idle-{index}"), "idle", 0))
            .await?;
        let (idle, _) = wait_for(&runtime, &idle.id, RunStatus::Suspended).await?;
        let mut watch = runtime.watch_run(&idle.id);
        while watch.last_seq() < idle.last_seq {
            assert!(watch.changed().await);
        }
        while let Some(changed) = watch.changed().now_or_never() {
            assert!(changed);
        }
        idle_watches.push(watch);
    }
    batch(&runtime, &counts, "warmup", 4, 8, io_ms).await?;
    let mut global = runtime.subscribe();
    let mut measured = Vec::new();
    let mut probe = String::new();
    for concurrency in [1, 8, 32] {
        eprintln!(
            "measuring Run concurrency={concurrency}, samples={samples}, fixed I/O={io_ms}ms"
        );
        let (result, last_run) = batch(
            &runtime,
            &counts,
            &format!("concurrency-{concurrency}"),
            concurrency,
            samples,
            io_ms,
        )
        .await?;
        measured.push(result);
        probe = last_run;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut unrelated_updates = 0;
    for watch in &mut idle_watches {
        while let Some(changed) = watch.changed().now_or_never() {
            assert!(changed);
            unrelated_updates += 1;
        }
    }
    assert_eq!(
        unrelated_updates, 0,
        "unrelated EventHub subscription was woken"
    );
    let mut global_notifications = 0u64;
    loop {
        match global.try_recv() {
            Ok(()) => global_notifications += 1,
            Err(tokio::sync::broadcast::error::TryRecvError::Lagged(n)) => {
                global_notifications += n
            }
            Err(_) => break,
        }
    }
    let admission = serial_admission(&runtime, &counts).await?;
    runtime.shutdown(Duration::from_secs(5)).await?;
    drop(idle_watches);
    drop(runtime);
    let mut cold = Vec::new();
    for _ in 0..cold_samples {
        let began = Instant::now();
        let output = tokio::process::Command::new(std::env::current_exe()?)
            .arg("--cold-child")
            .arg(&db)
            .arg(&probe)
            .arg(io_ms.to_string())
            .output()
            .await?;
        assert!(
            output.status.success(),
            "cold reopen failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let mut item: Value = serde_json::from_slice(&output.stdout)?;
        item["spawn_to_exit_ms"] = json!(began.elapsed().as_secs_f64() * 1000.0);
        cold.push(item);
    }
    let cold_open = cold
        .iter()
        .map(|item| item["runtime_open_ms"].as_f64().unwrap())
        .collect::<Vec<_>>();
    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "scope":"local SQLite runtime + scheduler + post-commit EventHub; fixed async I/O, does not measure real model or network",
            "machine":{"cpu":cpu_model(),"architecture":std::env::consts::ARCH,"os":std::env::consts::OS,"os_version":os_version(),"logical_cpus":std::thread::available_parallelism()?.get(),"rustc":machine_value("rustc", &["--version"]),"tokio_workers":4},
            "build":{"debug_assertions":cfg!(debug_assertions),"profile":if cfg!(debug_assertions){"debug"}else{"release"},"features":{"mcp":cfg!(feature="mcp"),"otel":cfg!(feature="otel"),"test_hooks":cfg!(feature="test-hooks")}},
            "method":{"warmup_runs":8,"samples_per_concurrency":samples,"latency":"admission request start -> persisted success and RunWatch watermark caught up; excludes Thread creation / acceptance readback / queuing into concurrency window","percentiles":"nearest-rank; single measurement, no statistical significance guarantee","cold_cache":"fresh OS process; OS file page cache not cleared, not a power-off cold disk cache","cold_database_completed_runs":8+samples*3+2,"cold_database_pending_waits":32},
            "runs":measured,"same_thread":admission,
            "eventhub":{"unrelated_run_subscriptions":32,"unrelated_watch_updates":unrelated_updates,"global_commit_notifications":global_notifications,"observation_grace_ms":100,"note":"watch coalesced watermark; global count is delivered notifications including Lagged counts, not CPU wakeups or SQL query counts"},
            "cold_reopen":{"samples":cold_samples,"runtime_open_ms":distribution(&cold_open),"runs":cold}
        }))?
    );
    Ok(())
}
