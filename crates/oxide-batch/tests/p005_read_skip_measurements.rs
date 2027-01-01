//! Reproducible `P-005` consecutive read-skip scaling measurement (#757).
//!
//! Measures wall-clock latency distribution, variance, cumulative allocator
//! activity, and peak live heap retention across fixed-`ChunkSize` consecutive
//! forward-progress read-skip runs (`S` vs `2S` and up to `16x` scale) under
//! both `RollbackDisposition::CommitSafeSkip` and `RollbackDisposition::Rollback`,
//! isolating framework chunk/fault overhead from external databases, brokers,
//! and storage per `docs/engineering/performance-plan.md`.
//!
//! Allocator totals are process-global (mirroring `chunk_allocation.rs` and
//! `gate_h_allocation.rs`), so this file carries exactly one `#[test]`.
//!
//! When `OXIDEBATCH_P005_MEASUREMENT_OUT` is set, the raw JSON report is
//! written to that path (resolved relative to the workspace root when
//! relative). Otherwise it writes to
//! `target/p005-measurements/p-005-read-skip.json` so ordinary `cargo test`
//! runs never mutate tracked files.

#![allow(clippy::cast_precision_loss)]

#[path = "support/chunk_fixture.rs"]
mod chunk_fixture;

use std::alloc::System;
use std::env;
use std::error::Error;
use std::fs;
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use chunk_fixture::{NoopCompletion, correlation, receipt};
use oxide_batch::{
    BackoffOutcome, BackoffPolicy, BackoffSleeper, BoxFuture, BusinessStatement,
    BusinessTransaction, BusinessTransactionError, BusinessWriteResult, ChunkCommitReceipt,
    ChunkCounts, ChunkDeliveryMode, ChunkExecutionOutcome, ChunkFaultProgress, ChunkSize,
    ChunkStep, ChunkTransaction, ChunkTransactionError, ChunkTransactionManager,
    ClassifierRevision, FailureCategory, FaultAction, FaultClassifier, FaultPhase, FaultPolicy,
    FaultRule, FaultRuntime, InMemoryFaultState, ItemProcessor, ItemReader, ItemWriter,
    ProcessContext, ProcessOutcome, ProcessorError, ReadContext, ReadOutcome, ReaderError,
    RetryLimit, RetryStateLimit, RollbackDisposition, SkipCounts, SkipLimit, StepName, StopSource,
    StopToken, WriteContext, WriteOutcome, WriterError,
};
use serde_json::{Map, Value, json};
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, Stats, StatsAlloc};

#[global_allocator]
static ALLOCATOR: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

const DEFAULT_OUTPUT: &str = "target/p005-measurements/p-005-read-skip.json";
const OUTPUT_ENV_VAR: &str = "OXIDEBATCH_P005_MEASUREMENT_OUT";
const CHUNK_SIZE_U32: u32 = 4;
const TRAILING_ITEM: i64 = 42;
const PEAK_LIVE_HEAP_TOLERANCE_BYTES: i64 = 4096;

struct NoopBusiness;

impl BusinessTransaction for NoopBusiness {
    fn execute<'a>(
        &'a mut self,
        _statement: BusinessStatement<'a>,
    ) -> BoxFuture<'a, Result<BusinessWriteResult, BusinessTransactionError>> {
        Box::pin(async { Ok(BusinessWriteResult::new(1)) })
    }
}

struct MeasuringTransaction {
    business: Option<NoopBusiness>,
    commit_receipt: ChunkCommitReceipt,
}

impl ChunkTransaction for MeasuringTransaction {
    fn business_transaction(&mut self) -> Option<&mut dyn BusinessTransaction> {
        self.business
            .as_mut()
            .map(|biz| biz as &mut dyn BusinessTransaction)
    }

    fn commit(
        &mut self,
        _counts: ChunkCounts,
        _fault: ChunkFaultProgress,
    ) -> BoxFuture<'_, Result<ChunkCommitReceipt, ChunkTransactionError>> {
        let receipt = self.commit_receipt.clone();
        Box::pin(async move { Ok(receipt) })
    }

    fn rollback(&mut self) -> BoxFuture<'_, Result<(), ChunkTransactionError>> {
        Box::pin(async { Ok(()) })
    }
}

struct MeasuringTransactions {
    enlisted: bool,
    commit_receipt: ChunkCommitReceipt,
}

impl ChunkTransactionManager for MeasuringTransactions {
    fn begin(
        &self,
    ) -> BoxFuture<'_, Result<Box<dyn ChunkTransaction + '_>, ChunkTransactionError>> {
        let tx = MeasuringTransaction {
            business: self.enlisted.then_some(NoopBusiness),
            commit_receipt: self.commit_receipt.clone(),
        };
        Box::pin(async move { Ok(Box::new(tx) as Box<dyn ChunkTransaction>) })
    }
}

struct InstantSleeper;

impl BackoffSleeper for InstantSleeper {
    fn sleep<'a>(
        &'a self,
        _delay: Duration,
        _stop: &'a StopToken,
    ) -> BoxFuture<'a, BackoffOutcome> {
        Box::pin(async { BackoffOutcome::Elapsed })
    }
}

struct PassThroughProcessor;

impl ItemProcessor<i64, i64> for PassThroughProcessor {
    async fn process(
        &self,
        item: &i64,
        _context: ProcessContext<'_>,
    ) -> Result<ProcessOutcome<i64>, ProcessorError> {
        std::future::ready(()).await;
        Ok(ProcessOutcome::Item(*item))
    }
}

struct CountingWriter {
    written_items: Arc<AtomicU64>,
    last_item: Arc<AtomicI64>,
}

impl ItemWriter<i64> for CountingWriter {
    async fn write(
        &self,
        items: &[i64],
        _context: WriteContext<'_>,
    ) -> Result<WriteOutcome, WriterError> {
        std::future::ready(()).await;
        let count = u64::try_from(items.len()).unwrap_or(u64::MAX);
        self.written_items.fetch_add(count, Ordering::Relaxed);
        if let Some(&last) = items.last() {
            self.last_item.store(last, Ordering::Relaxed);
        }
        Ok(WriteOutcome::Written)
    }
}

struct ConsecutiveReadSkipReader<'a> {
    skips_remaining: u64,
    trailing_emitted: bool,
    region: Option<&'a Region<'a, System>>,
    peak_live_bytes: &'a AtomicI64,
}

impl ConsecutiveReadSkipReader<'_> {
    fn sample_live_heap(&self) {
        if let Some(region) = self.region {
            let live = net_retained_bytes(region);
            self.peak_live_bytes.fetch_max(live, Ordering::Relaxed);
        }
    }
}

impl ItemReader<i64> for ConsecutiveReadSkipReader<'_> {
    async fn read(&mut self, _context: ReadContext<'_>) -> Result<ReadOutcome<i64>, ReaderError> {
        std::future::ready(()).await;
        self.sample_live_heap();
        if self.skips_remaining > 0 {
            self.skips_remaining -= 1;
            return Err(ReaderError::with_category(FailureCategory::UserComponent)
                .with_checkpoint_advanced(true));
        }
        if !self.trailing_emitted {
            self.trailing_emitted = true;
            return Ok(ReadOutcome::Item(TRAILING_ITEM));
        }
        Ok(ReadOutcome::EndOfInput)
    }
}

/// `bytes_allocated`/`bytes_deallocated` already incorporate every `realloc`
/// growth/shrink delta in `stats_alloc`, so net live heap bytes since region
/// start is their signed difference.
fn net_retained_bytes(region: &Region<'_, System>) -> i64 {
    let change = region.change();
    let allocated = i128::try_from(change.bytes_allocated).unwrap_or(i128::MAX);
    let deallocated = i128::try_from(change.bytes_deallocated).unwrap_or(i128::MAX);
    i64::try_from(allocated - deallocated).unwrap_or(i64::MAX)
}

#[derive(Clone, Copy)]
struct ScalePointSpec {
    skips: u64,
    chunk_size: u32,
    disposition: RollbackDisposition,
    warmup: usize,
    repetitions: usize,
}

struct SingleRunObservation {
    elapsed: Duration,
    committed_chunks: u64,
    committed_read_items: u64,
    committed_written_items: u64,
    skip_counts: SkipCounts,
    written_items_observed: u64,
    last_written_item: i64,
    outcome: ChunkExecutionOutcome,
}

fn disposition_label(disposition: RollbackDisposition) -> &'static str {
    match disposition {
        RollbackDisposition::CommitSafeSkip => "CommitSafeSkip",
        RollbackDisposition::Rollback => "Rollback",
        _ => "Other",
    }
}

fn execute_once(
    spec: ScalePointSpec,
    region: Option<&Region<'_, System>>,
    peak_live_bytes: &AtomicI64,
    commit_receipt: &ChunkCommitReceipt,
) -> Result<SingleRunObservation, Box<dyn Error>> {
    let delivery = match spec.disposition {
        RollbackDisposition::CommitSafeSkip => ChunkDeliveryMode::AtomicSameResource,
        RollbackDisposition::Rollback => ChunkDeliveryMode::AtLeastOnce,
        _ => return Err("unsupported rollback disposition".into()),
    };
    let classifier = FaultClassifier::new(
        ClassifierRevision::new("p005-read-skip-v1")?,
        [FaultRule::new(
            FaultPhase::Read,
            FailureCategory::UserComponent,
            FaultAction::skip(spec.disposition),
        )?],
    )?;
    let policy = FaultPolicy::new(
        classifier,
        RetryLimit::NONE,
        RetryStateLimit::new(16)?,
        SkipLimit::new(spec.skips),
        BackoffPolicy::none(),
    )?;
    let fault_runtime = FaultRuntime::new(
        policy,
        Arc::new(InstantSleeper),
        Arc::new(InMemoryFaultState::new(RetryStateLimit::new(16)?)),
        delivery,
    )?;

    let written_items = Arc::new(AtomicU64::new(0));
    let last_item = Arc::new(AtomicI64::new(0));
    let mut step = ChunkStep::new(
        StepName::new("p005_read_skip")?,
        ChunkSize::new(spec.chunk_size)?,
        ConsecutiveReadSkipReader {
            skips_remaining: spec.skips,
            trailing_emitted: false,
            region,
            peak_live_bytes,
        },
        PassThroughProcessor,
        CountingWriter {
            written_items: Arc::clone(&written_items),
            last_item: Arc::clone(&last_item),
        },
        Arc::new(MeasuringTransactions {
            enlisted: spec.disposition == RollbackDisposition::CommitSafeSkip,
            commit_receipt: commit_receipt.clone(),
        }),
        Arc::new(NoopCompletion),
    )
    .with_fault_runtime(fault_runtime);

    let corr = correlation();
    let (_stop_source, stop_token) = StopSource::new();
    let started = Instant::now();
    let report = futures_executor::block_on(step.execute(&corr, &stop_token));
    let elapsed = started.elapsed();

    Ok(SingleRunObservation {
        elapsed,
        committed_chunks: report.committed_chunks().get(),
        committed_read_items: report.committed_counts().read().get(),
        committed_written_items: report.committed_counts().written().get(),
        skip_counts: report.skip_counts(),
        written_items_observed: written_items.load(Ordering::Relaxed),
        last_written_item: last_item.load(Ordering::Relaxed),
        outcome: report.outcome(),
    })
}

struct ScalePointResult {
    spec: ScalePointSpec,
    committed_chunks: u64,
    peak_live_heap_bytes: i64,
    median_micros: u128,
    point_json: Value,
    exact_counts_ok: bool,
    bounded_chunks_ok: bool,
}

fn measure_scale_point(
    spec: ScalePointSpec,
    commit_receipt: &ChunkCommitReceipt,
) -> Result<ScalePointResult, Box<dyn Error>> {
    let dummy_peak = AtomicI64::new(0);
    for _ in 0..spec.warmup {
        let obs = execute_once(spec, None, &dummy_peak, commit_receipt)?;
        if obs.outcome != ChunkExecutionOutcome::Completed {
            return Err(format!("warmup failed with outcome {:?}", obs.outcome).into());
        }
    }

    let mut durations = Vec::with_capacity(spec.repetitions);
    let mut exact_counts_ok = true;
    let mut bounded_chunks_ok = true;
    let expected_chunks = spec.skips.div_ceil(u64::from(spec.chunk_size)) + 1;
    let mut observed_chunks = 0_u64;

    for _ in 0..spec.repetitions {
        let obs = execute_once(spec, None, &dummy_peak, commit_receipt)?;
        durations.push(obs.elapsed);
        observed_chunks = obs.committed_chunks;
        let run_exact = obs.outcome == ChunkExecutionOutcome::Completed
            && obs.skip_counts == SkipCounts::new(spec.skips, 0, 0)
            && obs.committed_read_items == 1
            && obs.committed_written_items == 1
            && obs.written_items_observed == 1
            && obs.last_written_item == TRAILING_ITEM;
        exact_counts_ok &= run_exact;
        bounded_chunks_ok &= obs.committed_chunks == expected_chunks;
    }

    // Dedicated allocation & peak-live-heap pass, separate from timing samples.
    let peak_live = AtomicI64::new(0);
    let region = Region::new(ALLOCATOR);
    let alloc_obs = execute_once(spec, Some(&region), &peak_live, commit_receipt)?;
    let alloc_stats = region.change();
    let peak_live_bytes = peak_live.load(Ordering::Relaxed);
    exact_counts_ok &= alloc_obs.outcome == ChunkExecutionOutcome::Completed
        && alloc_obs.skip_counts == SkipCounts::new(spec.skips, 0, 0)
        && alloc_obs.committed_read_items == 1
        && alloc_obs.committed_written_items == 1
        && alloc_obs.written_items_observed == 1
        && alloc_obs.last_written_item == TRAILING_ITEM;
    bounded_chunks_ok &= alloc_obs.committed_chunks == expected_chunks;

    let (latency_json, median_micros) = summarize_latencies(&durations, spec.skips);
    let point_json = json!({
        "disposition": disposition_label(spec.disposition),
        "chunk_size": spec.chunk_size,
        "skips": spec.skips,
        "trailing_items": 1,
        "warmup": spec.warmup,
        "repetitions": spec.repetitions,
        "committed_chunks": observed_chunks,
        "expected_bounded_chunks": expected_chunks,
        "committed_read_skips": alloc_obs.skip_counts.read(),
        "committed_items_read": alloc_obs.committed_read_items,
        "committed_items_written": alloc_obs.committed_written_items,
        "peak_live_heap_bytes": peak_live_bytes,
        "allocator": stats_json(alloc_stats),
        "latency": latency_json,
    });

    Ok(ScalePointResult {
        spec,
        committed_chunks: observed_chunks,
        peak_live_heap_bytes: peak_live_bytes,
        median_micros,
        point_json,
        exact_counts_ok,
        bounded_chunks_ok,
    })
}

fn summarize_latencies(samples: &[Duration], skips: u64) -> (Value, u128) {
    let mut micros: Vec<u128> = samples.iter().map(Duration::as_micros).collect();
    micros.sort_unstable();
    let n = micros.len();
    let min_micros = micros.first().copied().unwrap_or(0);
    let median_micros = micros.get(n / 2).copied().unwrap_or(0);
    let p95_index = if n == 0 { 0 } else { ((n - 1) * 95) / 100 };
    let p95_micros = micros.get(p95_index).copied().unwrap_or(0);
    let max_micros = micros.last().copied().unwrap_or(0);
    let total_micros: u128 = micros.iter().copied().sum();
    let mean_micros = if n == 0 {
        0.0
    } else {
        (total_micros as f64) / (n as f64)
    };
    let variance = if n == 0 {
        0.0
    } else {
        micros
            .iter()
            .map(|&v| {
                let delta = (v as f64) - mean_micros;
                delta * delta
            })
            .sum::<f64>()
            / (n as f64)
    };
    let stddev_micros = variance.sqrt();
    let skips_per_sec_median = if median_micros == 0 {
        None
    } else {
        Some(((skips as f64) * 1_000_000.0) / (median_micros as f64))
    };

    (
        json!({
            "samples": n,
            "min_micros": min_micros,
            "median_micros": median_micros,
            "p95_micros": p95_micros,
            "max_micros": max_micros,
            "mean_micros": round2(mean_micros),
            "stddev_micros": round2(stddev_micros),
            "total_micros": total_micros,
            "skips_per_sec_median": skips_per_sec_median.map(round2),
        }),
        median_micros,
    )
}

fn round2(value: f64) -> f64 {
    (value * 100.0).round() / 100.0
}

fn stats_json(stats: Stats) -> Value {
    let total = stats.allocations + stats.deallocations + stats.reallocations;
    json!({
        "allocations": stats.allocations,
        "deallocations": stats.deallocations,
        "reallocations": stats.reallocations,
        "allocator_calls": u64::try_from(total).unwrap_or(u64::MAX),
        "bytes_allocated": stats.bytes_allocated,
        "bytes_deallocated": stats.bytes_deallocated,
        "bytes_reallocated": stats.bytes_reallocated,
    })
}

fn ratio_json(small: &ScalePointResult, large: &ScalePointResult) -> Value {
    let latency_ratio = if small.median_micros == 0 {
        None
    } else {
        Some(round2(
            (large.median_micros as f64) / (small.median_micros as f64),
        ))
    };
    let peak_heap_ratio = if small.peak_live_heap_bytes <= 0 {
        None
    } else {
        Some(round2(
            (large.peak_live_heap_bytes as f64) / (small.peak_live_heap_bytes as f64),
        ))
    };
    json!({
        "disposition": disposition_label(small.spec.disposition),
        "chunk_size": small.spec.chunk_size,
        "from_skips": small.spec.skips,
        "to_skips": large.spec.skips,
        "skip_scale_factor": round2((large.spec.skips as f64) / (small.spec.skips as f64)),
        "median_latency_ratio": latency_ratio,
        "peak_live_heap_delta_bytes": large.peak_live_heap_bytes - small.peak_live_heap_bytes,
        "peak_live_heap_ratio": peak_heap_ratio,
    })
}

fn command(program: &str, args: &[&str]) -> Option<String> {
    let output = Command::new(program).args(args).output().ok()?;
    if !output.status.success() {
        return None;
    }
    Some(String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

fn llvm_version() -> Option<String> {
    let verbose = command("rustc", &["--version", "--verbose"])?;
    verbose
        .lines()
        .find_map(|line| line.strip_prefix("LLVM version:"))
        .map(|s| s.trim().to_owned())
}

fn resident_kib() -> Option<u64> {
    if cfg!(target_os = "linux")
        && let Ok(status) = fs::read_to_string("/proc/self/status")
        && let Some(kib) = status.lines().find_map(|line| {
            let mut fields = line.strip_prefix("VmRSS:")?.split_whitespace();
            let value: u64 = fields.next()?.parse().ok()?;
            match fields.next() {
                Some("kB") => Some(value),
                _ => None,
            }
        })
    {
        return Some(kib);
    }
    let pid = std::process::id().to_string();
    let output = command("ps", &["-o", "rss=", "-p", &pid])?;
    output.trim().parse().ok()
}

fn compiled_features() -> Vec<&'static str> {
    let mut features = Vec::new();
    if cfg!(feature = "postgres") {
        features.push("postgres");
    }
    if cfg!(feature = "sqlite") {
        features.push("sqlite");
    }
    if cfg!(feature = "mysql") {
        features.push("mysql");
    }
    if cfg!(feature = "sqlserver") {
        features.push("sqlserver");
    }
    if cfg!(feature = "mongodb") {
        features.push("mongodb");
    }
    features
}

fn environment_json() -> Value {
    let mut map = Map::new();
    map.insert(
        "source_commit".into(),
        json!(command("git", &["rev-parse", "HEAD"])),
    );
    map.insert(
        "source_tree_clean".into(),
        json!(command("git", &["status", "--porcelain"]).map(|s| s.is_empty())),
    );
    map.insert(
        "tracked_tree_clean".into(),
        json!(
            command("git", &["status", "--porcelain", "--untracked-files=no"])
                .map(|s| s.is_empty())
        ),
    );
    map.insert("rustc".into(), json!(command("rustc", &["--version"])));
    map.insert("llvm".into(), json!(llvm_version()));
    map.insert(
        "profile".into(),
        json!(if cfg!(debug_assertions) {
            "debug"
        } else {
            "release"
        }),
    );
    map.insert("os".into(), json!(env::consts::OS));
    map.insert("kernel".into(), json!(command("uname", &["-sr"])));
    map.insert("arch".into(), json!(env::consts::ARCH));
    map.insert(
        "available_parallelism".into(),
        json!(
            std::thread::available_parallelism()
                .map(std::num::NonZeroUsize::get)
                .ok()
        ),
    );
    map.insert("features".into(), json!(compiled_features()));
    map.insert(
        "durability_settings".into(),
        json!("in-memory ChunkTransactionManager and InMemoryFaultState; no external database, broker, or storage"),
    );
    map.insert("resident_kib".into(), json!(resident_kib()));
    Value::Object(map)
}

fn output_path() -> PathBuf {
    let workspace_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let configured = env::var(OUTPUT_ENV_VAR).unwrap_or_else(|_| DEFAULT_OUTPUT.to_owned());
    let path = PathBuf::from(configured);
    if path.is_absolute() {
        path
    } else {
        workspace_root.join(path)
    }
}

#[test]
fn p005_consecutive_read_skip_scaling_measurement() -> Result<(), Box<dyn Error>> {
    let commit_receipt = receipt();
    let specs = [
        ScalePointSpec {
            skips: 256,
            chunk_size: CHUNK_SIZE_U32,
            disposition: RollbackDisposition::CommitSafeSkip,
            warmup: 2,
            repetitions: 10,
        },
        ScalePointSpec {
            skips: 512,
            chunk_size: CHUNK_SIZE_U32,
            disposition: RollbackDisposition::CommitSafeSkip,
            warmup: 2,
            repetitions: 10,
        },
        ScalePointSpec {
            skips: 2048,
            chunk_size: CHUNK_SIZE_U32,
            disposition: RollbackDisposition::CommitSafeSkip,
            warmup: 2,
            repetitions: 10,
        },
        ScalePointSpec {
            skips: 4096,
            chunk_size: CHUNK_SIZE_U32,
            disposition: RollbackDisposition::CommitSafeSkip,
            warmup: 2,
            repetitions: 10,
        },
        ScalePointSpec {
            skips: 256,
            chunk_size: CHUNK_SIZE_U32,
            disposition: RollbackDisposition::Rollback,
            warmup: 1,
            repetitions: 5,
        },
        ScalePointSpec {
            skips: 512,
            chunk_size: CHUNK_SIZE_U32,
            disposition: RollbackDisposition::Rollback,
            warmup: 1,
            repetitions: 5,
        },
    ];

    let mut results = Vec::with_capacity(specs.len());
    for spec in specs {
        results.push(measure_scale_point(spec, &commit_receipt)?);
    }

    let css_256 = &results[0];
    let css_512 = &results[1];
    let css_2048 = &results[2];
    let css_4096 = &results[3];
    let rb_256 = &results[4];
    let rb_512 = &results[5];

    let all_exact_counts = results.iter().all(|r| r.exact_counts_ok);
    let all_bounded_chunks = results.iter().all(|r| r.bounded_chunks_ok);
    let css_peak_bounded = css_4096.peak_live_heap_bytes
        <= css_256.peak_live_heap_bytes + PEAK_LIVE_HEAP_TOLERANCE_BYTES;
    let rb_peak_bounded =
        rb_512.peak_live_heap_bytes <= rb_256.peak_live_heap_bytes + PEAK_LIVE_HEAP_TOLERANCE_BYTES;

    let report = json!({
        "report": "P-005-read-skip",
        "workload": "retry/skip-heavy processing (consecutive forward-progress read skips)",
        "issue": "#757",
        "summary": "Like-for-like framework overhead and live heap retention across S and 2S consecutive forward-progress read skips at fixed ChunkSize(4)",
        "environment": environment_json(),
        "dataset": {
            "description": "Synthetic consecutive forward-progress ReaderError(UserComponent, checkpoint_advanced=true) stream followed by one valid trailing i64 item",
            "chunk_size": CHUNK_SIZE_U32,
            "commit_safe_skip_scales": [256, 512, 2048, 4096],
            "rollback_scales": [256, 512],
        },
        "points": results.iter().map(|r| r.point_json.clone()).collect::<Vec<_>>(),
        "scaling_comparisons": [
            ratio_json(css_256, css_512),
            ratio_json(css_2048, css_4096),
            ratio_json(css_256, css_4096),
            ratio_json(rb_256, rb_512),
        ],
        "correctness": [
            {
                "assertion": "every run completed with exact read skip count S and wrote the trailing item once",
                "holds": all_exact_counts,
            },
            {
                "assertion": "every run committed bounded ChunkSize(4) skip chunks plus one trailing item chunk",
                "holds": all_bounded_chunks,
            },
            {
                "assertion": "CommitSafeSkip peak live heap bytes stays bounded from S=256 to S=4096 (16x skip growth)",
                "holds": css_peak_bounded,
            },
            {
                "assertion": "Rollback peak live heap bytes stays bounded from S=256 to S=512 (2x skip growth)",
                "holds": rb_peak_bounded,
            },
        ],
        "notes": [
            "Peak live heap bytes are sampled inside ItemReader::read via stats_alloc::Region while ChunkBuffer::skips is live on the stack/heap.",
            "Timing samples use an in-memory no-op ChunkTransactionManager and InMemoryFaultState to separate framework chunk/fault overhead from external database I/O.",
            "The test asserts structural counts and bounded live heap growth rather than wall-clock duration thresholds so CI stays deterministic on loaded hosts.",
        ],
    });

    let path = output_path();
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(
        &path,
        format!("{}\n", serde_json::to_string_pretty(&report)?),
    )?;

    assert!(
        all_exact_counts,
        "every run must complete with exact read skip count S and write the trailing item once"
    );
    assert!(
        all_bounded_chunks,
        "every run must commit bounded ChunkSize(4) skip chunks (observed CommitSafeSkip(256)={} chunks, Rollback(256)={} chunks)",
        css_256.committed_chunks, rb_256.committed_chunks,
    );
    assert!(
        css_peak_bounded,
        "CommitSafeSkip peak live heap bytes must stay bounded across 16x skip growth: S=256 peak={}B, S=4096 peak={}B",
        css_256.peak_live_heap_bytes, css_4096.peak_live_heap_bytes,
    );
    assert!(
        rb_peak_bounded,
        "Rollback peak live heap bytes must stay bounded across 2x skip growth: S=256 peak={}B, S=512 peak={}B",
        rb_256.peak_live_heap_bytes, rb_512.peak_live_heap_bytes,
    );

    Ok(())
}
