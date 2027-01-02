//! Reproducible `P-005` consecutive read-skip scaling measurement (#757).
//!
//! Measures wall-clock latency distribution, variance, cumulative allocator
//! activity, and peak live heap retention across fixed-`ChunkSize` consecutive
//! forward-progress read-skip runs under `CommitSafeSkip` and `Rollback`,
//! isolating framework overhead from external databases and storage per
//! `docs/engineering/performance-plan.md`.
//!
//! Allocator totals are process-global, so this file carries one `#[test]`.
//! When `OXIDEBATCH_P005_MEASUREMENT_OUT` is set, raw JSON is written there;
//! otherwise it writes to `target/p005-measurements/p-005-read-skip.json`.

#![allow(clippy::cast_precision_loss)]

#[path = "support/chunk_fixture.rs"]
mod chunk_fixture;

use std::alloc::System;
use std::env;
use std::error::Error;
use std::fs;
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chunk_fixture::{NoopCompletion, Sink};
use oxide_batch::item_components::basic::IdentityProcessor;
use oxide_batch::{
    BackoffOutcome, BackoffPolicy, BackoffSleeper, BoxFuture, BusinessStatement,
    BusinessTransaction, BusinessTransactionError, BusinessWriteResult, ChunkCommitReceipt,
    ChunkCounts, ChunkDeliveryMode, ChunkExecutionOutcome, ChunkExecutionReport,
    ChunkFaultProgress, ChunkSize, ChunkStep, ChunkTransaction, ChunkTransactionError,
    ChunkTransactionManager, ClassifierRevision, FailureCategory, FaultAction, FaultClassifier,
    FaultPhase, FaultPolicy, FaultRule, FaultRuntime, InMemoryFaultState, ItemReader, ReadContext,
    ReadOutcome, ReaderError, RetryLimit, RetryStateLimit, RollbackDisposition, SkipCounts,
    SkipLimit, StepName, StopSource, StopToken,
};
use serde_json::json;
use stats_alloc::{Region, Stats, StatsAlloc};

#[global_allocator]
static ALLOCATOR: &StatsAlloc<System> = &stats_alloc::INSTRUMENTED_SYSTEM;

const OUTPUT_ENV: &str = "OXIDEBATCH_P005_MEASUREMENT_OUT";
const DEFAULT_OUTPUT: &str = "target/p005-measurements/p-005-read-skip.json";
const CHUNK_SIZE_U32: u32 = 4;
const TRAILING_ITEM: i64 = 42;
const PEAK_LIVE_HEAP_TOLERANCE_BYTES: i64 = 4096;

struct NoopBusiness;

impl BusinessTransaction for NoopBusiness {
    fn execute<'a>(
        &'a mut self,
        _: BusinessStatement<'a>,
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
            .map(|b| b as &mut dyn BusinessTransaction)
    }

    fn commit(
        &mut self,
        _: ChunkCounts,
        _: ChunkFaultProgress,
    ) -> BoxFuture<'_, Result<ChunkCommitReceipt, ChunkTransactionError>> {
        let out = self.commit_receipt.clone();
        Box::pin(async move { Ok(out) })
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
    fn sleep<'a>(&'a self, _: Duration, _: &'a StopToken) -> BoxFuture<'a, BackoffOutcome> {
        Box::pin(async { BackoffOutcome::Elapsed })
    }
}

struct ConsecutiveReadSkipReader<'a> {
    skips_remaining: u64,
    trailing_emitted: bool,
    region: Option<&'a Region<'a, System>>,
    peak_live_bytes: &'a AtomicI64,
}

impl ItemReader<i64> for ConsecutiveReadSkipReader<'_> {
    async fn read(&mut self, _: ReadContext<'_>) -> Result<ReadOutcome<i64>, ReaderError> {
        std::future::ready(()).await;
        if let Some(region) = self.region {
            let change = region.change();
            let live = i128::try_from(change.bytes_allocated).unwrap_or(i128::MAX)
                - i128::try_from(change.bytes_deallocated).unwrap_or(i128::MAX);
            self.peak_live_bytes
                .fetch_max(i64::try_from(live).unwrap_or(i64::MAX), Ordering::Relaxed);
        }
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

#[derive(Clone, Copy)]
struct ScalePointSpec {
    skips: u64,
    disposition: RollbackDisposition,
    warmup: usize,
    repetitions: usize,
}

const fn disposition_label(disposition: RollbackDisposition) -> &'static str {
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
) -> Result<(Duration, ChunkExecutionReport, bool), Box<dyn Error>> {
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

    let written = Arc::new(Mutex::new(Vec::new()));
    let mut step = ChunkStep::new(
        StepName::new("p005_read_skip")?,
        ChunkSize::new(CHUNK_SIZE_U32)?,
        ConsecutiveReadSkipReader {
            skips_remaining: spec.skips,
            trailing_emitted: false,
            region,
            peak_live_bytes,
        },
        IdentityProcessor,
        Sink(Arc::clone(&written)),
        Arc::new(MeasuringTransactions {
            enlisted: spec.disposition == RollbackDisposition::CommitSafeSkip,
            commit_receipt: commit_receipt.clone(),
        }),
        Arc::new(NoopCompletion),
    )
    .with_fault_runtime(fault_runtime);

    let corr = chunk_fixture::correlation();
    let (_stop_source, stop_token) = StopSource::new();
    let started = Instant::now();
    let report = futures_executor::block_on(step.execute(&corr, &stop_token));
    let elapsed = started.elapsed();
    let guard = written
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let exact = is_exact_run(&report, spec.skips, &guard);
    Ok((elapsed, report, exact))
}

fn is_exact_run(report: &ChunkExecutionReport, expected_skips: u64, written: &[i64]) -> bool {
    let counts = report.committed_counts();
    let expected = (
        ChunkExecutionOutcome::Completed,
        SkipCounts::new(expected_skips, 0, 0),
        1_u64,
        1_u64,
    );
    let actual = (
        report.outcome(),
        report.skip_counts(),
        counts.read().get(),
        counts.written().get(),
    );
    actual == expected && written == [TRAILING_ITEM]
}

struct ScalePointResult {
    spec: ScalePointSpec,
    committed_chunks: u64,
    peak_live_heap_bytes: i64,
    median_micros: u128,
    point_json: serde_json::Value,
    exact_counts_ok: bool,
    bounded_chunks_ok: bool,
}

fn measure_scale_point(
    spec: ScalePointSpec,
    commit_receipt: &ChunkCommitReceipt,
) -> Result<ScalePointResult, Box<dyn Error>> {
    let dummy_peak = AtomicI64::new(0);
    for _ in 0..spec.warmup {
        let (_, report, _) = execute_once(spec, None, &dummy_peak, commit_receipt)?;
        if report.outcome() != ChunkExecutionOutcome::Completed {
            return Err("warmup run did not complete".into());
        }
    }

    let expected_chunks = spec.skips.div_ceil(u64::from(CHUNK_SIZE_U32)) + 1;
    let mut durations = Vec::with_capacity(spec.repetitions);
    let mut exact_counts_ok = true;
    let mut bounded_chunks_ok = true;
    let mut observed_chunks = 0_u64;

    for _ in 0..spec.repetitions {
        let (elapsed, report, exact) = execute_once(spec, None, &dummy_peak, commit_receipt)?;
        durations.push(elapsed);
        observed_chunks = report.committed_chunks().get();
        exact_counts_ok &= exact;
        bounded_chunks_ok &= observed_chunks == expected_chunks;
    }

    let peak_live = AtomicI64::new(0);
    let region = Region::new(ALLOCATOR);
    let (_, alloc_report, alloc_exact) =
        execute_once(spec, Some(&region), &peak_live, commit_receipt)?;
    let alloc_stats = region.change();
    let peak_live_bytes = peak_live.load(Ordering::Relaxed);
    exact_counts_ok &= alloc_exact;
    bounded_chunks_ok &= alloc_report.committed_chunks().get() == expected_chunks;

    let (latency_json, median_micros) = summarize_latencies(&durations, spec.skips);
    let point_json = json!({
        "disposition": disposition_label(spec.disposition),
        "chunk_size": CHUNK_SIZE_U32,
        "skips": spec.skips,
        "trailing_items": 1,
        "warmup": spec.warmup,
        "repetitions": spec.repetitions,
        "committed_chunks": observed_chunks,
        "expected_bounded_chunks": expected_chunks,
        "committed_read_skips": alloc_report.skip_counts().read(),
        "committed_items_read": alloc_report.committed_counts().read().get(),
        "committed_items_written": alloc_report.committed_counts().written().get(),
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

fn summarize_latencies(samples: &[Duration], skips: u64) -> (serde_json::Value, u128) {
    let mut micros: Vec<u128> = samples.iter().map(Duration::as_micros).collect();
    micros.sort_unstable();
    let n = micros.len();
    let median = micros.get(n / 2).copied().unwrap_or(0);
    let p95 = micros
        .get((n.saturating_sub(1) * 95) / 100)
        .copied()
        .unwrap_or(0);
    let total: u128 = micros.iter().copied().sum();
    let mean = if n == 0 {
        0.0
    } else {
        (total as f64) / (n as f64)
    };
    let variance = if n == 0 {
        0.0
    } else {
        micros
            .iter()
            .map(|&v| ((v as f64) - mean).powi(2))
            .sum::<f64>()
            / (n as f64)
    };
    let throughput = (median > 0).then(|| round2(((skips as f64) * 1_000_000.0) / (median as f64)));
    (
        json!({
            "samples": n, "min_micros": micros.first().copied().unwrap_or(0),
            "median_micros": median, "p95_micros": p95,
            "max_micros": micros.last().copied().unwrap_or(0),
            "mean_micros": round2(mean), "stddev_micros": round2(variance.sqrt()),
            "total_micros": total, "skips_per_sec_median": throughput,
        }),
        median,
    )
}

fn round2(value: f64) -> f64 {
    (value * 100.0).round() / 100.0
}

fn stats_json(stats: Stats) -> serde_json::Value {
    let total = stats.allocations + stats.deallocations + stats.reallocations;
    json!({
        "allocations": stats.allocations, "deallocations": stats.deallocations,
        "reallocations": stats.reallocations,
        "allocator_calls": u64::try_from(total).unwrap_or(u64::MAX),
        "bytes_allocated": stats.bytes_allocated,
        "bytes_deallocated": stats.bytes_deallocated,
        "bytes_reallocated": stats.bytes_reallocated,
    })
}

fn ratio_json(small: &ScalePointResult, large: &ScalePointResult) -> serde_json::Value {
    let latency_ratio = (small.median_micros > 0)
        .then(|| round2((large.median_micros as f64) / (small.median_micros as f64)));
    let peak_ratio = (small.peak_live_heap_bytes > 0)
        .then(|| round2((large.peak_live_heap_bytes as f64) / (small.peak_live_heap_bytes as f64)));
    json!({
        "disposition": disposition_label(small.spec.disposition),
        "chunk_size": CHUNK_SIZE_U32, "from_skips": small.spec.skips, "to_skips": large.spec.skips,
        "skip_scale_factor": round2((large.spec.skips as f64) / (small.spec.skips as f64)),
        "median_latency_ratio": latency_ratio,
        "peak_live_heap_delta_bytes": large.peak_live_heap_bytes - small.peak_live_heap_bytes,
        "peak_live_heap_ratio": peak_ratio,
    })
}

fn capture_stdout(program: &str, args: &[&str]) -> Option<String> {
    let out = Command::new(program).args(args).output().ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_owned())
}

/// Reads process resident memory in KiB independently of host page size:
/// `/proc/self/status` `VmRSS: <n> kB` on Linux, falling back to `ps -o rss=`.
fn process_rss_kib() -> Option<u64> {
    let linux_rss = cfg!(target_os = "linux")
        .then(|| fs::read_to_string("/proc/self/status").ok())
        .flatten()
        .and_then(|status| {
            status.lines().find_map(|line| {
                let mut fields = line.strip_prefix("VmRSS:")?.split_whitespace();
                let value: u64 = fields.next()?.parse().ok()?;
                (fields.next() == Some("kB")).then_some(value)
            })
        });
    linux_rss.or_else(|| {
        capture_stdout("ps", &["-o", "rss=", "-p", &std::process::id().to_string()])?
            .parse()
            .ok()
    })
}

fn environment_json() -> serde_json::Value {
    let llvm = capture_stdout("rustc", &["--version", "--verbose"]).and_then(|t| {
        t.lines()
            .find_map(|l| l.strip_prefix("LLVM version:").map(|s| s.trim().to_owned()))
    });
    let features: Vec<&str> = [
        cfg!(feature = "postgres").then_some("postgres"),
        cfg!(feature = "sqlite").then_some("sqlite"),
        cfg!(feature = "mysql").then_some("mysql"),
        cfg!(feature = "sqlserver").then_some("sqlserver"),
        cfg!(feature = "mongodb").then_some("mongodb"),
    ]
    .into_iter()
    .flatten()
    .collect();
    json!({
        "source_commit": capture_stdout("git", &["rev-parse", "HEAD"]),
        "source_tree_clean": capture_stdout("git", &["status", "--porcelain"]).map(|s| s.is_empty()),
        "tracked_tree_clean": capture_stdout("git", &["status", "--porcelain", "--untracked-files=no"]).map(|s| s.is_empty()),
        "rustc": capture_stdout("rustc", &["--version"]), "llvm": llvm,
        "profile": if cfg!(debug_assertions) { "debug" } else { "release" },
        "os": env::consts::OS, "kernel": capture_stdout("uname", &["-sr"]), "arch": env::consts::ARCH,
        "available_parallelism": std::thread::available_parallelism().map(std::num::NonZeroUsize::get).ok(),
        "features": features,
        "durability_settings": "in-memory ChunkTransactionManager and InMemoryFaultState; no external database, broker, or storage",
        "resident_kib": process_rss_kib(),
    })
}

fn evaluate_verdict(results: &[ScalePointResult]) -> [bool; 4] {
    [
        results.iter().all(|r| r.exact_counts_ok),
        results.iter().all(|r| r.bounded_chunks_ok),
        results[3].peak_live_heap_bytes
            <= results[0].peak_live_heap_bytes + PEAK_LIVE_HEAP_TOLERANCE_BYTES,
        results[5].peak_live_heap_bytes
            <= results[4].peak_live_heap_bytes + PEAK_LIVE_HEAP_TOLERANCE_BYTES,
    ]
}

fn build_report(results: &[ScalePointResult], verdict: [bool; 4]) -> serde_json::Value {
    let [exact, bounded, css_heap, rb_heap] = verdict;
    json!({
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
            ratio_json(&results[0], &results[1]),
            ratio_json(&results[2], &results[3]),
            ratio_json(&results[0], &results[3]),
            ratio_json(&results[4], &results[5]),
        ],
        "correctness": [
            { "assertion": "every run completed with exact read skip count S and wrote the trailing item once", "holds": exact },
            { "assertion": "every run committed bounded ChunkSize(4) skip chunks plus one trailing item chunk", "holds": bounded },
            { "assertion": "CommitSafeSkip peak live heap bytes stays bounded from S=256 to S=4096 (16x skip growth)", "holds": css_heap },
            { "assertion": "Rollback peak live heap bytes stays bounded from S=256 to S=512 (2x skip growth)", "holds": rb_heap },
        ],
        "notes": [
            "Peak live heap bytes are sampled inside ItemReader::read via stats_alloc::Region while ChunkBuffer::skips is live on the stack/heap.",
            "Timing samples use an in-memory no-op ChunkTransactionManager and InMemoryFaultState to separate framework chunk/fault overhead from external database I/O.",
            "The test asserts structural counts and bounded live heap growth rather than wall-clock duration thresholds so CI stays deterministic on loaded hosts.",
        ],
    })
}

fn write_report(report: &serde_json::Value) -> Result<(), Box<dyn Error>> {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let raw = PathBuf::from(env::var(OUTPUT_ENV).unwrap_or_else(|_| DEFAULT_OUTPUT.to_owned()));
    let path = if raw.is_absolute() {
        raw
    } else {
        root.join(raw)
    };
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(
        &path,
        format!("{}\n", serde_json::to_string_pretty(report)?),
    )?;
    Ok(())
}

#[test]
fn p005_consecutive_read_skip_scaling_measurement() -> Result<(), Box<dyn Error>> {
    let commit_receipt = chunk_fixture::receipt();
    let specs = [
        (256, RollbackDisposition::CommitSafeSkip, 2, 10),
        (512, RollbackDisposition::CommitSafeSkip, 2, 10),
        (2048, RollbackDisposition::CommitSafeSkip, 2, 10),
        (4096, RollbackDisposition::CommitSafeSkip, 2, 10),
        (256, RollbackDisposition::Rollback, 1, 5),
        (512, RollbackDisposition::Rollback, 1, 5),
    ];
    let results: Vec<_> = specs
        .into_iter()
        .map(|(skips, disposition, warmup, repetitions)| {
            measure_scale_point(
                ScalePointSpec {
                    skips,
                    disposition,
                    warmup,
                    repetitions,
                },
                &commit_receipt,
            )
        })
        .collect::<Result<_, _>>()?;

    let verdict = evaluate_verdict(&results);
    write_report(&build_report(&results, verdict))?;

    let [exact, bounded, css_heap, rb_heap] = verdict;
    assert!(
        exact,
        "every run must complete with exact read skip count S and write trailing item once"
    );
    assert!(
        bounded,
        "every run must commit bounded ChunkSize(4) skip chunks (CommitSafeSkip(256)={}, Rollback(256)={})",
        results[0].committed_chunks, results[4].committed_chunks,
    );
    assert!(
        css_heap,
        "CommitSafeSkip peak live heap must stay bounded: S=256 {}B, S=4096 {}B",
        results[0].peak_live_heap_bytes, results[3].peak_live_heap_bytes,
    );
    assert!(
        rb_heap,
        "Rollback peak live heap must stay bounded: S=256 {}B, S=512 {}B",
        results[4].peak_live_heap_bytes, results[5].peak_live_heap_bytes,
    );
    Ok(())
}
