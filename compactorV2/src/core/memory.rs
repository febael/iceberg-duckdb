//! Memory instrumentation for the query server.
//!
//! ## Why this module exists
//!
//! The multi-tenant plan (SPEC §2/§4) is many ephemeral, per-client query
//! servers on shared hardware. The question that decides whether that fits
//! on a box is not "how much memory does a query server use" but "how much
//! does one query *spike* to", because a tenant normally has at most one
//! query in flight, and the box has to survive N tenants spiking at once.
//! An average is useless for that; the peak is the only number that sizes a
//! node.
//!
//! So every query records a peak, from two independent sources, and neither
//! is redundant:
//!
//! * **DuckDB's own accounting** (`duckdb_memory()`), which reports what the
//!   engine believes it has allocated for buffers, and is the number that
//!   `memory_limit` actually governs. It excludes anything outside DuckDB
//!   (Arrow result buffers, NDJSON serialization, the process itself).
//! * **Process RSS**, which is the number the kernel and the OOM killer act
//!   on, and therefore the number that sizes a container. It includes
//!   everything, but it is also sticky: allocators return pages to the OS
//!   lazily, so RSS after a big query stays high and *understates* the
//!   marginal cost of a second concurrent query.
//!
//! Reporting both, per query, is what makes the difference between the two
//! interpretable. Reporting one would silently answer a different question
//! than the one asked.
//!
//! ## Sampling, not hooking
//!
//! Peak RSS is sampled by a background thread at a fixed interval rather
//! than measured by an allocator hook. That is a real trade-off and it is
//! recorded in the output: a spike shorter than the sampling interval can be
//! missed entirely. The alternative (a global allocator wrapper) would make
//! every allocation in the process pay for a counter, which distorts exactly
//! the latency being measured. `samples` is emitted alongside the peak so a
//! reader can tell a well-sampled query (hundreds of samples) from one that
//! finished in less than one interval and is therefore only bounded, not
//! measured.
//!
//! On Linux RSS comes from `/proc/self/statm`; on macOS from `task_info`
//! via `ps` (no libproc dependency for a diagnostic path). If neither is
//! available the peak is reported as `None` rather than zero, because a
//! zero here would look like a real measurement of "no memory".

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// One query's memory profile.
#[derive(Debug, Clone, Default)]
pub struct MemoryProfile {
    /// RSS before the query started, in bytes. The baseline a spike is
    /// measured against.
    pub rss_before: Option<u64>,
    /// Highest RSS observed while the query ran.
    pub rss_peak: Option<u64>,
    /// RSS once the query finished. Compared against `rss_before` this shows
    /// how much the query *retained* (caches, DuckDB buffers held for reuse)
    /// versus merely touched.
    pub rss_after: Option<u64>,
    /// DuckDB's own reported allocation, peak observed *during* the query.
    ///
    /// Sampled on the same thread and schedule as RSS, not read once at the
    /// end. Reading it afterwards measures what DuckDB still holds after
    /// releasing the query's buffers, which for an aggregation is close to
    /// nothing -- a number that looks like a measurement of the query but is
    /// actually a measurement of the idle engine.
    pub duckdb_peak: Option<u64>,
    /// How many RSS samples were taken. 0 or 1 means the query was shorter
    /// than the sampling interval and the peak is a bound, not a measurement.
    pub samples: u64,
    pub sample_interval_ms: u64,
}

impl MemoryProfile {
    /// Peak minus baseline: the marginal cost of this query, which is the
    /// number that multiplies by concurrency.
    pub fn rss_spike(&self) -> Option<u64> {
        match (self.rss_peak, self.rss_before) {
            (Some(peak), Some(before)) => Some(peak.saturating_sub(before)),
            _ => None,
        }
    }

    /// What the query kept after finishing.
    pub fn rss_retained(&self) -> Option<u64> {
        match (self.rss_after, self.rss_before) {
            (Some(after), Some(before)) => Some(after.saturating_sub(before)),
            _ => None,
        }
    }

    /// Whether the peak is trustworthy as a measurement rather than a bound.
    pub fn well_sampled(&self) -> bool {
        self.samples >= 3
    }

    pub fn to_json(&self) -> serde_json::Value {
        serde_json::json!({
            "rss_before_bytes": self.rss_before,
            "rss_peak_bytes": self.rss_peak,
            "rss_after_bytes": self.rss_after,
            "rss_spike_bytes": self.rss_spike(),
            "rss_retained_bytes": self.rss_retained(),
            "duckdb_peak_bytes": self.duckdb_peak,
            "samples": self.samples,
            "sample_interval_ms": self.sample_interval_ms,
            "well_sampled": self.well_sampled(),
        })
    }
}

/// Samples RSS on a background thread for the duration of one query.
///
/// Deliberately one sampler per query rather than one long-lived sampler:
/// the interesting quantity is per-query, and a shared sampler would need
/// the queries to be serialized to attribute a peak to one of them.
pub struct MemorySampler {
    stop: Arc<AtomicBool>,
    peak: Arc<AtomicU64>,
    duckdb_peak: Arc<AtomicU64>,
    duckdb_seen: Arc<AtomicUsize>,
    samples: Arc<AtomicU64>,
    /// `usize::MAX` sentinel means "never read a value", which is how a
    /// platform with no RSS source is distinguished from a real zero.
    got_any: Arc<AtomicUsize>,
    rss_before: Option<u64>,
    interval: Duration,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl MemorySampler {
    /// Start sampling. `interval` is typically 10-25ms: fine enough to catch
    /// a multi-hundred-ms query's ramp, coarse enough that the sampling
    /// itself costs nothing measurable.
    pub fn start(interval: Duration) -> Self {
        Self::start_with_probe(interval, None)
    }

    /// Start sampling, additionally polling `probe` for DuckDB's own reported
    /// allocation on each tick.
    ///
    /// The probe must not need the engine's connection lock: the query holds
    /// it for its whole duration, so a probe that waited on it would block the
    /// sampler thread until the query finished and then record exactly the
    /// post-query value this exists to avoid. `QueryEngine` satisfies this by
    /// reading a separate cursor-free connection handle.
    pub fn start_with_probe(
        interval: Duration,
        probe: Option<Arc<dyn Fn() -> Option<u64> + Send + Sync>>,
    ) -> Self {
        let rss_before = read_rss();
        let stop = Arc::new(AtomicBool::new(false));
        let peak = Arc::new(AtomicU64::new(rss_before.unwrap_or(0)));
        let duckdb_peak = Arc::new(AtomicU64::new(0));
        let duckdb_seen = Arc::new(AtomicUsize::new(0));
        let samples = Arc::new(AtomicU64::new(0));
        let got_any = Arc::new(AtomicUsize::new(usize::from(rss_before.is_some())));

        let handle = {
            let stop = stop.clone();
            let peak = peak.clone();
            let duckdb_peak_t = duckdb_peak.clone();
            let duckdb_seen_t = duckdb_seen.clone();
            let samples = samples.clone();
            let got_any = got_any.clone();
            std::thread::Builder::new()
                .name("mem-sampler".to_string())
                .spawn(move || {
                    while !stop.load(Ordering::Relaxed) {
                        if let Some(rss) = read_rss() {
                            peak.fetch_max(rss, Ordering::Relaxed);
                            samples.fetch_add(1, Ordering::Relaxed);
                            got_any.store(1, Ordering::Relaxed);
                        }
                        if let Some(probe) = probe.as_ref() {
                            if let Some(bytes) = probe() {
                                duckdb_peak_t.fetch_max(bytes, Ordering::Relaxed);
                                duckdb_seen_t.store(1, Ordering::Relaxed);
                            }
                        }
                        std::thread::sleep(interval);
                    }
                })
                .ok()
        };

        Self {
            stop,
            peak,
            duckdb_peak,
            duckdb_seen,
            samples,
            got_any,
            rss_before,
            interval,
            handle,
        }
    }

    /// Stop sampling and produce the profile.
    ///
    /// `duckdb_fallback` is used only when no probe was supplied (or the probe
    /// never returned a value), so callers without a live probe still get a
    /// figure, clearly derived from a single post-query reading.
    pub fn finish(mut self, duckdb_fallback: Option<u64>) -> MemoryProfile {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
        let available = self.got_any.load(Ordering::Relaxed) == 1;
        let rss_after = read_rss();
        let duckdb_peak = if self.duckdb_seen.load(Ordering::Relaxed) == 1 {
            Some(self.duckdb_peak.load(Ordering::Relaxed))
        } else {
            duckdb_fallback
        };
        MemoryProfile {
            rss_before: self.rss_before,
            rss_peak: if available {
                Some(self.peak.load(Ordering::Relaxed))
            } else {
                None
            },
            rss_after,
            duckdb_peak,
            samples: self.samples.load(Ordering::Relaxed),
            sample_interval_ms: self.interval.as_millis() as u64,
        }
    }
}

impl Drop for MemorySampler {
    fn drop(&mut self) {
        // If `finish` was never called (early return on a query error), the
        // thread must still be told to stop, or it outlives the query and
        // leaks for the process lifetime.
        self.stop.store(true, Ordering::Relaxed);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

/// Current process RSS in bytes, or `None` if this platform has no
/// supported source.
#[cfg(target_os = "linux")]
pub fn read_rss() -> Option<u64> {
    // /proc/self/statm field 2 is resident pages.
    let text = std::fs::read_to_string("/proc/self/statm").ok()?;
    let pages: u64 = text.split_whitespace().nth(1)?.parse().ok()?;
    Some(pages * 4096)
}

#[cfg(target_os = "macos")]
pub fn read_rss() -> Option<u64> {
    // `ps -o rss=` reports KiB. Shelling out per sample would be far too
    // expensive at a 10ms interval, so this uses the mach task_info call
    // that `ps` itself reads, via libproc's already-linked symbols.
    //
    // SAFETY: `task_info` writes exactly `MACH_TASK_BASIC_INFO_COUNT` u32s
    // into the provided struct, which is what `info` is sized for. Failure
    // is signalled by a non-zero return, checked before reading.
    unsafe {
        use std::os::raw::{c_int, c_uint};

        #[repr(C)]
        #[derive(Default)]
        struct MachTaskBasicInfo {
            virtual_size: u64,
            resident_size: u64,
            resident_size_max: u64,
            user_time: [i32; 2],
            system_time: [i32; 2],
            policy: c_int,
            suspend_count: c_int,
        }

        extern "C" {
            fn mach_task_self() -> c_uint;
            fn task_info(
                target_task: c_uint,
                flavor: c_uint,
                task_info_out: *mut MachTaskBasicInfo,
                task_info_outCnt: *mut c_uint,
            ) -> c_int;
        }

        const MACH_TASK_BASIC_INFO: c_uint = 20;
        let mut info = MachTaskBasicInfo::default();
        let mut count =
            (std::mem::size_of::<MachTaskBasicInfo>() / std::mem::size_of::<u32>()) as c_uint;
        let rc = task_info(mach_task_self(), MACH_TASK_BASIC_INFO, &mut info, &mut count);
        if rc != 0 {
            return None;
        }
        Some(info.resident_size)
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub fn read_rss() -> Option<u64> {
    None
}

/// Format bytes for the metrics line. Kept separate from
/// `util::format_bytes` on purpose: metric values must never contain a
/// space, since the whole point of the `key=value` line format is that a
/// naive whitespace split parses it (the same convention the PoC's
/// `compact-metrics` lines use).
pub fn metric_bytes(bytes: Option<u64>) -> String {
    match bytes {
        Some(b) => b.to_string(),
        None => "unknown".to_string(),
    }
}

/// One machine-parseable line per query, for capacity planning.
///
/// This is treated as an interface: prose log lines change freely, these
/// keys do not. Concurrency estimation is a `grep`/`awk` away:
///
/// ```text
/// grep query-metrics queryserver.log | awk '{...}'   # peak spike per query
/// ```
#[allow(clippy::too_many_arguments)]
pub fn query_metrics_line(
    client: &str,
    mode: &str,
    rows: usize,
    duration_ms: u128,
    prepare_ms: u128,
    profile: &MemoryProfile,
    memory_limit: &str,
    status: &str,
) -> String {
    format!(
        "[query-metrics] client={client} mode={mode} status={status} rows={rows} \
         duration_ms={duration_ms} prepare_ms={prepare_ms} memory_limit={memory_limit} \
         rss_before={} rss_peak={} rss_after={} rss_spike={} rss_retained={} duckdb_peak={} \
         samples={} sample_interval_ms={} well_sampled={}",
        metric_bytes(profile.rss_before),
        metric_bytes(profile.rss_peak),
        metric_bytes(profile.rss_after),
        metric_bytes(profile.rss_spike()),
        metric_bytes(profile.rss_retained()),
        metric_bytes(profile.duckdb_peak),
        profile.samples,
        profile.sample_interval_ms,
        profile.well_sampled(),
    )
}

/// Given a measured per-query spike and a memory budget, how many such
/// queries fit concurrently. The arithmetic is trivial; having it in one
/// place with the caveats attached is the point.
///
/// `baseline` is the resident footprint a server holds even when idle (for
/// table mode, the loaded tables), which is paid once per *server*, not per
/// query.
pub fn estimate_concurrency(budget_bytes: u64, baseline_bytes: u64, spike_bytes: u64) -> Option<u64> {
    if spike_bytes == 0 {
        // A zero spike means the measurement failed or the query was too
        // short to sample. Returning "infinity" here would be a lie that
        // sizes a cluster wrong, so refuse instead.
        return None;
    }
    let available = budget_bytes.saturating_sub(baseline_bytes);
    Some(available / spike_bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rss_is_readable_on_this_platform() {
        // Both supported platforms must return something plausible; a test
        // that skips silently would hide the module being inert.
        let rss = read_rss();
        assert!(rss.is_some(), "read_rss() returned None on a supported platform");
        assert!(rss.unwrap() > 1024 * 1024, "implausibly small RSS: {rss:?}");
    }

    #[test]
    fn sampler_records_a_peak_and_samples() {
        let s = MemorySampler::start(Duration::from_millis(5));
        // Allocate something big enough to move RSS, and write to every page
        // so the pages are actually resident rather than merely reserved
        // (a `with_capacity` alone may never fault them in).
        let mut v: Vec<u8> = vec![0u8; 64 * 1024 * 1024];
        for i in (0..v.len()).step_by(4096) {
            v[i] = (i % 251) as u8;
        }
        // Keep the allocation observably alive across at least a few
        // sampling intervals.
        std::hint::black_box(&v);
        std::thread::sleep(Duration::from_millis(40));
        let profile = s.finish(None);
        drop(v);
        assert!(profile.samples >= 3, "too few samples: {}", profile.samples);
        assert!(profile.well_sampled());
        assert!(profile.rss_peak.unwrap() >= profile.rss_before.unwrap());
    }

    #[test]
    fn concurrency_estimate_refuses_zero_spike() {
        assert_eq!(estimate_concurrency(20_000, 0, 0), None);
        assert_eq!(estimate_concurrency(20_000, 4_000, 4_000), Some(4));
        // Baseline exceeding budget yields zero, not an underflow panic.
        assert_eq!(estimate_concurrency(1_000, 5_000, 100), Some(0));
    }

    #[test]
    fn probe_peak_beats_a_post_query_reading() {
        // The point of probing on the sampler thread: a value that only exists
        // *while* the work runs must still be captured. Simulated here with a
        // probe that reports a large figure during sampling and zero after,
        // which is exactly how DuckDB behaves once it frees query buffers.
        let live = Arc::new(AtomicBool::new(true));
        let live_probe = live.clone();
        let probe: Arc<dyn Fn() -> Option<u64> + Send + Sync> = Arc::new(move || {
            if live_probe.load(Ordering::Relaxed) {
                Some(500_000_000)
            } else {
                Some(1_000)
            }
        });

        let sampler = MemorySampler::start_with_probe(Duration::from_millis(5), Some(probe));
        std::thread::sleep(Duration::from_millis(40));
        live.store(false, Ordering::Relaxed);
        // The fallback (what a post-query read would have produced) is
        // deliberately tiny; the sampled peak must win.
        let profile = sampler.finish(Some(1_000));
        assert_eq!(profile.duckdb_peak, Some(500_000_000));
    }

    #[test]
    fn without_a_probe_the_fallback_is_used() {
        let sampler = MemorySampler::start(Duration::from_millis(5));
        std::thread::sleep(Duration::from_millis(15));
        let profile = sampler.finish(Some(4_242));
        assert_eq!(profile.duckdb_peak, Some(4_242));
    }

    #[test]
    fn metric_values_never_contain_spaces() {
        let profile = MemoryProfile {
            rss_before: Some(1),
            rss_peak: Some(2),
            rss_after: Some(1),
            duckdb_peak: None,
            samples: 5,
            sample_interval_ms: 10,
        };
        let line = query_metrics_line("acme", "oneshot-local-views", 10, 5, 1, &profile, "20GB", "ok");
        for field in line.trim_start_matches("[query-metrics] ").split_whitespace() {
            assert!(field.contains('='), "field without '=': {field}");
        }
        assert!(line.contains("duckdb_peak=unknown"));
    }
}
