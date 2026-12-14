//! The metrics of the wallet service.
//!
//! Each metric name and its help text is a constant in this file, and [`DESCRIBE`] gives the help
//! text to the recorder once. Other modules record only through the types of this file.

use std::sync::LazyLock;

use metrics::{Counter, Gauge, counter, describe_counter, describe_gauge, gauge};

const WORK_REJECTED: &str = "ztreamer.service.work.rejected";
const WORK_REJECTED_HELP: &str =
    "Requests rejected by work admission because the concurrency limit was full.";

const CACHE_HITS: &str = "ztreamer.service.cache.hits";
const CACHE_HITS_HELP: &str = "In-memory RPC cache hits.";

const CACHE_MISSES: &str = "ztreamer.service.cache.misses";
const CACHE_MISSES_HELP: &str = "In-memory RPC cache misses.";

const CACHE_EVICTIONS: &str = "ztreamer.service.cache.evictions";
const CACHE_EVICTIONS_HELP: &str = "Entries evicted from in-memory RPC caches.";

const CACHE_BYTES: &str = "ztreamer.service.cache.bytes";
const CACHE_BYTES_HELP: &str = "Accounted bytes held by byte-budgeted in-memory RPC caches.";

/// Gives the help text of each metric to the recorder. Each constructor of handles forces it.
static DESCRIBE: LazyLock<()> = LazyLock::new(|| {
    describe_counter!(WORK_REJECTED, WORK_REJECTED_HELP);
    describe_counter!(CACHE_HITS, CACHE_HITS_HELP);
    describe_counter!(CACHE_MISSES, CACHE_MISSES_HELP);
    describe_counter!(CACHE_EVICTIONS, CACHE_EVICTIONS_HELP);
    describe_gauge!(CACHE_BYTES, CACHE_BYTES_HELP);
});

/// The metric handle of one [`WorkLimit`](crate::compact::work_limit::WorkLimit).
#[derive(Clone, Debug)]
pub(crate) struct WorkLimitMetrics {
    rejected: Counter,
}

impl WorkLimitMetrics {
    /// Takes the handle for work class `class`.
    pub(crate) fn new(class: &'static str) -> Self {
        LazyLock::force(&DESCRIBE);
        Self { rejected: counter!(WORK_REJECTED, "class" => class) }
    }

    /// Counts one rejected request.
    pub(crate) fn rejected(&self) {
        self.rejected.increment(1);
    }
}

/// Metric handles for one in-memory RPC cache.
#[derive(Clone, Debug)]
pub(crate) struct CacheMetrics {
    hits: Counter,
    misses: Counter,
    evictions: Counter,
    bytes: Gauge,
}

impl CacheMetrics {
    /// Takes the handles for the cache named `cache`.
    pub(crate) fn new(cache: &'static str) -> Self {
        LazyLock::force(&DESCRIBE);
        Self {
            hits: counter!(CACHE_HITS, "cache" => cache),
            misses: counter!(CACHE_MISSES, "cache" => cache),
            evictions: counter!(CACHE_EVICTIONS, "cache" => cache),
            bytes: gauge!(CACHE_BYTES, "cache" => cache),
        }
    }

    /// Counts one cache hit.
    pub(crate) fn hit(&self) {
        self.hits.increment(1);
    }

    /// Counts one cache miss.
    pub(crate) fn miss(&self) {
        self.misses.increment(1);
    }

    /// Counts `count` evicted entries.
    pub(crate) fn evictions(&self, count: u64) {
        if count > 0 {
            self.evictions.increment(count);
        }
    }

    /// Records the current accounted byte size of the cache.
    pub(crate) fn set_bytes(&self, bytes: usize) {
        self.bytes.set(bytes as f64);
    }
}
