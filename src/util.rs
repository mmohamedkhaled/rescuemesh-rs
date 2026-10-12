//! Small shared helpers: clocks, a deterministic PRNG, and command-line parsing.
//!
//! We keep these in-house instead of pulling crates so that every source of
//! randomness in the planner and the simulated tests is reproducible from a seed.

use std::collections::HashMap;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

/// Wall-clock milliseconds since the Unix epoch. Used only for values that are
/// carried inside messages or commands (timestamps, lease expiry).
pub fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

/// Wall-clock microseconds since the Unix epoch.
pub fn now_us() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_micros() as u64).unwrap_or(0)
}

/// Monotonic clock for local timers (election timeouts, bid windows).
#[derive(Clone, Copy)]
pub struct Clock(Instant);

impl Clock {
    pub fn new() -> Self {
        Clock(Instant::now())
    }
    /// Milliseconds since the clock was created. Starts at 1 so that 0 can mean "never".
    pub fn ms(&self) -> u64 {
        self.0.elapsed().as_millis() as u64 + 1
    }
}

impl Default for Clock {
    fn default() -> Self {
        Self::new()
    }
}

/// How long this node has known each item in its current version, on its own monotonic clock.
///
/// Timeouts that a node decides on (work that takes too long, a lease that has run out) must not
/// compare its clock with a timestamp written by another machine: if the clocks differ by more
/// than the timeout, everything looks overdue at once, or never does.
pub struct FirstSeen<K> {
    seen: HashMap<K, (u64, u64)>,
}

impl<K: std::hash::Hash + Eq> FirstSeen<K> {
    pub fn new() -> Self {
        FirstSeen { seen: HashMap::new() }
    }

    /// Milliseconds since `key` was first seen with this `version`. The first call for a key, or
    /// for a new version of it, starts the clock and returns 0.
    pub fn age(&mut self, key: K, version: u64, now_ms: u64) -> u64 {
        let e = self.seen.entry(key).or_insert((version, now_ms));
        if e.0 != version {
            *e = (version, now_ms);
        }
        now_ms.saturating_sub(e.1)
    }

    /// Forget items for which `keep` is false.
    pub fn retain(&mut self, keep: impl Fn(&K) -> bool) {
        self.seen.retain(|k, _| keep(k));
    }

    pub fn len(&self) -> usize {
        self.seen.len()
    }

    pub fn is_empty(&self) -> bool {
        self.seen.is_empty()
    }
}

impl<K: std::hash::Hash + Eq> Default for FirstSeen<K> {
    fn default() -> Self {
        Self::new()
    }
}

/// One round of the SplitMix64 finalizer; a cheap, well-distributed 64-bit hash.
pub fn mix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

/// SplitMix64 generator. Deterministic for a given seed.
#[derive(Clone, Debug)]
pub struct SplitMix64(pub u64);

impl SplitMix64 {
    pub fn new(seed: u64) -> Self {
        SplitMix64(seed)
    }
    /// Seed from the wall clock and a salt (used where reproducibility is not needed).
    pub fn from_time(salt: u64) -> Self {
        SplitMix64(mix(now_us() ^ salt.rotate_left(32)))
    }
    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    /// Uniform in `[0, n)`; returns 0 when `n == 0`.
    pub fn below(&mut self, n: u64) -> u64 {
        if n == 0 {
            0
        } else {
            self.next_u64() % n
        }
    }
    /// Uniform in `[lo, hi)`.
    pub fn range(&mut self, lo: u64, hi: u64) -> u64 {
        lo + self.below(hi.saturating_sub(lo))
    }
    /// Uniform in `[0, 1)`.
    pub fn next_f64(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }
    /// Exponentially distributed value with the given mean.
    pub fn exp(&mut self, mean: f64) -> f64 {
        -mean * (1.0 - self.next_f64()).ln()
    }
}

/// FNV-1a over a byte slice; used as a record checksum and a state fingerprint.
pub fn fnv64(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in bytes {
        h ^= *b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

/// Minimal `--key value` / `--flag` / positional argument parser.
pub struct Args {
    pub positional: Vec<String>,
    named: HashMap<String, String>,
}

impl Args {
    pub fn from_env() -> Self {
        Self::parse(std::env::args().skip(1).collect())
    }

    pub fn parse(raw: Vec<String>) -> Self {
        let mut positional = Vec::new();
        let mut named = HashMap::new();
        let mut i = 0;
        while i < raw.len() {
            let a = &raw[i];
            if let Some(key) = a.strip_prefix("--") {
                if let Some((k, v)) = key.split_once('=') {
                    named.insert(k.to_string(), v.to_string());
                } else if i + 1 < raw.len() && !raw[i + 1].starts_with("--") {
                    named.insert(key.to_string(), raw[i + 1].clone());
                    i += 1;
                } else {
                    named.insert(key.to_string(), "true".to_string());
                }
            } else {
                positional.push(a.clone());
            }
            i += 1;
        }
        Args { positional, named }
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        self.named.get(key).map(|s| s.as_str())
    }

    pub fn has(&self, key: &str) -> bool {
        self.named.contains_key(key)
    }

    pub fn flag(&self, key: &str) -> bool {
        matches!(self.get(key), Some("true") | Some("1") | Some("yes") | Some("on"))
    }

    /// Parse `--key` as `T`, falling back to `default` when absent. Exits on a malformed value.
    pub fn num<T: std::str::FromStr>(&self, key: &str, default: T) -> T {
        match self.get(key) {
            None => default,
            Some(v) => v.parse().unwrap_or_else(|_| {
                eprintln!("invalid value for --{key}: {v}");
                std::process::exit(2)
            }),
        }
    }

    pub fn string(&self, key: &str, default: &str) -> String {
        self.get(key).unwrap_or(default).to_string()
    }

    /// Comma-separated list.
    pub fn list(&self, key: &str) -> Vec<String> {
        self.get(key).map(|v| v.split(',').filter(|s| !s.is_empty()).map(|s| s.trim().to_string()).collect()).unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_seen_measures_on_the_local_clock_per_version() {
        let mut seen: FirstSeen<u32> = FirstSeen::new();
        assert_eq!(seen.age(7, 1, 1_000), 0, "the first sighting starts the clock");
        assert_eq!(seen.age(7, 1, 1_400), 400);
        assert_eq!(seen.age(7, 2, 1_500), 0, "a new version starts it again");
        assert_eq!(seen.age(7, 2, 6_500), 5_000);
        assert_eq!(seen.age(8, 1, 6_500), 0, "items are independent");
        seen.retain(|k| *k != 7);
        assert_eq!(seen.len(), 1);
        assert_eq!(seen.age(7, 2, 7_000), 0, "a forgotten item is new again");
    }

    #[test]
    fn arguments_parse_flags_values_and_positionals() {
        let a = Args::parse(["run", "--users", "16", "--no-fsync", "--label=x", "--nodes", "a:1,b:2", "tail"].iter().map(|s| s.to_string()).collect());
        assert_eq!(a.positional, vec!["run", "tail"]);
        assert_eq!(a.num("users", 0u32), 16);
        assert!(a.flag("no-fsync"));
        assert_eq!(a.string("label", ""), "x");
        assert_eq!(a.list("nodes"), vec!["a:1", "b:2"]);
        assert_eq!(a.num("missing", 5u32), 5);
        assert!(!a.flag("users"), "a value is not a flag");
    }

    #[test]
    fn the_generator_is_reproducible_and_stays_in_range() {
        let (mut a, mut b) = (SplitMix64::new(42), SplitMix64::new(42));
        assert!((0..100).all(|_| a.next_u64() == b.next_u64()));
        let mut r = SplitMix64::new(1);
        assert!((0..1_000).all(|_| r.range(10, 20) >= 10 && r.range(10, 20) < 20));
        assert_eq!(r.below(0), 0);
        assert_eq!(r.range(5, 5), 5, "an empty range gives its lower bound");
        assert!((0..1_000).all(|_| (0.0..1.0).contains(&r.next_f64())));
    }
}
