//! Local load measurements that feed a node's bid.
//!
//! Six measurements, each normalized to [0, 1] against a shared limit:
//! queue length, CPU utilization, communication delay, recent service time,
//! I/O capability (log fsync latency) and recent reliability (answered pings).

use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Instant;

use crate::select::COST_ONE;
use crate::types::*;

/// Round trips remembered for each peer.
const RTT_RECENT: usize = 16;
const EWMA: f64 = 0.2;

/// How long a node with no work keeps the service time of its last job before it starts to fade.
pub const SERVICE_IDLE_MS: u64 = 1_000;

fn ewma(old: f64, sample: f64) -> f64 {
    if old == 0.0 {
        sample
    } else {
        old + EWMA * (sample - old)
    }
}

fn norm(value: f64, limit: f64) -> u32 {
    if limit <= 0.0 {
        return 0;
    }
    ((value / limit).clamp(0.0, 1.0) * COST_ONE as f64) as u32
}

pub struct LoadMon {
    /// Jobs queued or running on this node. Shared with the worker pool.
    pub queue: Arc<AtomicU32>,
    workers: u32,
    system_cpu: bool,
    cpu: f64,
    last_cpu: Option<(u64, u64, Instant)>,
    service_us: f64,
    /// When the last job finished, on the node's clock in ms.
    service_at_ms: u64,
    fsync_us: f64,
    rtt_us: HashMap<NodeId, f64>,
    /// The last round trips to each peer, the newest last (`rtt_floor_us`).
    rtt_recent: HashMap<NodeId, std::collections::VecDeque<u64>>,
    reliability: HashMap<NodeId, f64>,
    /// Incremented on every CPU sample; identifies the sample a bid was built from.
    pub sample_version: u64,
}

impl LoadMon {
    pub fn new(workers: u32, system_cpu: bool) -> Self {
        LoadMon {
            queue: Arc::new(AtomicU32::new(0)),
            workers: workers.max(1),
            system_cpu,
            cpu: 0.0,
            last_cpu: None,
            service_us: 0.0,
            service_at_ms: 0,
            fsync_us: 0.0,
            rtt_us: HashMap::new(),
            rtt_recent: HashMap::new(),
            reliability: HashMap::new(),
            sample_version: 0,
        }
    }

    pub fn queue_len(&self) -> u32 {
        self.queue.load(Ordering::Relaxed)
    }

    /// Re-read CPU usage. Call on a fixed period.
    pub fn sample_cpu(&mut self) {
        self.sample_version += 1;
        let Some((busy, total)) = (if self.system_cpu { read_system_cpu() } else { read_process_cpu() }) else { return };
        let now = Instant::now();
        if let Some((b0, t0, at)) = self.last_cpu {
            let used = if self.system_cpu {
                // Fraction of all CPU time that was not idle.
                let dt = total.saturating_sub(t0);
                if dt == 0 {
                    return;
                }
                busy.saturating_sub(b0) as f64 / dt as f64
            } else {
                // Process CPU seconds per wall second, relative to the worker pool size.
                let secs = now.duration_since(at).as_secs_f64();
                if secs <= 0.0 {
                    return;
                }
                busy.saturating_sub(b0) as f64 / 100.0 / secs / self.workers as f64
            };
            self.cpu = ewma(self.cpu, used.clamp(0.0, 1.0));
        }
        self.last_cpu = Some((busy, total, now));
    }

    /// A job finished at `now_ms` (the node's clock) after `us` microseconds.
    pub fn record_service(&mut self, us: u64, now_ms: u64) {
        self.service_us = ewma(self.service_us, us as f64);
        self.service_at_ms = now_ms;
    }

    /// Called with every CPU sample (design log D95). The service time is an average over finished jobs,
    /// so a node that wins nothing keeps the value of its last jobs: one that was slow would cost more
    /// than its peers and lose every round for good, although it is fast again. Once it has finished
    /// nothing for `SERVICE_IDLE_MS` and has no job queued or running, the value fades by one EWMA step
    /// per sample (60 ms becomes about 13 ms in 1.4 s), until the node wins a job and measures again.
    pub fn fade_idle_service(&mut self, now_ms: u64) {
        if self.queue_len() == 0 && now_ms.saturating_sub(self.service_at_ms) >= SERVICE_IDLE_MS {
            self.service_us -= EWMA * self.service_us;
        }
    }

    /// The service time of a job, averaged.
    pub fn service_us(&self) -> u64 {
        self.service_us as u64
    }

    pub fn record_fsync(&mut self, us: u64) {
        self.fsync_us = ewma(self.fsync_us, us as f64);
    }

    pub fn fsync_us(&self) -> u64 {
        self.fsync_us as u64
    }

    pub fn record_rtt(&mut self, peer: NodeId, us: u64) {
        let e = self.rtt_us.entry(peer).or_insert(0.0);
        *e = ewma(*e, us as f64);
        let r = self.rtt_recent.entry(peer).or_default();
        r.push_back(us);
        if r.len() > RTT_RECENT {
            r.pop_front();
        }
    }

    /// The shortest of the last round trips to `peer`: the distance itself, without what a queue or a lost
    /// packet added to some of them. 0 until the first is known.
    pub fn rtt_floor_us(&self, peer: NodeId) -> u64 {
        self.rtt_recent.get(&peer).and_then(|r| r.iter().min().copied()).unwrap_or(0)
    }

    /// Record whether the last ping to `peer` was answered.
    pub fn record_ping(&mut self, peer: NodeId, answered: bool) {
        let e = self.reliability.entry(peer).or_insert(1.0);
        *e += EWMA * (if answered { 1.0 } else { 0.0 } - *e);
    }

    /// The six cost components in millionths, in the order of the `W_*` constants.
    /// `promised` is work this node has just won but that has not reached its queue yet.
    pub fn components(&self, cfg: &SharedConfig, promised: u32) -> [u32; 6] {
        let mean = |m: &HashMap<NodeId, f64>, empty: f64| if m.is_empty() { empty } else { m.values().sum::<f64>() / m.len() as f64 };
        let mut c = [0u32; 6];
        c[W_QUEUE] = norm((self.queue_len() + promised) as f64, cfg.max_queue as f64);
        c[W_CPU] = norm(self.cpu, 1.0);
        c[W_DELAY] = norm(mean(&self.rtt_us, 0.0), cfg.rtt_limit_us as f64);
        c[W_SERVICE] = norm(self.service_us, cfg.service_limit_us as f64);
        // The cost uses (1 - capability) and (1 - reliability): slower disk or lost pings cost more.
        c[W_IO] = norm(self.fsync_us, cfg.io_limit_us as f64);
        c[W_RELIABILITY] = norm(1.0 - mean(&self.reliability, 1.0), 1.0);
        c
    }
}

/// CPU time used by this process so far, in hundredths of a second (0 if it cannot be read).
pub fn process_cpu_centis() -> u64 {
    read_process_cpu().map_or(0, |c| c.0)
}

/// Resident memory of this process in kilobytes. Read on Linux only; 0 elsewhere.
pub fn rss_kb() -> u64 {
    #[cfg(target_os = "linux")]
    {
        // Second field of statm: resident pages. Pages are 4 kB on the machines we use.
        if let Some(pages) = std::fs::read_to_string("/proc/self/statm").ok().and_then(|s| s.split_whitespace().nth(1).and_then(|p| p.parse::<u64>().ok())) {
            return pages * 4;
        }
    }
    0
}

#[cfg(windows)]
fn filetime(ft: windows_sys::Win32::Foundation::FILETIME) -> u64 {
    ((ft.dwHighDateTime as u64) << 32) | ft.dwLowDateTime as u64
}

/// `(user + kernel)` CPU time of this process in hundredths of a second (the unit the Linux path uses).
#[cfg(windows)]
fn read_process_cpu() -> Option<(u64, u64)> {
    use windows_sys::Win32::Foundation::FILETIME;
    use windows_sys::Win32::System::Threading::{GetCurrentProcess, GetProcessTimes};
    let z = FILETIME { dwLowDateTime: 0, dwHighDateTime: 0 };
    let (mut create, mut exit, mut kernel, mut user) = (z, z, z, z);
    // SAFETY: the pointers refer to live locals; the pseudo-handle needs no cleanup.
    let ok = unsafe { GetProcessTimes(GetCurrentProcess(), &mut create, &mut exit, &mut kernel, &mut user) };
    (ok != 0).then(|| ((filetime(kernel) + filetime(user)) / 100_000, 0))
}

/// `(busy, total)` over all CPUs, in 100 ns units.
#[cfg(windows)]
fn read_system_cpu() -> Option<(u64, u64)> {
    use windows_sys::Win32::Foundation::FILETIME;
    use windows_sys::Win32::System::Threading::GetSystemTimes;
    let z = FILETIME { dwLowDateTime: 0, dwHighDateTime: 0 };
    let (mut idle, mut kernel, mut user) = (z, z, z);
    // SAFETY: the pointers refer to live locals.
    let ok = unsafe { GetSystemTimes(&mut idle, &mut kernel, &mut user) };
    // Kernel time already includes idle time.
    (ok != 0).then(|| {
        let total = filetime(kernel) + filetime(user);
        (total.saturating_sub(filetime(idle)), total)
    })
}

/// `(utime + stime)` of this process in clock ticks.
#[cfg(not(windows))]
fn read_process_cpu() -> Option<(u64, u64)> {
    let s = std::fs::read_to_string("/proc/self/stat").ok()?;
    // The command name may contain spaces; fields are counted after the closing parenthesis.
    let rest = &s[s.rfind(')')? + 1..];
    let f: Vec<&str> = rest.split_whitespace().collect();
    let utime: u64 = f.get(11)?.parse().ok()?;
    let stime: u64 = f.get(12)?.parse().ok()?;
    Some((utime + stime, 0))
}

/// `(busy, total)` jiffies summed over all CPUs.
#[cfg(not(windows))]
fn read_system_cpu() -> Option<(u64, u64)> {
    let s = std::fs::read_to_string("/proc/stat").ok()?;
    let line = s.lines().next()?;
    let v: Vec<u64> = line.split_whitespace().skip(1).filter_map(|x| x.parse().ok()).collect();
    if v.len() < 4 {
        return None;
    }
    let total: u64 = v.iter().take(8).sum();
    let idle = v[3] + v.get(4).copied().unwrap_or(0);
    Some((total - idle, total))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn components_are_normalized_and_clamped() {
        let cfg = SharedConfig::default();
        let mut m = LoadMon::new(2, false);
        assert_eq!(m.components(&cfg, 0), [0; 6], "an idle node costs nothing");
        m.queue.store(cfg.max_queue * 3, Ordering::Relaxed);
        m.record_service(cfg.service_limit_us as u64 / 2, 1);
        m.record_ping(2, false);
        let c = m.components(&cfg, 0);
        assert_eq!(c[W_QUEUE], COST_ONE);
        assert_eq!(c[W_SERVICE], COST_ONE / 2);
        assert!(c[W_RELIABILITY] > 0);
    }

    #[test]
    fn process_cpu_is_readable_on_linux_and_windows() {
        if cfg!(any(target_os = "linux", windows)) {
            assert!(read_process_cpu().is_some());
            assert!(read_system_cpu().is_some());
        }
    }

    #[test]
    fn cpu_use_shows_up_in_the_measurement() {
        if !cfg!(any(target_os = "linux", windows)) {
            return;
        }
        for system in [false, true] {
            let mut m = LoadMon::new(1, system);
            m.sample_cpu();
            let (busy0, total0) = if system { read_system_cpu() } else { read_process_cpu() }.unwrap();
            // Spin on one core for a while.
            let until = Instant::now() + std::time::Duration::from_millis(400);
            let mut x = 1u64;
            while Instant::now() < until {
                x = crate::util::mix(x);
            }
            std::hint::black_box(x);
            m.sample_cpu();
            let (busy1, total1) = if system { read_system_cpu() } else { read_process_cpu() }.unwrap();
            assert!(busy1 > busy0, "busy time advances (system: {system})");
            assert!(total1 >= total0);
            let cpu = m.components(&SharedConfig::default(), 0)[W_CPU];
            assert!(cpu > 0 && cpu <= COST_ONE, "CPU component {cpu} (system: {system})");
            if !system {
                // One core spinning in a one-worker pool is most of a core.
                assert!(cpu > COST_ONE / 4, "process CPU component {cpu}");
            }
        }
    }

    #[test]
    fn process_totals_are_readable() {
        if cfg!(any(target_os = "linux", windows)) {
            let before = process_cpu_centis();
            let until = Instant::now() + std::time::Duration::from_millis(60);
            let mut x = 1u64;
            while Instant::now() < until {
                x = crate::util::mix(x);
            }
            std::hint::black_box(x);
            assert!(process_cpu_centis() > before, "CPU time advances while a core spins");
        }
        if cfg!(target_os = "linux") {
            assert!(rss_kb() > 1_000, "a running process holds more than a megabyte");
        }
    }

    /// The service-time component, for a node whose service time is all that differs from idle.
    fn service(m: &LoadMon) -> u32 {
        m.components(&SharedConfig::default(), 0)[W_SERVICE]
    }

    #[test]
    fn a_slow_service_time_fades_once_the_node_is_idle() {
        // Node 3 after demo scenario 2: its last jobs took 60 ms (0.3 of the 200 ms limit), then it
        // wins nothing, so no finished job can lower the average. It fades instead, one step per sample.
        let mut m = LoadMon::new(2, false);
        m.record_service(60_000, 10_000);
        assert_eq!(service(&m), 300_000);
        m.fade_idle_service(10_999);
        assert_eq!(service(&m), 300_000, "idle for less than a second: unchanged");
        m.fade_idle_service(11_000);
        assert_eq!(service(&m), 240_000, "48 ms");
        m.fade_idle_service(11_200);
        assert_eq!(service(&m), 192_000, "38.4 ms");
    }

    #[test]
    fn a_node_with_work_in_hand_keeps_its_service_time() {
        // A job still queued or running may be as slow as the last ones: no fading while there is one.
        let mut m = LoadMon::new(2, false);
        m.record_service(60_000, 10_000);
        m.queue.store(1, Ordering::Relaxed);
        m.fade_idle_service(15_000);
        assert_eq!(service(&m), 300_000);
    }

    #[test]
    fn a_finished_job_restarts_the_idle_wait() {
        let mut m = LoadMon::new(2, false);
        m.record_service(60_000, 10_000);
        m.record_service(60_000, 10_800);
        m.fade_idle_service(11_500);
        assert_eq!(service(&m), 300_000, "the last job finished 0.7 s ago");
        m.fade_idle_service(11_800);
        assert_eq!(service(&m), 240_000, "now 1 s ago");
    }

    #[test]
    fn work_just_won_counts_as_queued() {
        let cfg = SharedConfig::default();
        let m = LoadMon::new(2, false);
        let idle = m.components(&cfg, 0)[W_QUEUE];
        let promised = m.components(&cfg, 4)[W_QUEUE];
        assert_eq!(idle, 0);
        assert_eq!(promised, COST_ONE / cfg.max_queue * 4);
        assert_eq!(m.components(&cfg, cfg.max_queue * 10)[W_QUEUE], COST_ONE, "clamped at the limit");
    }
}
