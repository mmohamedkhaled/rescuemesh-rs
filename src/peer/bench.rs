//! The bench that shows the servers carry no P2P (student 1, design log D104), behind `rm-p2pbench`.
//!
//! Pairs of peers, a pinger and an echoer in zones of their own, find each other through the
//! directory. Then three windows of the same length run in turn: **idle** (only heartbeats),
//! **direct** (pings and their answers over the P2P link) and **via the servers** (the same exchange
//! as directory row changes, pushed by the servers to the partner's subscription). Every server's
//! byte counters (`NetCounters::wire_in`, `wire_out`, `p2p_in`) are read before and after each window.
//! The verdict: no P2P frame reached a server, and the servers' bytes during the direct window grew
//! by at most `MARGIN` of the P2P bytes. The via-servers window shows what the same exchange costs
//! the servers when it does go through them.
//!
//! Both paths are timed as round trips on the pinger's clock, so no two machines' clocks need agree.

use serde::Serialize;

use crate::directory::msg::ClientId;
use crate::directory::net::HostConfig;
use crate::peer::net::TcpConfig;
use crate::planner::ZONES;
use crate::types::ZoneId;

/// Pinger *i* is `ID_BASE + 2i`, its echoer `ID_BASE + 2i + 1`. A bench on another machine (`--echo`)
/// uses the same numbers, so each side knows the other's IDs.
pub const ID_BASE: ClientId = 7_000_000;
/// How much the servers' bytes may grow during the direct window, as a share of that window's P2P
/// bytes: room for the timing noise of heartbeats between two windows.
pub const MARGIN: f64 = 0.05;

#[derive(Clone, Debug)]
pub struct BenchConfig {
    pub pairs: u16,
    /// Pings per second per pair, at most: a pair waits for each answer (`Pacer`).
    pub rate: u32,
    pub window_ms: u64,
    /// Pair *i* uses zones `zone_base + 2i` (pinger) and `zone_base + 2i + 1` (echoer).
    pub zone_base: ZoneId,
    /// A ping not answered in this time is lost.
    pub lost_after_ms: u64,
    /// How long to wait for the echoers to be found, and for the warm-up.
    pub find_timeout_ms: u64,
    pub listen: String,
    pub advertise: Option<String>,
    pub host: HostConfig,
    pub link: TcpConfig,
}

impl Default for BenchConfig {
    fn default() -> Self {
        BenchConfig {
            pairs: 10,
            rate: 20,
            window_ms: 30_000,
            zone_base: 200,
            lost_after_ms: 5_000,
            find_timeout_ms: 30_000,
            listen: "127.0.0.1:0".to_string(),
            advertise: None,
            host: HostConfig::default(),
            link: TcpConfig::default(),
        }
    }
}

impl BenchConfig {
    pub fn check(&self) -> Result<(), &'static str> {
        if self.pairs == 0 {
            return Err("at least one pair");
        }
        if self.rate == 0 {
            return Err("a rate of at least one ping per second");
        }
        if self.window_ms == 0 {
            return Err("windows of at least 1 ms");
        }
        if self.lost_after_ms == 0 {
            return Err("a ping needs time to be answered");
        }
        if self.zone_base as u32 + 2 * self.pairs as u32 > ZONES as u32 {
            return Err("the pairs' zones go past the last zone (255): fewer pairs or a lower zone base");
        }
        Ok(())
    }

    pub fn pinger(&self, i: u16) -> (ClientId, ZoneId) {
        (ID_BASE + 2 * i as ClientId, self.zone_base + 2 * i)
    }

    pub fn echoer(&self, i: u16) -> (ClientId, ZoneId) {
        (ID_BASE + 2 * i as ClientId + 1, self.zone_base + 2 * i + 1)
    }
}

/// One pair's pings, one at a time: the next is sent `interval` after the previous one, or when its
/// answer arrives, whichever is later. Only the answer to the outstanding ping counts, so a late
/// answer to a ping already lost is never taken for the next one's. Times in µs, from one monotonic
/// clock.
#[derive(Clone, Debug)]
pub struct Pacer {
    interval_us: u64,
    lost_after_us: u64,
    next_us: u64,
    /// The outstanding ping and when it was sent.
    out: Option<(u64, u64)>,
}

impl Pacer {
    pub fn new(interval_us: u64, lost_after_us: u64) -> Pacer {
        Pacer { interval_us, lost_after_us, next_us: 0, out: None }
    }

    pub fn due(&self, now_us: u64) -> bool {
        self.out.is_none() && now_us >= self.next_us
    }

    pub fn sent(&mut self, ping: u64, now_us: u64) {
        self.out = Some((ping, now_us));
        self.next_us = now_us.saturating_add(self.interval_us);
    }

    /// The round trip in µs, if `ping` is the outstanding one.
    pub fn answered(&mut self, ping: u64, now_us: u64) -> Option<u64> {
        match self.out {
            Some((p, at)) if p == ping => {
                self.out = None;
                Some(now_us.saturating_sub(at))
            }
            _ => None,
        }
    }

    /// True once, when the outstanding ping has waited `lost_after` for its answer.
    pub fn expire(&mut self, now_us: u64) -> bool {
        match self.out {
            Some((_, at)) if now_us.saturating_sub(at) >= self.lost_after_us => {
                self.out = None;
                true
            }
            _ => false,
        }
    }

    pub fn outstanding(&self) -> Option<u64> {
        self.out.map(|(p, _)| p)
    }
}

/// One window. Server figures are summed over the servers.
#[derive(Clone, Debug, Default, Serialize)]
pub struct WindowReport {
    /// How long the window lasted.
    pub ms: u64,
    pub server_in: u64,
    pub server_out: u64,
    /// P2P frames that reached a server during the window.
    pub p2p_at_servers: u64,
    /// Every P2P byte of the pairs (the pingers' link, in and out).
    pub p2p_bytes: u64,
    pub sent: u64,
    pub answered: u64,
    pub lost: u64,
    /// Round trips of the answered pings, in ms: p50, p95, p99.
    pub rtt_ms: [f64; 3],
}

impl WindowReport {
    pub fn server_bytes(&self) -> u64 {
        self.server_in + self.server_out
    }
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct BenchReport {
    /// Servers that answered every status read.
    pub servers: usize,
    pub idle: WindowReport,
    pub direct: WindowReport,
    pub via_servers: WindowReport,
    /// P2P frames that reached a server since it started, summed over the servers.
    pub p2p_at_servers_total: u64,
}

/// The servers carried no P2P: none reached them, and their bytes did not grow with the P2P bytes.
pub fn verdict(r: &BenchReport) -> bool {
    let grew = r.direct.server_bytes().saturating_sub(r.idle.server_bytes());
    r.p2p_at_servers_total == 0 && grew as f64 <= MARGIN * r.direct.p2p_bytes as f64
}

#[cfg(test)]
mod tests {
    use super::*;

    fn d() -> BenchConfig {
        BenchConfig::default()
    }

    #[test]
    fn refused_settings() {
        assert!(d().check().is_ok());
        for bad in [
            BenchConfig { pairs: 0, ..d() },
            BenchConfig { rate: 0, ..d() },
            BenchConfig { window_ms: 0, ..d() },
            BenchConfig { lost_after_ms: 0, ..d() },
            BenchConfig { pairs: 29, ..d() },
        ] {
            assert!(bad.check().is_err(), "pairs {} rate {} window {} lost {}", bad.pairs, bad.rate, bad.window_ms, bad.lost_after_ms);
        }
        assert!(BenchConfig { pairs: 28, ..d() }.check().is_ok(), "200 + 56 = 256: zones 200 to 255");
    }

    #[test]
    fn ids_and_zones_of_a_pair() {
        assert_eq!(d().pinger(0), (7_000_000, 200));
        assert_eq!(d().echoer(0), (7_000_001, 201));
        assert_eq!(d().pinger(3), (7_000_006, 206));
    }

    #[test]
    fn the_next_ping_waits_for_the_answer_and_the_rate() {
        let mut p = Pacer::new(50_000, 5_000_000);
        assert!(p.due(0));
        p.sent(1, 0);
        assert!(!p.due(60_000), "still outstanding");
        assert_eq!(p.answered(1, 70_000), Some(70_000));
        assert!(p.due(70_000));
        p.sent(2, 70_000);
        assert_eq!(p.answered(2, 71_000), Some(1_000));
        assert!(!p.due(100_000), "the rate");
        assert!(p.due(120_000));
    }

    #[test]
    fn a_late_answer_to_a_lost_ping_is_ignored() {
        let mut p = Pacer::new(50_000, 5_000_000);
        p.sent(1, 0);
        assert!(!p.expire(4_999_999));
        assert!(p.expire(5_000_000));
        assert!(!p.expire(5_000_001), "lost once");
        assert!(p.due(5_000_000));
        p.sent(2, 5_000_000);
        assert_eq!(p.answered(1, 5_000_100), None, "the answer to the lost ping");
        assert_eq!(p.outstanding(), Some(2));
        assert_eq!(p.answered(2, 5_000_200), Some(200));
    }

    /// Idle: 100_000 server bytes (40_000 in, 60_000 out). Direct: `direct` server bytes and 100_000
    /// P2P bytes.
    fn report(direct: u64, p2p_at_servers_total: u64) -> BenchReport {
        BenchReport {
            servers: 3,
            idle: WindowReport { server_in: 40_000, server_out: 60_000, ..WindowReport::default() },
            direct: WindowReport { server_in: direct / 2, server_out: direct - direct / 2, p2p_bytes: 100_000, ..WindowReport::default() },
            via_servers: WindowReport::default(),
            p2p_at_servers_total,
        }
    }

    #[test]
    fn the_verdict() {
        assert!(verdict(&report(104_000, 0)), "grew 4_000, under 5% of 100_000");
        assert!(verdict(&report(105_000, 0)), "exactly 5%");
        assert!(!verdict(&report(105_001, 0)));
        assert!(verdict(&report(99_000, 0)), "fewer bytes than idle");
        assert!(!verdict(&report(100_000, 1)), "one P2P frame reached a server");
    }
}
