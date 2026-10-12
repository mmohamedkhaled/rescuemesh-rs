//! Summary statistics for the experiments: percentiles and confidence intervals.

use serde::Serialize;

#[derive(Clone, Debug, Default, Serialize)]
pub struct Summary {
    pub n: usize,
    pub mean: f64,
    pub stddev: f64,
    pub min: f64,
    pub p50: f64,
    pub p95: f64,
    pub p99: f64,
    pub max: f64,
}

/// Percentile by linear interpolation between closest ranks. `sorted` must be ascending.
pub fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let rank = p.clamp(0.0, 100.0) / 100.0 * (sorted.len() - 1) as f64;
    let (lo, hi) = (rank.floor() as usize, rank.ceil() as usize);
    sorted[lo] + (sorted[hi] - sorted[lo]) * (rank - lo as f64)
}

pub fn summarize(values: &[f64]) -> Summary {
    if values.is_empty() {
        return Summary::default();
    }
    let mut v = values.to_vec();
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let n = v.len();
    let mean = v.iter().sum::<f64>() / n as f64;
    let var = if n > 1 { v.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / (n - 1) as f64 } else { 0.0 };
    Summary { n, mean, stddev: var.sqrt(), min: v[0], p50: percentile(&v, 50.0), p95: percentile(&v, 95.0), p99: percentile(&v, 99.0), max: v[n - 1] }
}

/// Two-sided 95% critical value of Student's t for `df` degrees of freedom.
fn t95(df: usize) -> f64 {
    const T: [f64; 30] = [
        12.706, 4.303, 3.182, 2.776, 2.571, 2.447, 2.365, 2.306, 2.262, 2.228, 2.201, 2.179, 2.160, 2.145, 2.131, 2.120, 2.110, 2.101, 2.093, 2.086, 2.080, 2.074, 2.069, 2.064,
        2.060, 2.056, 2.052, 2.048, 2.045, 2.042,
    ];
    match df {
        0 => f64::NAN,
        1..=30 => T[df - 1],
        // Beyond the table, the value for the smallest df of each range: never too narrow.
        31..=40 => 2.040,
        41..=60 => 2.020,
        61..=120 => 2.000,
        _ => 1.980,
    }
}

/// Mean and half-width of the 95% confidence interval, treating each value as
/// one independent run. (Requests inside one run are correlated, so intervals
/// are computed across runs, never across requests.)
pub fn ci95(values: &[f64]) -> (f64, f64) {
    let s = summarize(values);
    if s.n < 2 {
        return (s.mean, 0.0);
    }
    (s.mean, t95(s.n - 1) * s.stddev / (s.n as f64).sqrt())
}

/// Jain's fairness index: 1.0 when all shares are equal, 1/n when one gets everything.
pub fn jain(shares: &[f64]) -> f64 {
    let sum: f64 = shares.iter().sum();
    let sq: f64 = shares.iter().map(|x| x * x).sum();
    if sq == 0.0 {
        1.0
    } else {
        sum * sum / (shares.len() as f64 * sq)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentiles_interpolate() {
        let v: Vec<f64> = (1..=100).map(|x| x as f64).collect();
        assert_eq!(percentile(&v, 0.0), 1.0);
        assert_eq!(percentile(&v, 100.0), 100.0);
        assert!((percentile(&v, 50.0) - 50.5).abs() < 1e-9);
        assert!((percentile(&v, 99.0) - 99.01).abs() < 1e-9);
    }

    #[test]
    fn confidence_interval_matches_hand_calculation() {
        // n = 4, mean 5, sample stddev 2.582, t(3) = 3.182.
        let (mean, half) = ci95(&[2.0, 4.0, 6.0, 8.0]);
        assert!((mean - 5.0).abs() < 1e-9);
        assert!((half - 3.182 * 2.581_988_9 / 2.0).abs() < 1e-3);
    }

    #[test]
    fn the_critical_value_never_understates_the_interval() {
        // Exact two-sided 95% values of Student's t; ours may be wider, never narrower.
        for (df, exact) in
            [(1, 12.706), (29, 2.045), (30, 2.042), (31, 2.0395), (40, 2.0211), (41, 2.0195), (60, 2.0003), (61, 1.9996), (120, 1.9799), (121, 1.9798), (10_000, 1.9602)]
        {
            assert!(t95(df) >= exact - 5e-4, "df {df}: {} is below {exact}", t95(df));
            assert!(t95(df) <= exact * 1.011, "df {df}: {} is far above {exact}", t95(df));
        }
    }

    #[test]
    fn fairness_index_bounds() {
        assert!((jain(&[1.0, 1.0, 1.0]) - 1.0).abs() < 1e-9);
        assert!((jain(&[1.0, 0.0, 0.0]) - 1.0 / 3.0).abs() < 1e-9);
    }
}
