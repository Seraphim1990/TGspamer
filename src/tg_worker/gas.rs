use std::time::Duration;

use configparser::ini::Ini;
use tokio::time::Instant;

pub const WINDOW: Duration = Duration::from_secs(600);

#[derive(Clone, Default)]
pub struct GasCurve(Vec<[f64; 2]>);

impl GasCurve {
    pub fn load(path: &str) -> Result<Self, String> {
        let mut ini = Ini::new();
        ini.load(path)?;
        let points: Vec<[f64; 2]> = serde_json::from_str(
            &ini.get("Gas", "power_to_m3h")
                .unwrap_or_else(|| "[]".into()),
        )
        .map_err(|e| e.to_string())?;
        Self::new(points)
    }

    fn new(points: Vec<[f64; 2]>) -> Result<Self, String> {
        if points.iter().flatten().any(|v| !v.is_finite() || *v < 0.0)
            || points.windows(2).any(|p| p[0][0] >= p[1][0])
            || points.len() == 1
        {
            return Err(
                "Gas curve requires at least two nonnegative points with increasing power, or []"
                    .into(),
            );
        }
        Ok(Self(points))
    }

    fn rate(&self, power: f64) -> Option<f64> {
        for p in &self.0 {
            if power == p[0] {
                return Some(p[1]);
            }
        }
        self.0.windows(2).find_map(|p| {
            (power >= p[0][0] && power <= p[1][0])
                .then(|| p[0][1] + (p[1][1] - p[0][1]) * (power - p[0][0]) / (p[1][0] - p[0][0]))
        })
    }
}

pub struct GasCounter {
    curve: GasCurve,
    window_start: Instant,
    sum: f64,
    count: u64,
    total: f64,
    complete: bool,
}

impl GasCounter {
    pub fn new(curve: GasCurve, now: Instant) -> Self {
        Self {
            curve,
            window_start: now,
            sum: 0.0,
            count: 0,
            total: 0.0,
            complete: true,
        }
    }

    pub fn deadline(&self) -> Instant {
        self.window_start + WINDOW
    }

    pub fn sample(&mut self, power: Option<f64>) {
        if let Some(p) = power.filter(|p| p.is_finite() && *p >= 0.0) {
            self.sum += p;
            self.count += 1;
        } else {
            self.complete = false;
        }
    }

    pub fn mark_incomplete(&mut self) {
        self.complete = false;
    }

    fn close_window(&mut self, end: Instant) {
        let seconds = end.duration_since(self.window_start).as_secs_f64();
        if seconds > 0.0 {
            let rate = if self.count > 0 {
                self.curve.rate(self.sum / self.count as f64)
            } else {
                None
            };
            if let Some(rate) = rate {
                self.total += rate * seconds / 3600.0;
            } else {
                self.complete = false;
            }
        }
        self.sum = 0.0;
        self.count = 0;
        self.window_start = end;
    }

    pub fn advance(&mut self, now: Instant) {
        while self.deadline() <= now {
            self.close_window(self.deadline());
        }
    }

    pub fn finish(mut self, now: Instant, known_start: bool) -> String {
        self.advance(now);
        self.close_window(now);
        if self.curve.0.is_empty() {
            "Орієнтовно спожито газу: недоступно (не задано таблицю витрат)".into()
        } else if !self.complete {
            format!(
                "Орієнтовно спожито газу: {:.2} м³ за наявними даними (неповний облік)",
                self.total
            )
        } else if !known_start {
            format!(
                "Орієнтовно спожито газу: {:.2} м³ від початку спостереження",
                self.total
            )
        } else {
            format!("Орієнтовно спожито газу: {:.2} м³", self.total)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn curve() -> GasCurve {
        GasCurve::new(vec![[0.0, 12.0], [100.0, 24.0]]).unwrap()
    }

    #[test]
    fn arithmetic_mean_full_and_partial_windows_and_reset() {
        let now = Instant::now();
        let mut gas = GasCounter::new(curve(), now);
        gas.sample(Some(0.0));
        gas.sample(Some(100.0));
        gas.advance(now + WINDOW);
        assert!((gas.total - 3.0).abs() < 1e-9);
        gas.sample(Some(100.0));
        assert!(
            gas.finish(now + WINDOW + Duration::from_secs(300), true)
                .contains("5.00 м³")
        );
        let gas = GasCounter::new(curve(), now);
        assert_eq!(gas.total, 0.0);
        assert_eq!(gas.count, 0);
    }

    #[test]
    fn missing_windows_and_out_of_range_are_incomplete() {
        let now = Instant::now();
        let mut gas = GasCounter::new(curve(), now);
        gas.sample(Some(101.0));
        gas.advance(now + WINDOW);
        assert!(!gas.complete);
        assert_eq!(gas.total, 0.0);
        gas.advance(now + WINDOW * 2);
        assert_eq!(gas.total, 0.0);
    }

    #[test]
    fn invalid_curve_and_missing_configuration() {
        assert!(GasCurve::new(vec![[1.0, 1.0], [0.0, 2.0]]).is_err());
        assert!(GasCurve::new(vec![[0.0, -1.0], [1.0, 2.0]]).is_err());
        assert!(
            GasCounter::new(GasCurve::default(), Instant::now())
                .finish(Instant::now(), true)
                .contains("не задано")
        );
    }
}
