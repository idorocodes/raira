use std::collections::VecDeque;
use std::f64::consts::PI;

// What a scaler is allowed to know. Everything here is measurable in a real system.
pub struct Stats {
    pub now_secs: f64,
    pub arrival_rate: f64,     // requests/s measured over the last interval
    pub queue_len: usize,      // requests waiting
    pub target_workers: usize, // workers starting, idle or busy
    pub utilization: f64,      // 0..1 over the last interval
    pub avg_service_secs: f64, // running average service time
}

pub trait Scaler {
    #[allow(dead_code)]
    fn name(&self) -> String;
    fn initial_workers(&self) -> usize {
        1
    }
    fn desired_workers(&mut self, stats: &Stats) -> usize;
}

// Baseline 1: never changes.
pub struct Fixed(pub usize);

impl Scaler for Fixed {
    fn name(&self) -> String {
        format!("Fixed({})", self.0)
    }
    fn initial_workers(&self) -> usize {
        self.0
    }
    fn desired_workers(&mut self, _stats: &Stats) -> usize {
        self.0
    }
}

// Baseline 2: react to how busy we are right now.
// After scaling up it waits `cooldown` ticks before scaling up again
// (like real autoscalers), so slow-starting workers aren't over-ordered.
pub struct Threshold {
    high: f64,
    low: f64,
    cooldown: u32,
    wait: u32,
}

impl Threshold {
    pub fn new(high: f64, low: f64, cooldown: u32) -> Self {
        Threshold {
            high,
            low,
            cooldown,
            wait: 0,
        }
    }
}

impl Scaler for Threshold {
    fn name(&self) -> String {
        "Threshold".to_string()
    }
    fn desired_workers(&mut self, s: &Stats) -> usize {
        let n = s.target_workers;
        if self.wait > 0 {
            self.wait -= 1;
        }
        if (s.utilization > self.high || s.queue_len > 0) && self.wait == 0 {
            self.wait = self.cooldown;
            n + 1
        } else if s.utilization < self.low {
            n.saturating_sub(1)
        } else {
            n
        }
    }
}

// Baseline 3: queueing formula on a moving average of the arrival rate.
// workers = ceil(avg_rate * service_time / target_utilization)
pub struct MovingAverage {
    window: VecDeque<f64>,
    size: usize,
    target_util: f64,
}

impl MovingAverage {
    pub fn new(size: usize, target_util: f64) -> Self {
        MovingAverage {
            window: VecDeque::new(),
            size,
            target_util,
        }
    }
}

impl Scaler for MovingAverage {
    fn name(&self) -> String {
        "MovingAvg".to_string()
    }
    fn desired_workers(&mut self, s: &Stats) -> usize {
        self.window.push_back(s.arrival_rate);
        if self.window.len() > self.size {
            self.window.pop_front();
        }
        let avg = self.window.iter().sum::<f64>() / self.window.len() as f64;
        workers_for(avg, s.avg_service_secs, self.target_util)
    }
}

// ---------------------------------------------------------------------------
// Classic forecasters. They all use the same formula as MovingAverage and
// Learned, so the only difference is how the future rate is forecast.
// ---------------------------------------------------------------------------
fn workers_for(forecast: f64, avg_service_secs: f64, target_util: f64) -> usize {
    ((forecast.max(0.0) * avg_service_secs / target_util).ceil() as usize).max(1)
}

// "Same as one period ago": averages the readings around the matching moment
// one (or more) full periods back. The period must be told to it.
pub struct SeasonalNaive {
    period: usize,
    horizon: usize,
    target_util: f64,
    history: VecDeque<f64>,
}

impl SeasonalNaive {
    pub fn new(period: usize, horizon: usize, target_util: f64) -> Self {
        SeasonalNaive {
            period,
            horizon,
            target_util,
            history: VecDeque::new(),
        }
    }
}

impl Scaler for SeasonalNaive {
    fn name(&self) -> String {
        "SeasonalNaive".to_string()
    }
    fn desired_workers(&mut self, s: &Stats) -> usize {
        let rate = s.arrival_rate;
        self.history.push_back(rate);
        let k = (self.horizon + self.period - 1) / self.period;
        let o = k * self.period - self.horizon; // ticks back to the matching moment
        while self.history.len() > o + 2 {
            self.history.pop_front();
        }
        let len = self.history.len();
        let mut forecast = rate; // until a full period of history exists
        if len > o {
            let mut vals = vec![self.history[len - 1 - o]];
            if o >= 1 {
                vals.push(self.history[len - o]);
            }
            if len > o + 1 {
                vals.push(self.history[len - 2 - o]);
            }
            forecast = vals.iter().sum::<f64>() / vals.len() as f64;
        }
        workers_for(forecast, s.avg_service_secs, self.target_util)
    }
}

// Holt's linear trend: smoothed level plus smoothed trend, extended `horizon` ticks.
pub struct Holt {
    alpha: f64,
    beta: f64,
    horizon: usize,
    target_util: f64,
    level: Option<f64>,
    trend: f64,
}

impl Holt {
    pub fn new(alpha: f64, beta: f64, horizon: usize, target_util: f64) -> Self {
        Holt {
            alpha,
            beta,
            horizon,
            target_util,
            level: None,
            trend: 0.0,
        }
    }
}

impl Scaler for Holt {
    fn name(&self) -> String {
        "Holt".to_string()
    }
    fn desired_workers(&mut self, s: &Stats) -> usize {
        let rate = s.arrival_rate;
        let level = match self.level {
            None => rate,
            Some(l) => {
                let new_l = self.alpha * rate + (1.0 - self.alpha) * (l + self.trend);
                self.trend = self.beta * (new_l - l) + (1.0 - self.beta) * self.trend;
                new_l
            }
        };
        self.level = Some(level);
        let forecast = level + self.horizon as f64 * self.trend;
        workers_for(forecast, s.avg_service_secs, self.target_util)
    }
}

// Additive Holt-Winters: level + trend + a repeating seasonal pattern of `period` ticks.
pub struct HoltWinters {
    alpha: f64,
    beta: f64,
    gamma: f64,
    period: usize,
    horizon: usize,
    target_util: f64,
    readings: usize,
    first_period: Vec<f64>,
    level: f64,
    trend: f64,
    season: Vec<f64>,
}

impl HoltWinters {
    pub fn new(
        alpha: f64,
        gamma: f64,
        period: usize,
        horizon: usize,
        target_util: f64,
    ) -> Self {
        HoltWinters {
            alpha,
            beta: 0.1, // fixed
            gamma,
            period,
            horizon,
            target_util,
            readings: 0,
            first_period: Vec::new(),
            level: 0.0,
            trend: 0.0,
            season: Vec::new(),
        }
    }
}

impl Scaler for HoltWinters {
    fn name(&self) -> String {
        "HoltWinters".to_string()
    }
    fn desired_workers(&mut self, s: &Stats) -> usize {
        let rate = s.arrival_rate;
        let n = self.readings;
        self.readings += 1;

        let forecast;
        if n < self.period {
            // Learning the first full period; forecast = last value.
            self.first_period.push(rate);
            if n + 1 == self.period {
                self.level = self.first_period.iter().sum::<f64>() / self.period as f64;
                self.trend = 0.0;
                self.season = self.first_period.iter().map(|r| r - self.level).collect();
            }
            forecast = rate;
        } else {
            let i = n % self.period;
            let (l_prev, b_prev) = (self.level, self.trend);
            self.level = self.alpha * (rate - self.season[i]) + (1.0 - self.alpha) * (l_prev + b_prev);
            self.trend = self.beta * (self.level - l_prev) + (1.0 - self.beta) * b_prev;
            self.season[i] = self.gamma * (rate - self.level) + (1.0 - self.gamma) * self.season[i];
            forecast = self.level
                + self.horizon as f64 * self.trend
                + self.season[(n + self.horizon) % self.period];
        }
        workers_for(forecast, s.avg_service_secs, self.target_util)
    }
}

// ---------------------------------------------------------------------------
// The learned scaler: an online linear model (recursive least squares) with
// Fourier clock features that forecasts the arrival rate `horizon` ticks ahead
// from the last `lags` readings and current time, learning continuously.
// ---------------------------------------------------------------------------
const RATE_SCALE: f64 = 100.0; // keep model inputs near 0..1
const CANDIDATE_PERIODS_SECS: [f64; 3] = [60.0, 120.0, 300.0]; // 12, 24, 60 ticks

pub struct Learned {
    lags: usize,
    horizon: usize,
    target_util: f64,
    forget: f64,
    warmup: usize,
    history: VecDeque<f64>,
    pending: VecDeque<Vec<f64>>, // features waiting for their label
    w: Vec<f64>,
    p: Vec<Vec<f64>>,
    trained: usize,
}

impl Learned {
    pub fn new(lags: usize, horizon: usize, target_util: f64) -> Self {
        // lags + 2 harmonics (sin + cos = 4 features) per candidate period + bias
        let n_fourier = CANDIDATE_PERIODS_SECS.len() * 4;
        let n = lags + n_fourier + 1;
        let mut w = vec![0.0; n];
        w[lags - 1] = 1.0; // start as "next = latest reading"
        let mut p = vec![vec![0.0; n]; n];
        for i in 0..n {
            p[i][i] = 10.0;
        }
        Learned {
            lags,
            horizon,
            target_util,
            forget: 0.995,
            warmup: 6,
            history: VecDeque::new(),
            pending: VecDeque::new(),
            w,
            p,
            trained: 0,
        }
    }

    fn features(&self, now_secs: f64) -> Vec<f64> {
        let mut x: Vec<f64> = self.history.iter().map(|r| r / RATE_SCALE).collect();
        for &period in &CANDIDATE_PERIODS_SECS {
            let angle = 2.0 * PI * now_secs / period;
            x.push(angle.sin());
            x.push(angle.cos());
            x.push((2.0 * angle).sin());
            x.push((2.0 * angle).cos());
        }
        x.push(1.0);
        x
    }

    fn predict(&self, x: &[f64]) -> f64 {
        self.w.iter().zip(x).map(|(a, b)| a * b).sum()
    }

    // One recursive-least-squares step with forgetting.
    fn train(&mut self, x: &[f64], y: f64) {
        let n = x.len();
        let px: Vec<f64> = (0..n)
            .map(|i| (0..n).map(|j| self.p[i][j] * x[j]).sum())
            .collect();
        let denom = self.forget + x.iter().zip(&px).map(|(a, b)| a * b).sum::<f64>();
        let k: Vec<f64> = px.iter().map(|v| v / denom).collect();
        let err = y - self.predict(x);
        for i in 0..n {
            self.w[i] += k[i] * err;
        }
        // P = (P - k * (x^T P)) / forget ; x^T P equals px^T because P is symmetric
        for i in 0..n {
            for j in 0..n {
                self.p[i][j] = (self.p[i][j] - k[i] * px[j]) / self.forget;
            }
        }
    }

    // Feed the latest rate reading and current clock; get forecast `horizon` ticks ahead.
    pub fn forecast(&mut self, rate: f64, now_secs: f64) -> f64 {
        self.history.push_back(rate);
        if self.history.len() > self.lags {
            self.history.pop_front();
        }
        let avg = self.history.iter().sum::<f64>() / self.history.len() as f64;

        let mut forecast = avg; // fallback until the model has seen enough
        if self.history.len() == self.lags {
            let x = self.features(now_secs);
            self.pending.push_back(x.clone());
            if self.pending.len() > self.horizon {
                let old = self.pending.pop_front().unwrap();
                self.train(&old, rate / RATE_SCALE); // label: the rate we see now
                self.trained += 1;
            }
            if self.trained >= self.warmup {
                forecast = (self.predict(&x) * RATE_SCALE).clamp(0.0, 500.0);
            }
        }
        forecast
    }
}

impl Scaler for Learned {
    fn name(&self) -> String {
        "Learned".to_string()
    }
    fn desired_workers(&mut self, s: &Stats) -> usize {
        let forecast = self.forecast(s.arrival_rate, s.now_secs);
        workers_for(forecast, s.avg_service_secs, self.target_util)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Does the model actually forecast better than naive methods?
    // Rates are 5-second counts of a wave with Poisson-like noise.
    #[test]
    fn forecast_accuracy() {
        let horizon = 2;
        let mut m = Learned::new(6, horizon, 0.8);
        let (mut e_l, mut e_p, mut e_ma, mut n) = (0.0, 0.0, 0.0, 0.0);
        let mut seed: u64 = 12345;
        let mut noise = || {
            // tiny LCG, roughly +-7% noise like a 5 s count of ~40/s traffic
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            ((seed >> 33) as f64 / (1u64 << 31) as f64 - 0.5) * 2.0 * 0.07
        };
        let rates: Vec<f64> = (0..600)
            .map(|k| {
                let t = k as f64 * 5.0;
                (40.0 + 25.0 * (2.0 * PI * t / 300.0).sin()) * (1.0 + noise())
            })
            .collect();
        let mut forecasts = Vec::new();
        for (k, &r) in rates.iter().enumerate() {
            forecasts.push(m.forecast(r, k as f64 * 5.0));
        }
        for k in 60..(rates.len() - horizon) {
            let truth = rates[k + horizon];
            let ma6 = rates[k - 5..=k].iter().sum::<f64>() / 6.0;
            e_l += (forecasts[k] - truth).abs();
            e_p += (rates[k] - truth).abs();
            e_ma += (ma6 - truth).abs();
            n += 1.0;
        }
        println!(
            "mean abs error, forecasting {} ticks ahead: Learned {:.2} | last value {:.2} | 6-tick average {:.2}",
            horizon,
            e_l / n,
            e_p / n,
            e_ma / n
        );
        assert!(e_l / n < e_p / n, "model should beat 'last value' on a wave");
    }
}