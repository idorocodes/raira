use std::collections::VecDeque;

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
        ((avg * s.avg_service_secs / self.target_util).ceil() as usize).max(1)
    }
}


// ---------------------------------------------------------------------------
// The learned scaler: an online linear model (recursive least squares) that
// forecasts the arrival rate `horizon` ticks ahead from the last `lags`
// readings, and keeps learning as new readings arrive.
// It then uses the SAME formula as MovingAverage, so the only difference
// between the two is "learned forecast" vs "moving average".
// ---------------------------------------------------------------------------
const RATE_SCALE: f64 = 100.0; // keep model inputs near 0..1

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
        let n = lags + 1; // lags + bias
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
            forget: 0.99,
            warmup: 12,
            history: VecDeque::new(),
            pending: VecDeque::new(),
            w,
            p,
            trained: 0,
        }
    }

    fn features(&self) -> Vec<f64> {
        let mut x: Vec<f64> = self.history.iter().map(|r| r / RATE_SCALE).collect();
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
}

impl Learned {
    // Feed the latest rate reading; get back the forecast for `horizon` ticks ahead.
    pub fn forecast(&mut self, rate: f64) -> f64 {
        self.history.push_back(rate);
        if self.history.len() > self.lags {
            self.history.pop_front();
        }
        let avg = self.history.iter().sum::<f64>() / self.history.len() as f64;

        let mut forecast = avg; // fallback until the model has seen enough
        if self.history.len() == self.lags {
            let x = self.features();
            self.pending.push_back(x.clone());
            if self.pending.len() > self.horizon {
                let old = self.pending.pop_front().unwrap();
                self.train(&old, rate / RATE_SCALE); // label: the rate we see now
                self.trained += 1;
            }
            if self.trained >= self.warmup {
                let max_hist = self.history.iter().cloned().fold(0.0, f64::max);
                forecast = (self.predict(&x) * RATE_SCALE).clamp(0.0, 2.0 * max_hist);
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
        let forecast = self.forecast(s.arrival_rate);
        ((forecast * s.avg_service_secs / self.target_util).ceil() as usize).max(1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::f64::consts::PI;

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
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            ((seed >> 33) as f64 / (1u64 << 31) as f64 - 0.5) * 2.0 * 0.07
        };
        let rates: Vec<f64> = (0..600)
            .map(|k| {
                let t = k as f64 * 5.0;
                (40.0 + 25.0 * (2.0 * PI * t / 300.0).sin()) * (1.0 + noise())
            })
            .collect();
        let mut forecasts = Vec::new();
        for &r in &rates {
            forecasts.push(m.forecast(r));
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
            horizon, e_l / n, e_p / n, e_ma / n
        );
        assert!(e_l / n < e_p / n, "model should beat 'last value' on a wave");
    }
}