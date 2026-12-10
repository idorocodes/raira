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
pub struct Threshold {
    pub high: f64,
    pub low: f64,
}

impl Scaler for Threshold {
    fn name(&self) -> String {
        "Threshold".to_string()
    }
    fn desired_workers(&mut self, s: &Stats) -> usize {
        let n = s.target_workers;
        if s.utilization > self.high || s.queue_len > 0 {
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