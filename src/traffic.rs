use std::f64::consts::PI;

#[derive(Clone, Copy, Debug)]
pub enum Scenario {
    Steady,
    Wave,
    Spike,
    SlowProvider,
    Recurring, // a 20 s rush every 2 minutes
    BigRush,   // 350/s for 30 s every 5 minutes, 20/s otherwise
    BigSpike,  // the same rush, but only once (unpredictable)
}

impl Scenario {
    // Requests per second at time t (seconds).
    pub fn arrival_rate(&self, t: f64) -> f64 {
        match self {
            Scenario::Steady => 40.0,
            Scenario::Wave => 40.0 + 25.0 * (2.0 * PI * t / 300.0).sin(),
            Scenario::Spike => {
                if t >= 200.0 && t < 230.0 {
                    120.0
                } else {
                    30.0
                }
            }
            Scenario::SlowProvider => 40.0,
            Scenario::Recurring => {
                let phase = t % 120.0;
                if phase >= 60.0 && phase < 80.0 {
                    110.0
                } else {
                    30.0
                }
            }
            Scenario::BigRush => {
                let phase = t % 300.0;
                if phase >= 200.0 && phase < 230.0 {
                    350.0
                } else {
                    20.0
                }
            }
            Scenario::BigSpike => {
                if t >= 200.0 && t < 230.0 {
                    350.0
                } else {
                    20.0
                }
            }
        }
    }

    // Per-worker service rate at time t (seconds).
    pub fn service_rate(&self, t: f64, base: f64) -> f64 {
        match self {
            Scenario::SlowProvider => {
                if t >= 200.0 && t < 300.0 {
                    base * 0.3
                } else {
                    base
                }
            }
            _ => base,
        }
    }

    // Highest value arrival_rate can ever return (needed for thinning).
    pub fn max_arrival_rate(&self) -> f64 {
        match self {
            Scenario::Steady => 40.0,
            Scenario::Wave => 65.0,
            Scenario::Spike => 120.0,
            Scenario::SlowProvider => 40.0,
            Scenario::Recurring => 110.0,
            Scenario::BigRush | Scenario::BigSpike => 350.0,
        }
    }
}