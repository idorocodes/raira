use std::{
    cmp::Reverse,
    collections::{BinaryHeap, HashMap, VecDeque},
};

use rand::{RngExt, SeedableRng, rngs::StdRng};
use rand_distr::Exp;

use crate::scalers::{
    Fixed, Holt, HoltWinters, Learned, MovingAverage, Scaler, SeasonalNaive, Stats, Threshold,
};
use crate::traffic::Scenario;
use crate::workers::{Status, Worker};

mod scalers;
mod traffic;
mod workers;

const SEC: u64 = 1_000_000; // microseconds per second
const DEADLINE: u64 = SEC; // a payment must finish within 1 second
const CONTROL_INTERVAL: u64 = 5 * SEC; // how often the scaler decides
const MIN_WORKERS: usize = 1;
const MAX_WORKERS: usize = 10;
const DOWN_PATIENCE: u32 = 3; // calm ticks needed before removing a worker

#[derive(Clone, Copy)]
pub struct Request {
    pub id: u64,
    pub arrival_time: u64,
}

#[derive(PartialEq, Eq, PartialOrd, Ord, Debug, Clone, Copy)]
pub enum Event {
    Arrival,
    Completion(u64), // worker id
    WorkerReady(u64),
    SetWorkers(usize), // test hook
    ControlTick,
}

pub struct Simulator {
    current_time: u64,
    waiting_request: VecDeque<Request>,
    workers: HashMap<u64, Worker>,
    events: BinaryHeap<Reverse<(u64, Event)>>,
    next_id: u64,
    scenario: Scenario,
    base_service_rate: f64,
    capacity: usize,
    deadline: u64,
    startup_delay: u64,
    rng: StdRng,
    avg_service: f64, // running average service time, microseconds
    latencies: Vec<u64>,
    arrived: u64,
    on_time: u64,
    late: u64,
    rejected_early: u64,
    rejected_full: u64,
    worker_micros: u64, // cost: sum of active workers x time
    busy_micros: u64,   // sum of busy workers x time
    scaler: Option<Box<dyn Scaler>>,
    low_ticks: u32,
    tick_arrived: u64,
    tick_busy: u64,
    tick_cost: u64,
}

impl Simulator {
    fn new(
        seed: u64,
        scenario: Scenario,
        base_service_rate: f64,
        capacity: usize,
        num_workers: u64,
        scaler: Box<dyn Scaler>,
        startup_delay: u64,
    ) -> Simulator {
        let mut workers = HashMap::new();
        for id in 0..num_workers {
            workers.insert(id, Worker::new());
        }
        Simulator {
            current_time: 0,
            waiting_request: VecDeque::new(),
            workers,
            events: BinaryHeap::new(),
            next_id: 0,
            scenario,
            base_service_rate,
            capacity,
            deadline: DEADLINE,
            startup_delay,
            rng: StdRng::seed_from_u64(seed),
            avg_service: 1_000_000.0 / base_service_rate,
            latencies: Vec::new(),
            arrived: 0,
            on_time: 0,
            late: 0,
            rejected_early: 0,
            rejected_full: 0,
            worker_micros: 0,
            busy_micros: 0,
            scaler: Some(scaler),
            low_ticks: 0,
            tick_arrived: 0,
            tick_busy: 0,
            tick_cost: 0,
        }
    }

    fn now_secs(&self) -> f64 {
        self.current_time as f64 / 1_000_000.0
    }

    fn random_delay(&mut self, rate: f64) -> u64 {
        let exp = Exp::new(rate).expect("rate must be positive");
        let seconds: f64 = self.rng.sample(exp);
        (seconds * 1_000_000.0) as u64
    }

    fn schedule(&mut self, delay: u64, event: Event) {
        self.events
            .push(Reverse((self.current_time + delay, event)));
    }

    fn start(&mut self) {
        let max = self.scenario.max_arrival_rate();
        let delay = self.random_delay(max);
        self.schedule(delay, Event::Arrival);
        self.schedule(CONTROL_INTERVAL, Event::ControlTick);
    }

    fn run(&mut self, end_time: u64) {
        while let Some(Reverse((time, event))) = self.events.pop() {
            if time > end_time {
                break;
            }
            let dt = time - self.current_time;
            self.worker_micros += self.active_count() as u64 * dt;
            self.busy_micros += self.busy_count() as u64 * dt;
            self.current_time = time;

            match event {
                Event::Arrival => self.handle_arrival(),
                Event::Completion(id) => self.handle_completion(id),
                Event::WorkerReady(id) => self.handle_worker_ready(id),
                Event::SetWorkers(target) => self.set_workers(target),
                Event::ControlTick => self.handle_control_tick(),
            }
        }
        let dt = end_time - self.current_time;
        self.worker_micros += self.active_count() as u64 * dt;
        self.busy_micros += self.busy_count() as u64 * dt;
        self.current_time = end_time;
    }

    fn active_count(&self) -> usize {
        self.workers
            .values()
            .filter(|w| w.status != Status::Off)
            .count()
    }

    fn target_count(&self) -> usize {
        self.workers
            .values()
            .filter(|w| matches!(w.status, Status::Starting | Status::Idle | Status::Busy))
            .count()
    }

    // Workers that can take requests right now.
    fn serving_count(&self) -> usize {
        self.workers
            .values()
            .filter(|w| matches!(w.status, Status::Idle | Status::Busy))
            .count()
    }

    fn find_idle_worker(&self) -> Option<u64> {
        self.workers
            .iter()
            .filter(|(_, w)| w.status == Status::Idle)
            .map(|(id, _)| *id)
            .min()
    }

    fn add_worker(&mut self) -> u64 {
        let off_id = self
            .workers
            .iter()
            .filter(|(_, w)| w.status == Status::Off)
            .map(|(id, _)| *id)
            .min();
        let id = off_id.unwrap_or(self.workers.len() as u64);

        let mut worker = Worker::new();
        worker.status = Status::Starting;
        self.workers.insert(id, worker);
        let delay = self.startup_delay;
        self.schedule(delay, Event::WorkerReady(id));
        id
    }

    pub fn remove_worker(&mut self, id: u64) {
        let worker = self.workers.get_mut(&id).expect("unknown worker");
        match worker.status {
            Status::Idle | Status::Starting => worker.status = Status::Off,
            Status::Busy => worker.status = Status::Draining,
            Status::Draining | Status::Off => {}
        }
    }

    pub fn set_workers(&mut self, target: usize) {
        while self.target_count() < target {
            self.add_worker();
        }
        while self.target_count() > target {
            let pick = |status: Status, sim: &Simulator| {
                sim.workers
                    .iter()
                    .filter(|(_, w)| w.status == status)
                    .map(|(id, _)| *id)
                    .max()
            };
            let victim = pick(Status::Starting, self)
                .or_else(|| pick(Status::Idle, self))
                .or_else(|| pick(Status::Busy, self))
                .expect("target_count > 0 so a worker exists");
            self.remove_worker(victim);
        }
    }

    fn busy_count(&self) -> usize {
        self.workers
            .values()
            .filter(|w| w.status == Status::Busy)
            .count()
    }

    // How long would a new request take if it joined the queue now?
    // Uses only what a real system could measure: queue length and the
    // running average service time. None = nobody can serve it.
    fn estimated_latency(&self) -> Option<u64> {
        let serving = self.serving_count();
        if serving == 0 {
            return None;
        }
        let wait = (self.waiting_request.len() as f64 + 1.0) * self.avg_service / serving as f64;
        Some((wait + self.avg_service) as u64)
    }

    fn start_service(&mut self, worker_id: u64, request: Request) {
        let t = self.now_secs();
        let rate = self.scenario.service_rate(t, self.base_service_rate);
        let delay = self.random_delay(rate);

        let now = self.current_time;
        let worker = self.workers.get_mut(&worker_id).expect("unknown worker");
        worker.status = Status::Busy;
        worker.current = Some(request);
        worker.busy_since = now;

        self.schedule(delay, Event::Completion(worker_id));
    }

    fn handle_worker_ready(&mut self, id: u64) {
        let worker = self.workers.get_mut(&id).expect("unknown worker");
        if worker.status != Status::Starting {
            return; // stale event: worker was removed while starting
        }
        worker.status = Status::Idle;

        if let Some(next) = self.waiting_request.pop_front() {
            self.start_service(id, next);
        }
    }

    fn handle_arrival(&mut self) {
        let t = self.now_secs();
        let max = self.scenario.max_arrival_rate();

        // Always book the next candidate arrival at the max rate...
        let delay = self.random_delay(max);
        self.schedule(delay, Event::Arrival);

        // ...then thin: keep this one with probability rate(t) / max.
        let keep = self.scenario.arrival_rate(t) / max;
        if self.rng.random::<f64>() > keep {
            return;
        }

        self.arrived += 1;
        let request = Request {
            id: self.next_id,
            arrival_time: self.current_time,
        };
        self.next_id += 1;

        if let Some(worker_id) = self.find_idle_worker() {
            self.start_service(worker_id, request);
            return;
        }
        // Reject early if it can't realistically meet the deadline.
        match self.estimated_latency() {
            Some(est) if est <= self.deadline => {}
            _ => {
                self.rejected_early += 1;
                return;
            }
        }
        if self.busy_count() + self.waiting_request.len() < self.capacity {
            self.waiting_request.push_back(request);
        } else {
            self.rejected_full += 1;
        }
    }

    fn handle_completion(&mut self, worker_id: u64) {
        let worker = self.workers.get_mut(&worker_id).expect("unknown worker");
        if let Some(done) = worker.current.take() {
            let latency = self.current_time - done.arrival_time;
            let service = self.current_time - worker.busy_since;
            self.avg_service = 0.98 * self.avg_service + 0.02 * service as f64;
            self.latencies.push(latency);
            if latency <= self.deadline {
                self.on_time += 1;
            } else {
                self.late += 1;
            }
        }

        if worker.status == Status::Draining {
            worker.status = Status::Off;
        } else {
            worker.status = Status::Idle;
            if let Some(next) = self.waiting_request.pop_front() {
                self.start_service(worker_id, next);
            }
        }
    }

    // Every CONTROL_INTERVAL: show the scaler the stats, apply the guard, resize.
    fn handle_control_tick(&mut self) {
        let d_arrived = self.arrived - self.tick_arrived;
        let d_busy = self.busy_micros - self.tick_busy;
        let d_cost = self.worker_micros - self.tick_cost;
        self.tick_arrived = self.arrived;
        self.tick_busy = self.busy_micros;
        self.tick_cost = self.worker_micros;

        let stats = Stats {
            now_secs: self.now_secs(),
            arrival_rate: d_arrived as f64 / (CONTROL_INTERVAL as f64 / 1e6),
            queue_len: self.waiting_request.len(),
            target_workers: self.target_count(),
            utilization: if d_cost > 0 {
                d_busy as f64 / d_cost as f64
            } else {
                0.0
            },
            avg_service_secs: self.avg_service / 1e6,
        };

        let mut scaler = self.scaler.take().expect("scaler missing");
        let wanted = scaler.desired_workers(&stats);
        self.scaler = Some(scaler);

        // Guard: stay inside limits; scale up at once, down slowly.
        let wanted = wanted.clamp(MIN_WORKERS, MAX_WORKERS);
        let current = stats.target_workers;
        let new_target = if wanted < current {
            self.low_ticks += 1;
            if self.low_ticks >= DOWN_PATIENCE {
                self.low_ticks = 0;
                current - 1
            } else {
                current
            }
        } else {
            self.low_ticks = 0;
            wanted
        };
        self.set_workers(new_target);

        self.schedule(CONTROL_INTERVAL, Event::ControlTick);
    }

    fn check_invariant(&self) {
        let in_service = self
            .workers
            .values()
            .filter(|w| w.current.is_some())
            .count() as u64;
        let waiting = self.waiting_request.len() as u64;
        assert_eq!(
            self.arrived,
            self.on_time
                + self.late
                + self.rejected_early
                + self.rejected_full
                + waiting
                + in_service,
            "a request went missing"
        );
    }

    fn p99_ms(&self) -> f64 {
        if self.latencies.is_empty() {
            return 0.0;
        }
        let mut v = self.latencies.clone();
        v.sort_unstable();
        let idx = ((v.len() as f64) * 0.99) as usize;
        v[idx.min(v.len() - 1)] as f64 / 1000.0
    }
}

#[derive(Clone)]
struct Outcome {
    miss: f64,
    p99_ms: f64,
    cost: f64,
}

fn run_one(
    seed: u64,
    scenario: Scenario,
    scaler: Box<dyn Scaler>,
    end_sec: u64,
    startup: u64,
) -> Outcome {
    let start = scaler.initial_workers() as u64;
    let mut sim = Simulator::new(seed, scenario, 50.0, 100, start, scaler, startup);
    sim.start();
    sim.run(end_sec * SEC);
    sim.check_invariant();

    let rejected = sim.rejected_early + sim.rejected_full;
    let decided = (sim.on_time + sim.late + rejected) as f64;
    Outcome {
        miss: (sim.late + rejected) as f64 / decided * 100.0,
        p99_ms: sim.p99_ms(),
        cost: sim.worker_micros as f64 / 1e6,
    }
}

// ---------------------------------------------------------------------------
// Tuning and evaluation
// ---------------------------------------------------------------------------
type Maker = Box<dyn Fn() -> Box<dyn Scaler> + Send + Sync>;

struct Candidate {
    label: String,
    make: Maker,
}

fn cand(label: String, make: Maker) -> Candidate {
    Candidate { label, make }
}

struct Setup {
    scenario: Scenario,
    end_sec: u64,
    startup: u64, // microseconds
}

fn run_seeds(setup: &Setup, c: &Candidate, seeds: &[u64]) -> Vec<Outcome> {
    seeds
        .iter()
        .map(|&s| run_one(s, setup.scenario, (c.make)(), setup.end_sec, setup.startup))
        .collect()
}

fn mean(v: &[f64]) -> f64 {
    v.iter().sum::<f64>() / v.len() as f64
}

fn ci95(v: &[f64]) -> f64 {
    let m = mean(v);
    let var = v.iter().map(|x| (x - m).powi(2)).sum::<f64>() / (v.len() as f64 - 1.0);
    1.96 * var.sqrt() / (v.len() as f64).sqrt()
}

const SLO_MISS: f64 = 1.0; // target: at most 1% of payments miss the deadline

// Score every candidate on the practice seeds, in parallel: (mean miss %, mean cost).
fn score_all(cands: &[Candidate], setup: &Setup, seeds: &[u64]) -> Vec<(f64, f64)> {
    let threads = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    let chunk = ((cands.len() + threads - 1) / threads).max(1);
    let mut out = vec![(0.0, 0.0); cands.len()];
    std::thread::scope(|scope| {
        for (cs, os) in cands.chunks(chunk).zip(out.chunks_mut(chunk)) {
            scope.spawn(move || {
                for (c, o) in cs.iter().zip(os.iter_mut()) {
                    let outs = run_seeds(setup, c, seeds);
                    let miss = mean(&outs.iter().map(|x| x.miss).collect::<Vec<_>>());
                    let cost = mean(&outs.iter().map(|x| x.cost).collect::<Vec<_>>());
                    *o = (miss, cost);
                }
            });
        }
    });
    out
}

// Rule: the cheapest option that meets the target on the practice seeds;
// if none does, the one with the fewest misses.
fn select_index(scores: &[(f64, f64)]) -> usize {
    let feasible: Vec<usize> = (0..scores.len())
        .filter(|&i| scores[i].0 <= SLO_MISS)
        .collect();
    if feasible.is_empty() {
        (0..scores.len())
            .min_by(|&a, &b| scores[a].0.partial_cmp(&scores[b].0).unwrap())
            .unwrap()
    } else {
        *feasible
            .iter()
            .min_by(|&&a, &&b| scores[a].1.partial_cmp(&scores[b].1).unwrap())
            .unwrap()
    }
}

// Search grids. Horizons and cooldowns scale with the startup delay, so every
// method gets a fair chance to cover it. "Learned" is always last.
fn families(startup_secs: u64) -> Vec<(&'static str, Vec<Candidate>)> {
    let ticks = ((startup_secs * SEC) / CONTROL_INTERVAL).max(1) as usize;
    let utils = [0.6, 0.7, 0.8];

    let mut horizons = vec![1usize, 2, 3, (ticks / 2).max(1), ticks];
    horizons.sort();
    horizons.dedup();

    let mut fixed = Vec::new();
    for n in 1..=10usize {
        fixed.push(cand(format!("n={n}"), Box::new(move || Box::new(Fixed(n)))));
    }

    let mut cooldowns = vec![0u32, (ticks as u32 / 2).max(1), ticks as u32];
    cooldowns.sort();
    cooldowns.dedup();
    let mut threshold = Vec::new();
    for &high in &[0.5, 0.6, 0.7, 0.8] {
        for &low in &[0.2, 0.3, 0.4] {
            for &cd in &cooldowns {
                threshold.push(cand(
                    format!("high={high} low={low} cd={cd}"),
                    Box::new(move || Box::new(Threshold::new(high, low, cd))),
                ));
            }
        }
    }

    let mut moving = Vec::new();
    for &win in &[1usize, 2, 3, 6, 12] {
        for &util in &utils {
            moving.push(cand(
                format!("window={win} util={util}"),
                Box::new(move || Box::new(MovingAverage::new(win, util))),
            ));
        }
    }

    let periods = [12usize, 24, 60]; // ticks; includes the true periods of our traffic

    let mut seasonal = Vec::new();
    for &p in &periods {
        for &h in &horizons {
            for &util in &utils {
                seasonal.push(cand(
                    format!("period={p} horizon={h} util={util}"),
                    Box::new(move || Box::new(SeasonalNaive::new(p, h, util))),
                ));
            }
        }
    }

    let mut holt = Vec::new();
    for &alpha in &[0.3, 0.6] {
        for &beta in &[0.1, 0.3] {
            for &h in &horizons {
                for &util in &utils {
                    holt.push(cand(
                        format!("a={alpha} b={beta} horizon={h} util={util}"),
                        Box::new(move || Box::new(Holt::new(alpha, beta, h, util))),
                    ));
                }
            }
        }
    }

    let mut hw = Vec::new();
    for &alpha in &[0.3, 0.6] {
        for &gamma in &[0.2, 0.5] {
            for &p in &periods {
                for &h in &horizons {
                    for &util in &utils {
                        hw.push(cand(
                            format!("a={alpha} g={gamma} period={p} horizon={h} util={util}"),
                            Box::new(move || Box::new(HoltWinters::new(alpha, gamma, p, h, util))),
                        ));
                    }
                }
            }
        }
    }

    let mut learned = Vec::new();
    for &lags in &[3usize, 6, 12] {
        for &h in &horizons {
            for &util in &utils {
                learned.push(cand(
                    format!("lags={lags} horizon={h} util={util}"),
                    Box::new(move || Box::new(Learned::new(lags, h, util))),
                ));
            }
        }
    }

    vec![
        ("Fixed", fixed),
        ("Threshold", threshold),
        ("MovingAvg", moving),
        ("SeasonalNv", seasonal),
        ("Holt", holt),
        ("HoltWint", hw),
        ("Learned", learned),
    ]
}

struct FamilyResult {
    name: &'static str,
    label: String,
    train: (f64, f64),
    test: Vec<Outcome>,
}

struct Summary {
    label: String,
    startup: u64,
    rival: &'static str,
    rv_miss: f64,
    rv_cost: f64,
    ai_miss: f64,
    ai_cost: f64,
    dmiss: f64,
    dmiss_ci: f64,
    dcost: f64,
    dcost_ci: f64,
    cheaper: usize,
}

fn main() {
    let train: Vec<u64> = (1..=5).collect();
    let test: Vec<u64> = (101..=120).collect();
    let cases: [(&str, Scenario, u64); 4] = [
        ("Wave", Scenario::Wave, 1800),
        ("Recurring", Scenario::Recurring, 1200),
        ("BigRush", Scenario::BigRush, 1800),
        ("BigSpike", Scenario::BigSpike, 600),
    ];
    let startups = [5u64, 30, 60, 120];

    println!("FROZEN EXPERIMENT CONFIG");
    println!("  deadline 1 s | control tick 5 s | workers 1..10 | queue cap 100 | base service 50/s");
    println!("  practice seeds {train:?} | test seeds 101..=120");
    println!("  target: <= {SLO_MISS}% misses; pick cheapest meeting it, else fewest misses");
    println!("  best competitor = best non-Learned family, chosen on practice seeds only\n");

    let mut summary: Vec<Summary> = Vec::new();

    for (label, scenario, end_sec) in cases {
        for &startup in &startups {
            let setup = Setup {
                scenario,
                end_sec,
                startup: startup * SEC,
            };
            println!("=== {label} | workers take {startup} s to start ===");
            let mut results: Vec<FamilyResult> = Vec::new();

            for (family, cands) in families(startup) {
                let scores = score_all(&cands, &setup, &train);
                let i = select_index(&scores);
                let best = &cands[i];
                let outs = run_seeds(&setup, best, &test);
                let miss: Vec<f64> = outs.iter().map(|o| o.miss).collect();
                let cost: Vec<f64> = outs.iter().map(|o| o.cost).collect();
                println!(
                    "{family:<10} {:<46} miss={:>5.2}% +-{:<4.2}  cost={:>6.0} +-{:<4.0}",
                    best.label,
                    mean(&miss),
                    ci95(&miss),
                    mean(&cost),
                    ci95(&cost),
                );
                results.push(FamilyResult {
                    name: family,
                    label: best.label.clone(),
                    train: scores[i],
                    test: outs,
                });
            }

            let learned = results.pop().unwrap();
            let train_scores: Vec<(f64, f64)> = results.iter().map(|r| r.train).collect();
            let rival = &results[select_index(&train_scores)];

            let dmiss: Vec<f64> = learned
                .test
                .iter()
                .zip(&rival.test)
                .map(|(a, r)| a.miss - r.miss)
                .collect();
            let dcost: Vec<f64> = learned
                .test
                .iter()
                .zip(&rival.test)
                .map(|(a, r)| (a.cost - r.cost) / r.cost * 100.0)
                .collect();
            let cheaper = learned
                .test
                .iter()
                .zip(&rival.test)
                .filter(|(a, r)| a.cost < r.cost)
                .count();
            println!(
                "  best competitor = {} ({}); Learned ({}) minus it: misses {:+.2} pp +-{:.2} | cost {:+.1}% +-{:.1} | cheaper in {}/{} seeds\n",
                rival.name,
                rival.label,
                learned.label,
                mean(&dmiss),
                ci95(&dmiss),
                mean(&dcost),
                ci95(&dcost),
                cheaper,
                test.len()
            );
            summary.push(Summary {
                label: label.to_string(),
                startup,
                rival: rival.name,
                rv_miss: mean(&rival.test.iter().map(|o| o.miss).collect::<Vec<_>>()),
                rv_cost: mean(&rival.test.iter().map(|o| o.cost).collect::<Vec<_>>()),
                ai_miss: mean(&learned.test.iter().map(|o| o.miss).collect::<Vec<_>>()),
                ai_cost: mean(&learned.test.iter().map(|o| o.cost).collect::<Vec<_>>()),
                dmiss: mean(&dmiss),
                dmiss_ci: ci95(&dmiss),
                dcost: mean(&dcost),
                dcost_ci: ci95(&dcost),
                cheaper,
            });
        }
    }

    println!("================ SUMMARY: Learned vs best competitor (20 test seeds) ================");
    println!(
        "{:<10} {:>7} | {:<10} {:>16} | {:>16} | {:>17} | {:>17} | cheaper",
        "scenario", "startup", "competitor", "its miss/cost", "Learned m/c", "d misses (pp)", "d cost (%)"
    );
    for s in &summary {
        println!(
            "{:<10} {:>5} s | {:<10} {:>6.2}% / {:>6.0} | {:>6.2}% / {:>6.0} | {:>+7.2} +-{:<6.2} | {:>+7.1} +-{:<6.1} | {}/{}",
            s.label, s.startup, s.rival, s.rv_miss, s.rv_cost, s.ai_miss, s.ai_cost,
            s.dmiss, s.dmiss_ci, s.dcost, s.dcost_ci, s.cheaper, test.len()
        );
    }
}