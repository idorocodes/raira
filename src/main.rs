use std::{
    cmp::Reverse,
    collections::{BinaryHeap, HashMap, VecDeque},
};

use rand::{RngExt, SeedableRng, rngs::StdRng};
use rand_distr::Exp;

use crate::scalers::{Fixed, MovingAverage, Scaler, Stats, Threshold};
use crate::traffic::Scenario;
use crate::workers::{Status, Worker};

mod scalers;
mod traffic;
mod workers;

const SEC: u64 = 1_000_000; // microseconds per second
const STARTUP_DELAY: u64 = 5 * SEC;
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
        self.schedule(STARTUP_DELAY, Event::WorkerReady(id));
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

struct Outcome {
    miss: f64,
    rejected: f64,
    late: f64,
    p99_ms: f64,
    cost: f64,
}

fn run_one(seed: u64, scenario: Scenario, scaler: Box<dyn Scaler>, end_sec: u64) -> Outcome {
    let start = scaler.initial_workers() as u64;
    let mut sim = Simulator::new(seed, scenario, 50.0, 100, start, scaler);
    sim.start();
    sim.run(end_sec * SEC);
    sim.check_invariant();

    let rejected = sim.rejected_early + sim.rejected_full;
    let decided = (sim.on_time + sim.late + rejected) as f64;
    let pct = |x: u64| x as f64 / decided * 100.0;
    Outcome {
        miss: pct(sim.late + rejected),
        rejected: pct(rejected),
        late: pct(sim.late),
        p99_ms: sim.p99_ms(),
        cost: sim.worker_micros as f64 / 1e6,
    }
}

const SEEDS: u64 = 5;

fn main() {
    let makers: Vec<Box<dyn Fn() -> Box<dyn Scaler>>> = vec![
        Box::new(|| Box::new(Fixed(1))),
        Box::new(|| Box::new(Fixed(2))),
        Box::new(|| Box::new(Fixed(3))),
        Box::new(|| Box::new(Threshold { high: 0.7, low: 0.3 })),
        Box::new(|| Box::new(MovingAverage::new(6, 0.7))),
    ];

    for scenario in [
        Scenario::Steady,
        Scenario::Wave,
        Scenario::Spike,
        Scenario::SlowProvider,
    ] {
        for make in &makers {
            let name = make().name();
            let outs: Vec<Outcome> = (1..=SEEDS)
                .map(|seed| run_one(seed, scenario, make(), 600))
                .collect();
            let n = SEEDS as f64;
            let avg = |f: fn(&Outcome) -> f64| outs.iter().map(f).sum::<f64>() / n;
            println!(
                "{:<13} {name:<10} miss={:>6.2}% (rejected {:>6.2}%, late {:>6.2}%)  p99={:>7.1} ms  cost={:>6.0}",
                format!("{scenario:?}"),
                avg(|o| o.miss),
                avg(|o| o.rejected),
                avg(|o| o.late),
                avg(|o| o.p99_ms),
                avg(|o| o.cost),
            );
        }
        println!();
    }
}