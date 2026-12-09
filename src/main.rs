use std::{
    cmp::Reverse,
    collections::{BinaryHeap, HashMap, VecDeque},
};

use rand::{RngExt, SeedableRng, rngs::StdRng};
use rand_distr::Exp;

use crate::workers::{Status, Worker};

mod workers;

const STARTUP_DELAY: u64 = 5_000_000; // 5 seconds in microseconds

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
    // Test hook: change the number of workers at a chosen time.
    SetWorkers(usize),
}

pub struct Simulator {
    current_time: u64,
    waiting_request: VecDeque<Request>,
    workers: HashMap<u64, Worker>,
    total_time: u64,
    events: BinaryHeap<Reverse<(u64, Event)>>,
    next_id: u64,
    arrival_rate: f64,
    service_rate: f64,
    capacity: usize,
    rng: StdRng,
    arrived: u64,
    rejected: u64,
    completed: u64,
    worker_micros: u64, // cost: sum of active workers x time
}

impl Simulator {
    fn new(
        seed: u64,
        arrival_rate: f64,
        service_rate: f64,
        capacity: usize,
        num_workers: u64,
    ) -> Simulator {
        let mut workers = HashMap::new();
        for id in 0..num_workers {
            workers.insert(id, Worker::new());
        }
        Simulator {
            current_time: 0,
            waiting_request: VecDeque::new(),
            workers,
            total_time: 0,
            events: BinaryHeap::new(),
            next_id: 0,
            arrival_rate,
            service_rate,
            capacity,
            rng: StdRng::seed_from_u64(seed),
            arrived: 0,
            rejected: 0,
            completed: 0,
            worker_micros: 0,
        }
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

    fn run(&mut self, end_time: u64) {
        while let Some(Reverse((time, event))) = self.events.pop() {
            if time > end_time {
                break;
            }
            // Pay for the workers that existed during the gap we just skipped.
            self.worker_micros += self.active_count() as u64 * (time - self.current_time);
            self.current_time = time;

            match event {
                Event::Arrival => self.handle_arrival(),
                Event::Completion(id) => self.handle_completion(id),
                Event::WorkerReady(id) => self.handle_worker_ready(id),
                Event::SetWorkers(target) => self.set_workers(target),
            }
        }
        // Pay for the final stretch up to end_time.
        self.worker_micros += self.active_count() as u64 * (end_time - self.current_time);
        self.current_time = end_time;
    }

    // Workers we are paying for: starting, idle, busy or draining.
    fn active_count(&self) -> usize {
        self.workers
            .values()
            .filter(|w| w.status != Status::Off)
            .count()
    }

    // Workers that count toward the target (draining ones are on their way out).
    fn target_count(&self) -> usize {
        self.workers
            .values()
            .filter(|w| matches!(w.status, Status::Starting | Status::Idle | Status::Busy))
            .count()
    }

    // Lowest-id idle worker, so runs are repeatable
    // (HashMap iteration order is random).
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
        // Compute the id once, BEFORE inserting.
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

    // The one method a scaler will call.
    pub fn set_workers(&mut self, target: usize) {
        while self.target_count() < target {
            self.add_worker();
        }
        while self.target_count() > target {
            // Cheapest to remove first: starting, then idle, then busy.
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

    fn start_service(&mut self, worker_id: u64, request: Request) {
        // Compute the delay first, so we don't borrow the worker and self at once.
        let rate = self.service_rate;
        let delay = self.random_delay(rate);

        let worker = self.workers.get_mut(&worker_id).expect("unknown worker");
        worker.status = Status::Busy;
        worker.current = Some(request);

        self.schedule(delay, Event::Completion(worker_id));
    }

    fn handle_worker_ready(&mut self, id: u64) {
        let worker = self.workers.get_mut(&id).expect("unknown worker");
        // Ignore stale events (worker was removed while starting).
        if worker.status != Status::Starting {
            return;
        }
        worker.status = Status::Idle;

        if let Some(next) = self.waiting_request.pop_front() {
            self.start_service(id, next);
        }
    }

    fn handle_arrival(&mut self) {
        let rate = self.arrival_rate;
        let delay = self.random_delay(rate);
        self.schedule(delay, Event::Arrival);

        self.arrived += 1;
        let request = Request {
            id: self.next_id,
            arrival_time: self.current_time,
        };
        self.next_id += 1;

        if let Some(worker_id) = self.find_idle_worker() {
            self.start_service(worker_id, request);
        } else if self.busy_count() + self.waiting_request.len() < self.capacity {
            self.waiting_request.push_back(request);
        } else {
            self.rejected += 1;
        }
    }

    fn handle_completion(&mut self, worker_id: u64) {
        let worker = self.workers.get_mut(&worker_id).expect("unknown worker");
        if let Some(done) = worker.current.take() {
            self.total_time += self.current_time - done.arrival_time;
            self.completed += 1;
        }

        if worker.status == Status::Draining {
            worker.status = Status::Off; // leaves; takes nothing from the queue
        } else {
            worker.status = Status::Idle;
            if let Some(next) = self.waiting_request.pop_front() {
                self.start_service(worker_id, next);
            }
        }
    }

    // Every request must be somewhere: done, rejected, waiting or being served.
    fn check_invariant(&self) {
        let in_service = self
            .workers
            .values()
            .filter(|w| w.current.is_some())
            .count() as u64;
        let waiting = self.waiting_request.len() as u64;
        assert_eq!(
            self.arrived,
            self.completed + self.rejected + waiting + in_service,
            "a request went missing"
        );
    }
}

const SEC: u64 = 1_000_000;

fn run_case(label: &str, start_workers: u64, changes: &[(u64, usize)], end_sec: u64) {
    let mut sim = Simulator::new(42, 40.0, 50.0, 12, start_workers);
    let delay = sim.random_delay(40.0);
    sim.schedule(delay, Event::Arrival);
    for &(at_sec, target) in changes {
        sim.schedule(at_sec * SEC, Event::SetWorkers(target));
    }
    sim.run(end_sec * SEC);
    sim.check_invariant();

    let rejected = sim.rejected as f64 / sim.arrived as f64 * 100.0;
    let average = sim.total_time as f64 / sim.completed as f64 / 1000.0;
    let cost = sim.worker_micros as f64 / 1e6;
    println!(
        "{label:<28} arrived={:<6} rejected={rejected:>5.2}% avg={average:>6.1} ms cost={cost:>7.1} worker-s",
        sim.arrived
    );
}

fn main() {
    // Sanity: should match the earlier results.
    run_case("1 worker, 2000 s", 1, &[], 2000);
    run_case("2 workers, 2000 s", 2, &[], 2000);

    // Scaling test: 1 -> 2 at t=100, back to 1 at t=200.
    run_case("1 worker only, 300 s", 1, &[], 300);
    run_case("1->2 at 100, 2->1 at 200", 1, &[(100, 2), (200, 1)], 300);
    run_case("2 workers only, 300 s", 2, &[], 300);
}