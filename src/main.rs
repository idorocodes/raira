use std::{
    cmp::Reverse,
    collections::{BinaryHeap, HashMap, VecDeque},
};

use rand::{RngExt, SeedableRng, rngs::StdRng};
use rand_distr::Exp;

use crate::workers::{Status, Worker};

mod workers;

pub struct Request {
    pub id: u64,
    pub arrival_time: u64,
}

#[derive(PartialEq, Eq, PartialOrd, Ord, Debug, Clone, Copy)]
pub enum Event {
    Arrival,
    Completion(u64), // worker id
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
        }
    }

    fn random_delay(&mut self, rate: f64) -> u64 {
        let exp = Exp::new(rate).expect("rate must be positive");
        let seconds: f64 = self.rng.sample(exp);
        (seconds * 1_000_000.0) as u64
    }

    fn schedule(&mut self, delay: u64, event: Event) {
        self.events.push(Reverse((self.current_time + delay, event)));
    }

    fn run(&mut self, end_time: u64) {
        while let Some(Reverse((time, event))) = self.events.pop() {
            if time > end_time {
                break;
            }
            self.current_time = time;

            match event {
                Event::Arrival => self.handle_arrival(),
                Event::Completion(id) => self.handle_completion(id),
            }
        }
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
        worker.status = Status::Idle;

        if let Some(next) = self.waiting_request.pop_front() {
            self.start_service(worker_id, next);
        }
    }
}

fn run_case(num_workers: u64, arrival: f64, service: f64, capacity: usize) {
    let mut sim = Simulator::new(42, arrival, service, capacity, num_workers);
    let delay = sim.random_delay(arrival);
    sim.schedule(delay, Event::Arrival);
    sim.run(2_000_000_000); // 2,000 simulated seconds

    let rejected = sim.rejected as f64 / sim.arrived as f64 * 100.0;
    let average = sim.total_time as f64 / sim.completed as f64 / 1000.0;
    println!(
        "workers={num_workers} arrival={arrival} service={service}/worker cap={capacity}: \
         arrived={} rejected={rejected:.2}% avg={average:.1} ms",
        sim.arrived
    );
}

fn main() {
    run_case(1, 40.0, 50.0, 12); // theory: 1.45%, 82.3 ms
    run_case(2, 40.0, 50.0, 12);
}