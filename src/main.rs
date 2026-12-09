use std::{
    cmp::Reverse,
    collections::{BinaryHeap, VecDeque},
};

use rand::{RngExt, SeedableRng, rngs::StdRng};
use rand_distr::Exp;

struct Request {
    id: u64,
    arrival_time: u64,
}

#[derive(PartialEq, Eq, PartialOrd, Ord, Debug, Clone, Copy)]
enum Event {
    Arrival,
    Completion,
}

struct Simulator {
    current_time: u64,
    waiting_request: VecDeque<Request>,
    request_being_served: Option<Request>,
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
    fn new(seed: u64, arrival_rate: f64, service_rate: f64, capacity: usize) -> Simulator {
        Simulator {
            current_time: 0,
            waiting_request: VecDeque::new(),
            request_being_served: None,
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

    // Random gap in microseconds, averaging 1/rate seconds.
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
                Event::Completion => self.handle_completion(),
            }
        }
    }

    // Put a request at the counter and book when it will finish.
    fn start_service(&mut self, request: Request) {
        self.request_being_served = Some(request);
        let rate = self.service_rate;
        let delay = self.random_delay(rate);
        self.schedule(delay, Event::Completion);
    }

    fn handle_arrival(&mut self) {
        // Each arrival books the next one.
        let rate = self.arrival_rate;
        let delay = self.random_delay(rate);
        self.schedule(delay, Event::Arrival);

        self.arrived += 1;
        let request = Request {
            id: self.next_id,
            arrival_time: self.current_time,
        };
        self.next_id += 1;

        if self.request_being_served.is_none() {
            self.start_service(request);
        } else if self.waiting_request.len() + 1 < self.capacity {
            self.waiting_request.push_back(request);
        } else {
            self.rejected += 1;
        }
    }

    fn handle_completion(&mut self) {
        if let Some(done) = self.request_being_served.take() {
            self.total_time += self.current_time - done.arrival_time;
            self.completed += 1;
        }

        if let Some(next) = self.waiting_request.pop_front() {
            self.start_service(next);
        }
    }
}

fn main() {
    let mut simulator = Simulator::new(42, 40.0, 50.0, 12);

    let rate = simulator.arrival_rate;
    let delay = simulator.random_delay(rate);
    simulator.schedule(delay, Event::Arrival);

    simulator.run(2_000_000_000); 

    let rejected = simulator.rejected as f64 / simulator.arrived as f64 * 100.0;
    let average = simulator.total_time as f64 / simulator.completed as f64 / 1000.0;

    println!("arrived:   {}", simulator.arrived);
    println!("completed: {}", simulator.completed);
    println!("rejected:  {rejected:.2}%   (theory 1.45%)");
    println!("avg time:  {average:.1} ms (theory 82.3 ms)");
}