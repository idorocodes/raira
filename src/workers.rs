use crate::Request;

pub struct Worker {
    pub status: Status,
    pub current: Option<Request>,
    pub busy_since: u64, // when the current request started service
}

impl Worker {
    pub fn new() -> Worker {
        Worker {
            status: Status::Idle,
            current: None,
            busy_since: 0,
        }
    }
}

#[derive(PartialEq, Eq, PartialOrd, Ord, Debug, Clone, Copy)]
pub enum Status {
    Starting,
    Idle,
    Busy,
    Draining,
    Off,
}