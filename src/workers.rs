use crate::Request;

pub struct Worker {
    pub status: Status,
    pub current: Option<Request>,
}

impl Worker {
    pub fn new() -> Worker {
        Worker {
            status: Status::Idle,
            current: None,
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