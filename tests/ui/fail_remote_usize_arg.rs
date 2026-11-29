use taozi::prelude::*;

#[derive(Actor)]
struct RemoteActor;

#[messages(remote)]
impl RemoteActor {
    pub fn bad_remote(&mut self, n: usize) -> u64 {
        n as u64
    }
}

fn main() {}
