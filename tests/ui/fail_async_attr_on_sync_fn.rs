use taozi::prelude::*;

#[derive(Actor)]
struct BadAsyncActor;

#[messages]
impl BadAsyncActor {
    #[message(async)]
    pub fn not_async(&mut self) -> u64 {
        1
    }
}

fn main() {}
