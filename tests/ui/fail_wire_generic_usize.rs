use taozi::prelude::*;

#[derive(WireSchema)]
struct BadGenericWire<T> {
    ok: T,
    bad: usize,
}

fn main() {}
