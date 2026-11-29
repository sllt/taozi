use taozi::prelude::*;

#[derive(WireSchema)]
enum BadIsize {
    Delta(isize),
}

fn main() {}
