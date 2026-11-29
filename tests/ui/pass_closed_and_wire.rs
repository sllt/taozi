use std::cell::RefCell;
use std::rc::Rc;
use taozi::prelude::*;

#[derive(Debug, WireSchema)]
struct ValidFixedStruct {
    id: u64,
    tags: Vec<String>,
    opt: Option<i32>,
}

#[derive(Actor)]
#[actor(closed)]
struct LocalClosedActor {
    items: Rc<RefCell<Vec<u64>>>,
}

#[messages(closed, remote)]
impl LocalClosedActor {
    pub fn push(&mut self, v: u64) -> u64 {
        self.items.borrow_mut().push(v);
        self.items.borrow().len() as u64
    }

    #[message(local_only)]
    pub fn raw_len(&self) -> usize {
        self.items.borrow().len()
    }
}

fn main() {
    let _ = ValidFixedStruct {
        id: 1,
        tags: vec![],
        opt: Some(2),
    };
    let _ = Push { v: 1 };
    let _ = RawLen;
}
