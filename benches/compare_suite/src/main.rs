#![forbid(unsafe_code)]

//! Phase 4 (`P0.1`) Dual-Mode 12-Scenario Benchmark & Allocation/Memory Audit Suite.
//!
//! Compares:
//! - **Taozi Tier A (`Shared`)**: Closed monomorphic enum & Open 32B-SBO `DynEnvelope`
//! - **Taozi Tier B (`Pinned`)**: Same-core 0-atomic `local_queue` & Cross-core coalesced wakeup
//! - **Kameo `v0.22.2`**
//! - **Ractor `v0.16.6`**
//!
//! Run on Linux 4-core affinity (`taskset -c 0-3`):
//! ```sh
//! taskset -c 0-3 cargo +1.98.0 run --release
//! taskset -c 0-3 cargo +1.98.0 run --release -- --only s12-taozi
//! taskset -c 0-3 cargo +1.98.0 run --release -- --only s12-kameo
//! taskset -c 0-3 cargo +1.98.0 run --release -- --only s12-ractor
//! ```

use std::cell::Cell;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use tokio::sync::oneshot;

#[cfg(feature = "alloc-audit")]
#[global_allocator]
static GLOBAL: stats_alloc::StatsAlloc<std::alloc::System> = stats_alloc::StatsAlloc::system();

struct AllocProbe {
    #[cfg(feature = "alloc-audit")]
    region: stats_alloc::Region<'static, std::alloc::System>,
}

impl AllocProbe {
    #[inline]
    fn start() -> Self {
        Self {
            #[cfg(feature = "alloc-audit")]
            region: stats_alloc::Region::new(&GLOBAL),
        }
    }

    #[inline]
    fn format_per_op(&self, ops: u64) -> String {
        #[cfg(feature = "alloc-audit")]
        {
            let allocs = self.region.change().allocations as f64 / ops as f64;
            format!("alloc/op={allocs:.4}")
        }
        #[cfg(not(feature = "alloc-audit"))]
        {
            let _ = ops;
            String::from("alloc=native")
        }
    }
}

// ============================================================================
// Utilities: RSS, latency percentiles, formatting
// ============================================================================

fn read_vm_rss_kb() -> u64 {
    let Ok(text) = std::fs::read_to_string("/proc/self/status") else {
        return 0;
    };
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            let kb_str = rest.trim().trim_end_matches("kB").trim();
            if let Ok(kb) = kb_str.parse::<u64>() {
                return kb;
            }
        }
    }
    0
}

fn fmt_rate(ops: u64, dur: Duration) -> String {
    let secs = dur.as_secs_f64().max(1e-9);
    let mops = (ops as f64 / secs) / 1_000_000.0;
    if mops >= 1.0 {
        format!("{mops:>7.2} M/s")
    } else {
        let kops = (ops as f64 / secs) / 1_000.0;
        format!("{kops:>7.1} K/s")
    }
}

struct LatencyStats {
    p50_ns: u64,
    p99_ns: u64,
    p999_ns: u64,
}

fn compute_percentiles(samples: &mut [u64]) -> LatencyStats {
    if samples.is_empty() {
        return LatencyStats {
            p50_ns: 0,
            p99_ns: 0,
            p999_ns: 0,
        };
    }
    samples.sort_unstable();
    let n = samples.len();
    LatencyStats {
        p50_ns: samples[n / 2],
        p99_ns: samples[(n * 99) / 100],
        p999_ns: samples[(n * 999) / 1000],
    }
}

// ============================================================================
// Taozi actors (Closed monomorphic, Open DynEnvelope SBO, Pinned !Send)
// ============================================================================

mod taozi_actors {
    use std::cell::Cell;
    use std::rc::Rc;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use taozi::prelude::*;
    use tokio::sync::oneshot;

    // --- 1. Closed monomorphic counter actor (0 vtable, 0 heap alloc) ---
    #[derive(Actor)]
    #[actor(closed)]
    pub struct ClosedCounter {
        pub count: u64,
        pub target: u64,
        pub done: Option<oneshot::Sender<u64>>,
    }

    #[messages(closed)]
    impl ClosedCounter {
        pub fn tell_add(&mut self, v: u64) {
            self.count = self.count.wrapping_add(v);
            if self.target > 0 && self.count >= self.target {
                if let Some(tx) = self.done.take() {
                    let _ = tx.send(self.count);
                }
            }
        }

        pub fn ask_add(&mut self, v: u64) -> u64 {
            self.count = self.count.wrapping_add(v);
            self.count
        }
    }

    // --- 2. Open DynEnvelope (24B SBO) actor ---
    #[derive(Actor, Default)]
    pub struct OpenCounter {
        pub count: u64,
        pub target: u64,
        pub done: Option<oneshot::Sender<u64>>,
    }

    #[messages]
    impl OpenCounter {
        pub fn tell_open(&mut self, v: u64) {
            self.count = self.count.wrapping_add(v);
            if self.target > 0 && self.count >= self.target {
                if let Some(tx) = self.done.take() {
                    let _ = tx.send(self.count);
                }
            }
        }

        pub fn ask_open(&mut self, v: u64) -> u64 {
            self.count = self.count.wrapping_add(v);
            self.count
        }

        /// 24-byte `String` round-trip (fits completely inline inside 24B SBO!)
        pub fn ask_string(&mut self, s: String) -> String {
            s
        }
    }

    // --- 3. `!Send` Pinned Closed actor (holding `Rc<Cell<u64>>`, 0-atomic local path) ---
    #[derive(Actor)]
    #[actor(closed)]
    pub struct PinnedCounter {
        pub count: Rc<Cell<u64>>,
        pub target: u64,
        pub done: Option<oneshot::Sender<u64>>,
    }

    #[messages(closed)]
    impl PinnedCounter {
        pub fn p_tell(&mut self, v: u64) {
            let next = self.count.get().wrapping_add(v);
            self.count.set(next);
            if self.target > 0 && next >= self.target {
                if let Some(tx) = self.done.take() {
                    let _ = tx.send(next);
                }
            }
        }

        pub fn p_ask(&mut self, v: u64) -> u64 {
            let next = self.count.get().wrapping_add(v);
            self.count.set(next);
            next
        }
    }

    /// Same-core burst producer running directly inside Shard 0 for Tier B `S01_tell_single`!
    #[derive(Actor)]
    #[actor(closed)]
    pub struct PinnedBurstDriver {
        pub target: ActorPid<PinnedCounter>,
    }

    #[messages(closed)]
    impl PinnedBurstDriver {
        /// Sends up to `chunk` items per turn and self-schedules next chunk on `local_queue`
        /// so the target drains between chunks with 100% 0-atomic same-core traffic!
        pub fn pump_chunk(
            &mut self,
            mut remaining: u64,
            chunk: u64,
            ctx: &mut ActorCtx<'_, Self>,
        ) {
            let mut sent = 0;
            while sent < chunk && remaining > 0 {
                if self.target.send(PTell { v: 1 }).is_ok() {
                    sent += 1;
                    remaining -= 1;
                } else {
                    break;
                }
            }
            if remaining > 0 {
                let _ = ctx.self_pid().send(PumpChunk { remaining, chunk });
            }
        }
    }

    // --- 4. PingPong & ThreadRing actor (Closed monomorphic, works on BOTH Shared & Pinned!) ---
    #[derive(Actor)]
    #[actor(closed)]
    pub struct RelayNode {
        pub next: Option<ActorPid<RelayNode>>,
        pub done: Option<oneshot::Sender<u64>>,
    }

    #[messages(closed)]
    impl RelayNode {
        pub fn set_next(&mut self, next: ActorPid<RelayNode>) {
            self.next = Some(next);
        }

        pub fn set_done(&mut self, done: oneshot::Sender<u64>) {
            self.done = Some(done);
        }

        pub fn hop(&mut self, remaining: u64) {
            if remaining == 0 {
                if let Some(tx) = self.done.take() {
                    let _ = tx.send(0);
                }
            } else if let Some(ref next) = self.next {
                let _ = next.send(Hop {
                    remaining: remaining - 1,
                });
            }
        }
    }

    // --- 5. Zero-alloc `ctx.try_forward` proxy actor ---
    #[derive(Actor)]
    pub struct ForwardProxy {
        pub backend: ActorPid<ClosedCounter>,
    }

    #[derive(Debug)]
    pub struct ProxyAsk(pub u64);

    impl Message<ProxyAsk> for ForwardProxy {
        type Ok = u64;
        type Reject = Infallible;

        fn handle(
            &mut self,
            msg: ProxyAsk,
            ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
        ) -> ReplyOutcome<Self::Ok, Self::Reject> {
            match ctx.try_forward(&self.backend, AskAdd { v: msg.0 }) {
                Ok(out) => out,
                Err(_) => ReplyOutcome::ok(0),
            }
        }
    }

    // --- 6. 100k Wide Supervision Tree Leaf + Root ---
    pub struct WideRoot {
        pub count: usize,
        pub stopped: Arc<AtomicUsize>,
        pub root_done: Option<oneshot::Sender<()>>,
    }

    impl Actor for WideRoot {
        type Envelope = DynEnvelope<Self>;
        type Fault = Infallible;

        fn on_start(&mut self, ctx: &mut ActorCtx<'_, Self>) -> Result<(), Self::Fault> {
            for _ in 0..self.count {
                let st = Arc::clone(&self.stopped);
                ctx.spawn_child(
                    move || WideLeafCustom {
                        stopped: Arc::clone(&st),
                    },
                    SpawnOptions::new().with_mailbox_capacity(4),
                )
                .expect("spawn wide leaf");
            }
            Ok(())
        }

        fn on_stop(&mut self, _reason: &StopReason, _ctx: &mut ActorCtx<'_, Self>) {
            if let Some(tx) = self.root_done.take() {
                let _ = tx.send(());
            }
        }
    }

    pub struct WideLeafCustom {
        pub stopped: Arc<AtomicUsize>,
    }

    impl Actor for WideLeafCustom {
        type Envelope = DynEnvelope<Self>;
        type Fault = Infallible;

        fn on_stop(&mut self, _reason: &StopReason, _ctx: &mut ActorCtx<'_, Self>) {
            self.stopped.fetch_add(1, Ordering::Relaxed);
        }
    }

    // --- 7. Idle actor with 60s `send_after` timer (Scenario 12) ---
    pub struct IdleTimerActor;

    pub struct TimerTick;

    impl Actor for IdleTimerActor {
        type Envelope = DynEnvelope<Self>;
        type Fault = Infallible;

        fn on_start(&mut self, ctx: &mut ActorCtx<'_, Self>) -> Result<(), Self::Fault> {
            let _ = ctx.send_after(Duration::from_secs(60), TimerTick);
            Ok(())
        }
    }

    impl Message<TimerTick> for IdleTimerActor {
        type Ok = ();
        type Reject = Infallible;

        fn handle(
            &mut self,
            _msg: TimerTick,
            _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
        ) -> ReplyOutcome<Self::Ok, Self::Reject> {
            ReplyOutcome::ok(())
        }
    }
}

// ============================================================================
// Kameo v0.22.2 actors
// ============================================================================

mod kameo_actors {
    use kameo::prelude::*;
    use kameo::reply::ForwardedReply;
    use tokio::sync::oneshot;

    #[derive(Actor)]
    pub struct KCounter {
        pub count: u64,
        pub target: u64,
        pub done: Option<oneshot::Sender<u64>>,
    }

    pub struct KTell(pub u64);
    impl Message<KTell> for KCounter {
        type Reply = ();
        async fn handle(&mut self, msg: KTell, _ctx: &mut Context<Self, Self::Reply>) {
            self.count = self.count.wrapping_add(msg.0);
            if self.target > 0 && self.count >= self.target {
                if let Some(tx) = self.done.take() {
                    let _ = tx.send(self.count);
                }
            }
        }
    }

    pub struct KAsk(pub u64);
    impl Message<KAsk> for KCounter {
        type Reply = u64;
        async fn handle(&mut self, msg: KAsk, _ctx: &mut Context<Self, Self::Reply>) -> u64 {
            self.count = self.count.wrapping_add(msg.0);
            self.count
        }
    }

    pub struct KAskStr(pub String);
    impl Message<KAskStr> for KCounter {
        type Reply = String;
        async fn handle(&mut self, msg: KAskStr, _ctx: &mut Context<Self, Self::Reply>) -> String {
            msg.0
        }
    }

    #[derive(Actor)]
    pub struct KRelay {
        pub next: Option<ActorRef<KRelay>>,
        pub done: Option<oneshot::Sender<u64>>,
    }

    pub struct KSetNext(pub ActorRef<KRelay>);
    impl Message<KSetNext> for KRelay {
        type Reply = ();
        async fn handle(&mut self, msg: KSetNext, _ctx: &mut Context<Self, Self::Reply>) {
            self.next = Some(msg.0);
        }
    }

    pub struct KSetDone(pub oneshot::Sender<u64>);
    impl Message<KSetDone> for KRelay {
        type Reply = ();
        async fn handle(&mut self, msg: KSetDone, _ctx: &mut Context<Self, Self::Reply>) {
            self.done = Some(msg.0);
        }
    }

    pub struct KHop(pub u64);
    impl Message<KHop> for KRelay {
        type Reply = ();
        async fn handle(&mut self, msg: KHop, _ctx: &mut Context<Self, Self::Reply>) {
            if msg.0 == 0 {
                if let Some(tx) = self.done.take() {
                    let _ = tx.send(0);
                }
            } else if let Some(ref next) = self.next {
                let _ = next.tell(KHop(msg.0 - 1)).try_send();
            }
        }
    }

    #[derive(Actor)]
    pub struct KForwardProxy {
        pub backend: ActorRef<KCounter>,
    }

    impl Message<KAsk> for KForwardProxy {
        type Reply = ForwardedReply<KAsk, u64>;
        async fn handle(
            &mut self,
            msg: KAsk,
            ctx: &mut Context<Self, Self::Reply>,
        ) -> Self::Reply {
            ctx.forward(&self.backend, msg).await
        }
    }

    #[derive(Actor)]
    pub struct KIdleTimer;

    pub struct KTick;
    impl Message<KTick> for KIdleTimer {
        type Reply = ();
        async fn handle(&mut self, _msg: KTick, _ctx: &mut Context<Self, Self::Reply>) {}
    }
}

// ============================================================================
// Ractor v0.16.6 actors
// ============================================================================

mod ractor_actors {
    use ractor::{Actor, ActorProcessingErr, ActorRef, RpcReplyPort};
    use tokio::sync::oneshot;

    pub enum RCounterMsg {
        Tell(u64),
        Ask(u64, RpcReplyPort<u64>),
        AskStr(String, RpcReplyPort<String>),
    }

    pub struct RCounterState {
        pub count: u64,
        pub target: u64,
        pub done: Option<oneshot::Sender<u64>>,
    }

    pub struct RCounter;

    impl Actor for RCounter {
        type Msg = RCounterMsg;
        type State = RCounterState;
        type Arguments = (u64, Option<oneshot::Sender<u64>>);

        async fn pre_start(
            &self,
            _myself: ActorRef<Self::Msg>,
            (target, done): Self::Arguments,
        ) -> Result<Self::State, ActorProcessingErr> {
            Ok(RCounterState {
                count: 0,
                target,
                done,
            })
        }

        async fn handle(
            &self,
            _myself: ActorRef<Self::Msg>,
            message: Self::Msg,
            state: &mut Self::State,
        ) -> Result<(), ActorProcessingErr> {
            match message {
                RCounterMsg::Tell(v) => {
                    state.count = state.count.wrapping_add(v);
                    if state.target > 0 && state.count >= state.target {
                        if let Some(tx) = state.done.take() {
                            let _ = tx.send(state.count);
                        }
                    }
                }
                RCounterMsg::Ask(v, reply) => {
                    state.count = state.count.wrapping_add(v);
                    let _ = reply.send(state.count);
                }
                RCounterMsg::AskStr(s, reply) => {
                    let _ = reply.send(s);
                }
            }
            Ok(())
        }
    }

    pub enum RRelayMsg {
        SetNext(ActorRef<RRelayMsg>, RpcReplyPort<()>),
        SetDone(oneshot::Sender<u64>, RpcReplyPort<()>),
        Hop(u64),
    }

    pub struct RRelayState {
        pub next: Option<ActorRef<RRelayMsg>>,
        pub done: Option<oneshot::Sender<u64>>,
    }

    pub struct RRelay;

    impl Actor for RRelay {
        type Msg = RRelayMsg;
        type State = RRelayState;
        type Arguments = ();

        async fn pre_start(
            &self,
            _myself: ActorRef<Self::Msg>,
            _args: (),
        ) -> Result<Self::State, ActorProcessingErr> {
            Ok(RRelayState {
                next: None,
                done: None,
            })
        }

        async fn handle(
            &self,
            _myself: ActorRef<Self::Msg>,
            message: Self::Msg,
            state: &mut Self::State,
        ) -> Result<(), ActorProcessingErr> {
            match message {
                RRelayMsg::SetNext(n, reply) => {
                    state.next = Some(n);
                    let _ = reply.send(());
                }
                RRelayMsg::SetDone(d, reply) => {
                    state.done = Some(d);
                    let _ = reply.send(());
                }
                RRelayMsg::Hop(rem) => {
                    if rem == 0 {
                        if let Some(tx) = state.done.take() {
                            let _ = tx.send(0);
                        }
                    } else if let Some(ref next) = state.next {
                        let _ = next.cast(RRelayMsg::Hop(rem - 1));
                    }
                }
            }
            Ok(())
        }
    }

    pub struct RForwardProxy;

    impl Actor for RForwardProxy {
        type Msg = RCounterMsg;
        type State = ActorRef<RCounterMsg>;
        type Arguments = ActorRef<RCounterMsg>;

        async fn pre_start(
            &self,
            _myself: ActorRef<Self::Msg>,
            backend: Self::Arguments,
        ) -> Result<Self::State, ActorProcessingErr> {
            Ok(backend)
        }

        async fn handle(
            &self,
            _myself: ActorRef<Self::Msg>,
            message: Self::Msg,
            backend: &mut Self::State,
        ) -> Result<(), ActorProcessingErr> {
            let _ = backend.cast(message);
            Ok(())
        }
    }

    pub struct RIdleTimer;

    impl Actor for RIdleTimer {
        type Msg = ();
        type State = ();
        type Arguments = ();

        async fn pre_start(
            &self,
            myself: ActorRef<Self::Msg>,
            _args: (),
        ) -> Result<Self::State, ActorProcessingErr> {
            let _ = myself.send_after(std::time::Duration::from_secs(60), || ());
            Ok(())
        }

        async fn handle(
            &self,
            _myself: ActorRef<Self::Msg>,
            _message: Self::Msg,
            _state: &mut Self::State,
        ) -> Result<(), ActorProcessingErr> {
            Ok(())
        }
    }
}

// ============================================================================
// Benchmark runners (S01 .. S12)
// ============================================================================

use kameo::actor::Spawn as KameoSpawn;
use kameo::mailbox as kmailbox;
use taozi::prelude::*;
use taozi::ShardId;

const MAILBOX_CAP: usize = 4096;

async fn bench_s01_tell_single() {
    const N: u64 = 1_000_000;
    println!("\n### S01: 1P1C Tell Throughput ({N} messages, mailbox={MAILBOX_CAP})");

    // 1. Taozi Tier A (Closed monomorphic)
    {
        let sys = ActorSystem::try_builder("s01_ta_closed")
            .unwrap()
            .worker_count(4)
            .build();
        let (tx, rx) = oneshot::channel();
        let tx = std::sync::Mutex::new(Some(tx));
        let actor = sys
            .spawn(
                move || taozi_actors::ClosedCounter {
                    count: 0,
                    target: N,
                    done: tx.lock().unwrap().take(),
                },
                SpawnOptions::new().with_mailbox_capacity(MAILBOX_CAP),
            )
            .await
            .unwrap();
        let t0 = Instant::now();
        for _ in 0..N {
            let msg = taozi_actors::TellAdd { v: 1 };
            if let Err(SendError::MailboxFull(m)) = actor.send(msg) {
                actor.send_wait(m).await.unwrap();
            }
        }
        assert_eq!(rx.await.unwrap(), N);
        let d = t0.elapsed();
        println!("  Taozi Tier A (Closed)      : {} ({d:?})", fmt_rate(N, d));
        sys.shutdown(Duration::from_secs(2)).await.unwrap();
    }

    // 2. Taozi Tier A (Open DynEnvelope 24B SBO)
    {
        let sys = ActorSystem::try_builder("s01_ta_dyn")
            .unwrap()
            .worker_count(4)
            .build();
        let (tx, rx) = oneshot::channel();
        let tx = std::sync::Mutex::new(Some(tx));
        let actor = sys
            .spawn(
                move || taozi_actors::OpenCounter {
                    count: 0,
                    target: N,
                    done: tx.lock().unwrap().take(),
                },
                SpawnOptions::new().with_mailbox_capacity(MAILBOX_CAP),
            )
            .await
            .unwrap();
        let t0 = Instant::now();
        for _ in 0..N {
            let msg = taozi_actors::TellOpen { v: 1 };
            if let Err(SendError::MailboxFull(m)) = actor.send(msg) {
                actor.send_wait(m).await.unwrap();
            }
        }
        assert_eq!(rx.await.unwrap(), N);
        let d = t0.elapsed();
        println!("  Taozi Tier A (Dyn SBO)     : {} ({d:?})", fmt_rate(N, d));
        sys.shutdown(Duration::from_secs(2)).await.unwrap();
    }

    // 3. Taozi Tier B (Pinned Same-Core 0-atomic local_queue, 10M msgs!)
    {
        const N_PINNED: u64 = 10_000_000;
        let sys = ActorSystem::try_builder("s01_tb_local")
            .unwrap()
            .worker_count(2)
            .pinned_shards(1)
            .build();
        let (tx, rx) = oneshot::channel();
        let tx = std::sync::Mutex::new(Some(tx));
        let target = sys
            .spawn_pinned(
                ShardId(0),
                move || taozi_actors::PinnedCounter {
                    count: Rc::new(Cell::new(0)),
                    target: N_PINNED,
                    done: tx.lock().unwrap().take(),
                },
                SpawnOptions::new().with_mailbox_capacity(MAILBOX_CAP),
            )
            .await
            .unwrap();
        let target_c = target.clone();
        let driver = sys
            .spawn_pinned(
                ShardId(0),
                move || taozi_actors::PinnedBurstDriver {
                    target: target_c.clone(),
                },
                SpawnOptions::new().with_mailbox_capacity(64),
            )
            .await
            .unwrap();
        let t0 = Instant::now();
        driver
            .send(taozi_actors::PumpChunk {
                remaining: N_PINNED,
                chunk: 2048,
            })
            .unwrap();
        assert_eq!(rx.await.unwrap(), N_PINNED);
        let d = t0.elapsed();
        println!(
            "  Taozi Tier B (Same-Core)   : {} ({d:?}, 10M msgs)",
            fmt_rate(N_PINNED, d)
        );
        sys.shutdown(Duration::from_secs(2)).await.unwrap();
    }

    // 4. Taozi Tier B (Pinned Cross-Core remote_inbox coalesced wakeup)
    {
        let sys = ActorSystem::try_builder("s01_tb_cross")
            .unwrap()
            .worker_count(4)
            .pinned_shards(1)
            .build();
        let (tx, rx) = oneshot::channel();
        let tx = std::sync::Mutex::new(Some(tx));
        let actor = sys
            .spawn_pinned(
                ShardId(0),
                move || taozi_actors::PinnedCounter {
                    count: Rc::new(Cell::new(0)),
                    target: N,
                    done: tx.lock().unwrap().take(),
                },
                SpawnOptions::new().with_mailbox_capacity(MAILBOX_CAP),
            )
            .await
            .unwrap();
        let t0 = Instant::now();
        for _ in 0..N {
            let msg = taozi_actors::PTell { v: 1 };
            if let Err(SendError::MailboxFull(m)) = actor.send(msg) {
                actor.send_wait(m).await.unwrap();
            }
        }
        assert_eq!(rx.await.unwrap(), N);
        let d = t0.elapsed();
        println!("  Taozi Tier B (Cross-Core)  : {} ({d:?})", fmt_rate(N, d));
        sys.shutdown(Duration::from_secs(2)).await.unwrap();
    }

    // 5. Kameo v0.22.2 (bounded 4096)
    {
        let (tx, rx) = oneshot::channel();
        let actor = kameo_actors::KCounter::spawn_with_mailbox(
            kameo_actors::KCounter {
                count: 0,
                target: N,
                done: Some(tx),
            },
            kmailbox::bounded(MAILBOX_CAP),
        );
        let t0 = Instant::now();
        for _ in 0..N {
            if let Err(kameo::error::SendError::MailboxFull(m)) =
                actor.tell(kameo_actors::KTell(1)).try_send()
            {
                actor.tell(m).await.unwrap();
            }
        }
        assert_eq!(rx.await.unwrap(), N);
        let d = t0.elapsed();
        println!("  Kameo v0.22.2 (bounded)    : {} ({d:?})", fmt_rate(N, d));
        actor.stop_gracefully().await.unwrap();
    }

    // 6. Ractor v0.16.6 (unbounded native)
    {
        let (tx, rx) = oneshot::channel();
        let (actor, handle) =
            ractor::Actor::spawn(None, ractor_actors::RCounter, (N, Some(tx)))
                .await
                .unwrap();
        let t0 = Instant::now();
        for _ in 0..N {
            actor.cast(ractor_actors::RCounterMsg::Tell(1)).unwrap();
        }
        assert_eq!(rx.await.unwrap(), N);
        let d = t0.elapsed();
        println!("  Ractor v0.16.6 (unbounded) : {} ({d:?})", fmt_rate(N, d));
        actor.stop(None);
        let _ = handle.await;
    }
}

async fn bench_s02_ask_single_and_allocs() {
    const WARMUP: u64 = 2_000;
    const N: u64 = 200_000;
    const ALLOC_N: u64 = 50_000;
    println!("\n### S02: 1P1C Ask Throughput, Tail Latency & Steady-State Allocs/Op ({N} calls)");

    // 1. Taozi Tier A (Closed monomorphic)
    {
        let sys = ActorSystem::try_builder("s02_ta_closed")
            .unwrap()
            .worker_count(4)
            .build();
        let actor = sys
            .spawn(
                || taozi_actors::ClosedCounter {
                    count: 0,
                    target: 0,
                    done: None,
                },
                SpawnOptions::new().with_mailbox_capacity(MAILBOX_CAP),
            )
            .await
            .unwrap();
        for _ in 0..WARMUP {
            let _ = actor.call(taozi_actors::AskAdd { v: 1 }).await.unwrap();
        }

        // Steady-state alloc audit
        let probe = AllocProbe::start();
        for _ in 0..ALLOC_N {
            let _ = actor.call(taozi_actors::AskAdd { v: 1 }).await.unwrap();
        }
        let alloc_str = probe.format_per_op(ALLOC_N);

        let mut lats = Vec::with_capacity(N as usize);
        let t0 = Instant::now();
        for _ in 0..N {
            let s = Instant::now();
            let _ = actor.call(taozi_actors::AskAdd { v: 1 }).await.unwrap();
            lats.push(s.elapsed().as_nanos() as u64);
        }
        let d = t0.elapsed();
        let p = compute_percentiles(&mut lats);
        println!(
            "  Taozi Tier A (Closed)      : {} | p50={:>5}ns p99={:>6}ns p99.9={:>7}ns | {alloc_str}",
            fmt_rate(N, d),
            p.p50_ns,
            p.p99_ns,
            p.p999_ns
        );
        sys.shutdown(Duration::from_secs(2)).await.unwrap();
    }

    // 2. Taozi Tier A (Open DynEnvelope 24B SBO)
    {
        let sys = ActorSystem::try_builder("s02_ta_dyn")
            .unwrap()
            .worker_count(4)
            .build();
        let actor = sys
            .spawn(
                taozi_actors::OpenCounter::default,
                SpawnOptions::new().with_mailbox_capacity(MAILBOX_CAP),
            )
            .await
            .unwrap();
        for _ in 0..WARMUP {
            let _ = actor.call(taozi_actors::AskOpen { v: 1 }).await.unwrap();
        }

        let probe = AllocProbe::start();
        for _ in 0..ALLOC_N {
            let _ = actor.call(taozi_actors::AskOpen { v: 1 }).await.unwrap();
        }
        let alloc_str = probe.format_per_op(ALLOC_N);

        let mut lats = Vec::with_capacity(N as usize);
        let t0 = Instant::now();
        for _ in 0..N {
            let s = Instant::now();
            let _ = actor.call(taozi_actors::AskOpen { v: 1 }).await.unwrap();
            lats.push(s.elapsed().as_nanos() as u64);
        }
        let d = t0.elapsed();
        let p = compute_percentiles(&mut lats);
        println!(
            "  Taozi Tier A (Dyn SBO)     : {} | p50={:>5}ns p99={:>6}ns p99.9={:>7}ns | {alloc_str}",
            fmt_rate(N, d),
            p.p50_ns,
            p.p99_ns,
            p.p999_ns
        );
        sys.shutdown(Duration::from_secs(2)).await.unwrap();
    }

    // 3. Taozi Tier B (Pinned Cross-Core)
    {
        let sys = ActorSystem::try_builder("s02_tb_cross")
            .unwrap()
            .worker_count(4)
            .pinned_shards(1)
            .build();
        let actor = sys
            .spawn_pinned(
                ShardId(0),
                || taozi_actors::PinnedCounter {
                    count: Rc::new(Cell::new(0)),
                    target: 0,
                    done: None,
                },
                SpawnOptions::new().with_mailbox_capacity(MAILBOX_CAP),
            )
            .await
            .unwrap();
        for _ in 0..WARMUP {
            let _ = actor.call(taozi_actors::PAsk { v: 1 }).await.unwrap();
        }

        let probe = AllocProbe::start();
        for _ in 0..ALLOC_N {
            let _ = actor.call(taozi_actors::PAsk { v: 1 }).await.unwrap();
        }
        let alloc_str = probe.format_per_op(ALLOC_N);

        let mut lats = Vec::with_capacity(N as usize);
        let t0 = Instant::now();
        for _ in 0..N {
            let s = Instant::now();
            let _ = actor.call(taozi_actors::PAsk { v: 1 }).await.unwrap();
            lats.push(s.elapsed().as_nanos() as u64);
        }
        let d = t0.elapsed();
        let p = compute_percentiles(&mut lats);
        println!(
            "  Taozi Tier B (Cross-Core)  : {} | p50={:>5}ns p99={:>6}ns p99.9={:>7}ns | {alloc_str}",
            fmt_rate(N, d),
            p.p50_ns,
            p.p99_ns,
            p.p999_ns
        );
        sys.shutdown(Duration::from_secs(2)).await.unwrap();
    }

    // 4. Kameo v0.22.2
    {
        let actor = kameo_actors::KCounter::spawn_with_mailbox(
            kameo_actors::KCounter {
                count: 0,
                target: 0,
                done: None,
            },
            kmailbox::bounded(MAILBOX_CAP),
        );
        for _ in 0..WARMUP {
            let _ = actor.ask(kameo_actors::KAsk(1)).await.unwrap();
        }

        let probe = AllocProbe::start();
        for _ in 0..ALLOC_N {
            let _ = actor.ask(kameo_actors::KAsk(1)).await.unwrap();
        }
        let alloc_str = probe.format_per_op(ALLOC_N);

        let mut lats = Vec::with_capacity(N as usize);
        let t0 = Instant::now();
        for _ in 0..N {
            let s = Instant::now();
            let _ = actor.ask(kameo_actors::KAsk(1)).await.unwrap();
            lats.push(s.elapsed().as_nanos() as u64);
        }
        let d = t0.elapsed();
        let p = compute_percentiles(&mut lats);
        println!(
            "  Kameo v0.22.2 (bounded)    : {} | p50={:>5}ns p99={:>6}ns p99.9={:>7}ns | {alloc_str}",
            fmt_rate(N, d),
            p.p50_ns,
            p.p99_ns,
            p.p999_ns
        );
        actor.stop_gracefully().await.unwrap();
    }

    // 5. Ractor v0.16.6
    {
        let (actor, handle) =
            ractor::Actor::spawn(None, ractor_actors::RCounter, (0, None))
                .await
                .unwrap();
        for _ in 0..WARMUP {
            let _ = ractor::call!(actor, |tx| ractor_actors::RCounterMsg::Ask(1, tx)).unwrap();
        }

        let probe = AllocProbe::start();
        for _ in 0..ALLOC_N {
            let _ = ractor::call!(actor, |tx| ractor_actors::RCounterMsg::Ask(1, tx)).unwrap();
        }
        let alloc_str = probe.format_per_op(ALLOC_N);

        let mut lats = Vec::with_capacity(N as usize);
        let t0 = Instant::now();
        for _ in 0..N {
            let s = Instant::now();
            let _ = ractor::call!(actor, |tx| ractor_actors::RCounterMsg::Ask(1, tx)).unwrap();
            lats.push(s.elapsed().as_nanos() as u64);
        }
        let d = t0.elapsed();
        let p = compute_percentiles(&mut lats);
        println!(
            "  Ractor v0.16.6             : {} | p50={:>5}ns p99={:>6}ns p99.9={:>7}ns | {alloc_str}",
            fmt_rate(N, d),
            p.p50_ns,
            p.p99_ns,
            p.p999_ns
        );
        actor.stop(None);
        let _ = handle.await;
    }
}

async fn bench_s03_ask_sbo_string() {
    const N: u64 = 100_000;
    println!("\n### S03: 24-Byte `String` Ask (SBO Zero-Box Proof, {N} calls, reusing moved String)");

    // Taozi Open DynEnvelope (24B SBO): passing a moved `String` round-trip = 0 alloc/op!
    {
        let sys = ActorSystem::try_builder("s03_taozi")
            .unwrap()
            .worker_count(4)
            .build();
        let actor = sys
            .spawn(
                taozi_actors::OpenCounter::default,
                SpawnOptions::new().with_mailbox_capacity(MAILBOX_CAP),
            )
            .await
            .unwrap();
        let mut s = String::from("taozi_sbo_24b_payload");
        for _ in 0..1000 {
            s = actor.call(taozi_actors::AskString { s }).await.unwrap();
        }
        let probe = AllocProbe::start();
        let t0 = Instant::now();
        for _ in 0..N {
            s = actor.call(taozi_actors::AskString { s }).await.unwrap();
        }
        let d = t0.elapsed();
        let alloc_str = probe.format_per_op(N);
        assert_eq!(s, "taozi_sbo_24b_payload");
        println!(
            "  Taozi Tier A (Dyn 24B SBO) : {} ({d:?}) | {alloc_str}",
            fmt_rate(N, d)
        );
        sys.shutdown(Duration::from_secs(2)).await.unwrap();
    }

    // Kameo v0.22.2
    {
        let actor = kameo_actors::KCounter::spawn_with_mailbox(
            kameo_actors::KCounter {
                count: 0,
                target: 0,
                done: None,
            },
            kmailbox::bounded(MAILBOX_CAP),
        );
        let mut s = String::from("taozi_sbo_24b_payload");
        for _ in 0..1000 {
            s = actor.ask(kameo_actors::KAskStr(s)).await.unwrap();
        }
        let probe = AllocProbe::start();
        let t0 = Instant::now();
        for _ in 0..N {
            s = actor.ask(kameo_actors::KAskStr(s)).await.unwrap();
        }
        let d = t0.elapsed();
        let alloc_str = probe.format_per_op(N);
        assert_eq!(s, "taozi_sbo_24b_payload");
        println!(
            "  Kameo v0.22.2              : {} ({d:?}) | {alloc_str}",
            fmt_rate(N, d)
        );
        actor.stop_gracefully().await.unwrap();
    }

    // Ractor v0.16.6
    {
        let (actor, handle) =
            ractor::Actor::spawn(None, ractor_actors::RCounter, (0, None))
                .await
                .unwrap();
        let mut s = String::from("taozi_sbo_24b_payload");
        for _ in 0..1000 {
            s = ractor::call!(actor, |tx| ractor_actors::RCounterMsg::AskStr(s, tx)).unwrap();
        }
        let probe = AllocProbe::start();
        let t0 = Instant::now();
        for _ in 0..N {
            s = ractor::call!(actor, |tx| ractor_actors::RCounterMsg::AskStr(s, tx)).unwrap();
        }
        let d = t0.elapsed();
        let alloc_str = probe.format_per_op(N);
        assert_eq!(s, "taozi_sbo_24b_payload");
        println!(
            "  Ractor v0.16.6             : {} ({d:?}) | {alloc_str}",
            fmt_rate(N, d)
        );
        actor.stop(None);
        let _ = handle.await;
    }
}

async fn bench_s04_ping_pong() {
    const HOPS: u64 = 500_000;
    const PINNED_HOPS: u64 = 10_000_000;
    println!("\n### S04: 2-Actor PingPong Relay");

    // 1. Taozi Tier A (Shared RunNextSlot relay)
    {
        let sys = ActorSystem::try_builder("s04_ta")
            .unwrap()
            .worker_count(4)
            .build();
        let a = sys
            .spawn(
                || taozi_actors::RelayNode {
                    next: None,
                    done: None,
                },
                SpawnOptions::new().with_mailbox_capacity(64),
            )
            .await
            .unwrap();
        let b = sys
            .spawn(
                || taozi_actors::RelayNode {
                    next: None,
                    done: None,
                },
                SpawnOptions::new().with_mailbox_capacity(64),
            )
            .await
            .unwrap();
        a.call(taozi_actors::SetNext { next: b.clone() })
            .await
            .unwrap();
        b.call(taozi_actors::SetNext { next: a.clone() })
            .await
            .unwrap();
        let (tx, rx) = oneshot::channel();
        a.call(taozi_actors::SetDone { done: tx }).await.unwrap();
        let t0 = Instant::now();
        a.send(taozi_actors::Hop { remaining: HOPS }).unwrap();
        rx.await.unwrap();
        let d = t0.elapsed();
        println!(
            "  Taozi Tier A (Shared)      : {} ({d:?}, {HOPS} hops)",
            fmt_rate(HOPS, d)
        );
        sys.shutdown(Duration::from_secs(2)).await.unwrap();
    }

    // 2. Taozi Tier B (Pinned Same-Core 0-atomic local_queue, 10M hops!)
    {
        let sys = ActorSystem::try_builder("s04_tb_same")
            .unwrap()
            .worker_count(2)
            .pinned_shards(1)
            .build();
        let a = sys
            .spawn_pinned(
                ShardId(0),
                || taozi_actors::RelayNode {
                    next: None,
                    done: None,
                },
                SpawnOptions::new(),
            )
            .await
            .unwrap();
        let b = sys
            .spawn_pinned(
                ShardId(0),
                || taozi_actors::RelayNode {
                    next: None,
                    done: None,
                },
                SpawnOptions::new(),
            )
            .await
            .unwrap();
        a.call(taozi_actors::SetNext { next: b.clone() })
            .await
            .unwrap();
        b.call(taozi_actors::SetNext { next: a.clone() })
            .await
            .unwrap();
        let (tx, rx) = oneshot::channel();
        a.call(taozi_actors::SetDone { done: tx }).await.unwrap();
        let t0 = Instant::now();
        a.send(taozi_actors::Hop {
            remaining: PINNED_HOPS,
        })
        .unwrap();
        rx.await.unwrap();
        let d = t0.elapsed();
        println!(
            "  Taozi Tier B (Same-Core)   : {} ({d:?}, 10M hops)",
            fmt_rate(PINNED_HOPS, d)
        );
        sys.shutdown(Duration::from_secs(2)).await.unwrap();
    }

    // 3. Taozi Tier B (Pinned Cross-Core Shard 0 <-> Shard 1)
    {
        let sys = ActorSystem::try_builder("s04_tb_cross")
            .unwrap()
            .worker_count(2)
            .pinned_shards(2)
            .build();
        let a = sys
            .spawn_pinned(
                ShardId(0),
                || taozi_actors::RelayNode {
                    next: None,
                    done: None,
                },
                SpawnOptions::new(),
            )
            .await
            .unwrap();
        let b = sys
            .spawn_pinned(
                ShardId(1),
                || taozi_actors::RelayNode {
                    next: None,
                    done: None,
                },
                SpawnOptions::new(),
            )
            .await
            .unwrap();
        a.call(taozi_actors::SetNext { next: b.clone() })
            .await
            .unwrap();
        b.call(taozi_actors::SetNext { next: a.clone() })
            .await
            .unwrap();
        let (tx, rx) = oneshot::channel();
        a.call(taozi_actors::SetDone { done: tx }).await.unwrap();
        let t0 = Instant::now();
        a.send(taozi_actors::Hop { remaining: HOPS }).unwrap();
        rx.await.unwrap();
        let d = t0.elapsed();
        println!(
            "  Taozi Tier B (Cross-Core)  : {} ({d:?}, {HOPS} hops)",
            fmt_rate(HOPS, d)
        );
        sys.shutdown(Duration::from_secs(2)).await.unwrap();
    }

    // 4. Kameo v0.22.2
    {
        let a = kameo_actors::KRelay::spawn_with_mailbox(
            kameo_actors::KRelay {
                next: None,
                done: None,
            },
            kmailbox::bounded(64),
        );
        let b = kameo_actors::KRelay::spawn_with_mailbox(
            kameo_actors::KRelay {
                next: None,
                done: None,
            },
            kmailbox::bounded(64),
        );
        a.ask(kameo_actors::KSetNext(b.clone())).await.unwrap();
        b.ask(kameo_actors::KSetNext(a.clone())).await.unwrap();
        let (tx, rx) = oneshot::channel();
        a.ask(kameo_actors::KSetDone(tx)).await.unwrap();
        let t0 = Instant::now();
        a.tell(kameo_actors::KHop(HOPS)).await.unwrap();
        rx.await.unwrap();
        let d = t0.elapsed();
        println!(
            "  Kameo v0.22.2              : {} ({d:?}, {HOPS} hops)",
            fmt_rate(HOPS, d)
        );
        let _ = a.stop_gracefully().await;
        let _ = b.stop_gracefully().await;
    }

    // 5. Ractor v0.16.6
    {
        let (a, ha) = ractor::Actor::spawn(None, ractor_actors::RRelay, ())
            .await
            .unwrap();
        let (b, hb) = ractor::Actor::spawn(None, ractor_actors::RRelay, ())
            .await
            .unwrap();
        ractor::call!(a, |tx| ractor_actors::RRelayMsg::SetNext(b.clone(), tx)).unwrap();
        ractor::call!(b, |tx| ractor_actors::RRelayMsg::SetNext(a.clone(), tx)).unwrap();
        let (tx, rx) = oneshot::channel();
        ractor::call!(a, |reply| ractor_actors::RRelayMsg::SetDone(tx, reply)).unwrap();
        let t0 = Instant::now();
        a.cast(ractor_actors::RRelayMsg::Hop(HOPS)).unwrap();
        rx.await.unwrap();
        let d = t0.elapsed();
        println!(
            "  Ractor v0.16.6             : {} ({d:?}, {HOPS} hops)",
            fmt_rate(HOPS, d)
        );
        a.stop(None);
        b.stop(None);
        let _ = ha.await;
        let _ = hb.await;
    }
}

async fn bench_s05_thread_ring() {
    const RING: usize = 503;
    const HOPS: u64 = 503 * 1_000; // 503,000 hops (ends on node 0)
    const PINNED_HOPS: u64 = 503 * 10_000; // 5.03M hops
    println!("\n### S05: Classic Erlang ThreadRing ({RING} actors)");

    // 1. Taozi Tier A (Shared)
    {
        let sys = ActorSystem::try_builder("s05_ta")
            .unwrap()
            .worker_count(4)
            .build();
        let mut nodes = Vec::with_capacity(RING);
        for _ in 0..RING {
            nodes.push(
                sys.spawn(
                    || taozi_actors::RelayNode {
                        next: None,
                        done: None,
                    },
                    SpawnOptions::new().with_mailbox_capacity(16),
                )
                .await
                .unwrap(),
            );
        }
        for i in 0..RING {
            nodes[i]
                .call(taozi_actors::SetNext {
                    next: nodes[(i + 1) % RING].clone(),
                })
                .await
                .unwrap();
        }
        let (tx, rx) = oneshot::channel();
        nodes[0]
            .call(taozi_actors::SetDone { done: tx })
            .await
            .unwrap();
        let t0 = Instant::now();
        nodes[0]
            .send(taozi_actors::Hop { remaining: HOPS })
            .unwrap();
        rx.await.unwrap();
        let d = t0.elapsed();
        println!(
            "  Taozi Tier A (Shared)      : {} ({d:?}, {HOPS} hops)",
            fmt_rate(HOPS, d)
        );
        sys.shutdown(Duration::from_secs(2)).await.unwrap();
    }

    // 2. Taozi Tier B (Pinned Same-Core 0-atomic)
    {
        let sys = ActorSystem::try_builder("s05_tb_same")
            .unwrap()
            .worker_count(2)
            .pinned_shards(1)
            .build();
        let mut nodes = Vec::with_capacity(RING);
        for _ in 0..RING {
            nodes.push(
                sys.spawn_pinned(
                    ShardId(0),
                    || taozi_actors::RelayNode {
                        next: None,
                        done: None,
                    },
                    SpawnOptions::new().with_mailbox_capacity(16),
                )
                .await
                .unwrap(),
            );
        }
        for i in 0..RING {
            nodes[i]
                .call(taozi_actors::SetNext {
                    next: nodes[(i + 1) % RING].clone(),
                })
                .await
                .unwrap();
        }
        let (tx, rx) = oneshot::channel();
        nodes[0]
            .call(taozi_actors::SetDone { done: tx })
            .await
            .unwrap();
        let t0 = Instant::now();
        nodes[0]
            .send(taozi_actors::Hop {
                remaining: PINNED_HOPS,
            })
            .unwrap();
        rx.await.unwrap();
        let d = t0.elapsed();
        println!(
            "  Taozi Tier B (Same-Core)   : {} ({d:?}, {PINNED_HOPS} hops)",
            fmt_rate(PINNED_HOPS, d)
        );
        sys.shutdown(Duration::from_secs(2)).await.unwrap();
    }

    // 3. Kameo v0.22.2
    {
        let mut nodes = Vec::with_capacity(RING);
        for _ in 0..RING {
            nodes.push(kameo_actors::KRelay::spawn_with_mailbox(
                kameo_actors::KRelay {
                    next: None,
                    done: None,
                },
                kmailbox::bounded(16),
            ));
        }
        for i in 0..RING {
            nodes[i]
                .ask(kameo_actors::KSetNext(nodes[(i + 1) % RING].clone()))
                .await
                .unwrap();
        }
        let (tx, rx) = oneshot::channel();
        nodes[0].ask(kameo_actors::KSetDone(tx)).await.unwrap();
        let t0 = Instant::now();
        nodes[0].tell(kameo_actors::KHop(HOPS)).await.unwrap();
        rx.await.unwrap();
        let d = t0.elapsed();
        println!(
            "  Kameo v0.22.2              : {} ({d:?}, {HOPS} hops)",
            fmt_rate(HOPS, d)
        );
        for n in nodes {
            let _ = n.stop_gracefully().await;
        }
    }

    // 4. Ractor v0.16.6
    {
        let mut nodes = Vec::with_capacity(RING);
        let mut handles = Vec::with_capacity(RING);
        for _ in 0..RING {
            let (n, h) = ractor::Actor::spawn(None, ractor_actors::RRelay, ())
                .await
                .unwrap();
            nodes.push(n);
            handles.push(h);
        }
        for i in 0..RING {
            ractor::call!(nodes[i], |tx| ractor_actors::RRelayMsg::SetNext(
                nodes[(i + 1) % RING].clone(),
                tx
            ))
            .unwrap();
        }
        let (tx, rx) = oneshot::channel();
        ractor::call!(nodes[0], |reply| ractor_actors::RRelayMsg::SetDone(
            tx, reply
        ))
        .unwrap();
        let t0 = Instant::now();
        nodes[0]
            .cast(ractor_actors::RRelayMsg::Hop(HOPS))
            .unwrap();
        rx.await.unwrap();
        let d = t0.elapsed();
        println!(
            "  Ractor v0.16.6             : {} ({d:?}, {HOPS} hops)",
            fmt_rate(HOPS, d)
        );
        for n in nodes {
            n.stop(None);
        }
        for h in handles {
            let _ = h.await;
        }
    }
}

async fn bench_s06_fanin_mpsc() {
    const PRODUCERS: u64 = 4;
    const PER_PROD: u64 = 250_000;
    const TOTAL: u64 = PRODUCERS * PER_PROD;
    println!("\n### S06: 4P1C Contended Fan-In ({TOTAL} messages)");

    // Taozi Tier A
    {
        let sys = ActorSystem::try_builder("s06_ta")
            .unwrap()
            .worker_count(4)
            .build();
        let (tx, rx) = oneshot::channel();
        let tx = std::sync::Mutex::new(Some(tx));
        let actor = sys
            .spawn(
                move || taozi_actors::ClosedCounter {
                    count: 0,
                    target: TOTAL,
                    done: tx.lock().unwrap().take(),
                },
                SpawnOptions::new().with_mailbox_capacity(MAILBOX_CAP),
            )
            .await
            .unwrap();
        let t0 = Instant::now();
        let mut tasks = Vec::new();
        for _ in 0..PRODUCERS {
            let a = actor.clone();
            tasks.push(tokio::spawn(async move {
                for _ in 0..PER_PROD {
                    let msg = taozi_actors::TellAdd { v: 1 };
                    if let Err(SendError::MailboxFull(m)) = a.send(msg) {
                        a.send_wait(m).await.unwrap();
                    }
                }
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        assert_eq!(rx.await.unwrap(), TOTAL);
        let d = t0.elapsed();
        println!("  Taozi Tier A (Closed)      : {} ({d:?})", fmt_rate(TOTAL, d));
        sys.shutdown(Duration::from_secs(2)).await.unwrap();
    }

    // Taozi Tier B (Pinned Cross-Core coalesced wakeup)
    {
        let sys = ActorSystem::try_builder("s06_tb")
            .unwrap()
            .worker_count(4)
            .pinned_shards(1)
            .build();
        let (tx, rx) = oneshot::channel();
        let tx = std::sync::Mutex::new(Some(tx));
        let actor = sys
            .spawn_pinned(
                ShardId(0),
                move || taozi_actors::PinnedCounter {
                    count: Rc::new(Cell::new(0)),
                    target: TOTAL,
                    done: tx.lock().unwrap().take(),
                },
                SpawnOptions::new().with_mailbox_capacity(MAILBOX_CAP),
            )
            .await
            .unwrap();
        let t0 = Instant::now();
        let mut tasks = Vec::new();
        for _ in 0..PRODUCERS {
            let a = actor.clone();
            tasks.push(tokio::spawn(async move {
                for _ in 0..PER_PROD {
                    let msg = taozi_actors::PTell { v: 1 };
                    if let Err(SendError::MailboxFull(m)) = a.send(msg) {
                        a.send_wait(m).await.unwrap();
                    }
                }
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        assert_eq!(rx.await.unwrap(), TOTAL);
        let d = t0.elapsed();
        let m = sys.pinned_shard_metrics(ShardId(0)).unwrap();
        println!(
            "  Taozi Tier B (Cross-Core)  : {} ({d:?}, wakeups={})",
            fmt_rate(TOTAL, d),
            m.remote_wakeups
        );
        sys.shutdown(Duration::from_secs(2)).await.unwrap();
    }

    // Kameo v0.22.2
    {
        let (tx, rx) = oneshot::channel();
        let actor = kameo_actors::KCounter::spawn_with_mailbox(
            kameo_actors::KCounter {
                count: 0,
                target: TOTAL,
                done: Some(tx),
            },
            kmailbox::bounded(MAILBOX_CAP),
        );
        let t0 = Instant::now();
        let mut tasks = Vec::new();
        for _ in 0..PRODUCERS {
            let a = actor.clone();
            tasks.push(tokio::spawn(async move {
                for _ in 0..PER_PROD {
                    if let Err(kameo::error::SendError::MailboxFull(m)) =
                        a.tell(kameo_actors::KTell(1)).try_send()
                    {
                        a.tell(m).await.unwrap();
                    }
                }
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        assert_eq!(rx.await.unwrap(), TOTAL);
        let d = t0.elapsed();
        println!("  Kameo v0.22.2              : {} ({d:?})", fmt_rate(TOTAL, d));
        actor.stop_gracefully().await.unwrap();
    }

    // Ractor v0.16.6
    {
        let (tx, rx) = oneshot::channel();
        let (actor, handle) =
            ractor::Actor::spawn(None, ractor_actors::RCounter, (TOTAL, Some(tx)))
                .await
                .unwrap();
        let t0 = Instant::now();
        let mut tasks = Vec::new();
        for _ in 0..PRODUCERS {
            let a = actor.clone();
            tasks.push(tokio::spawn(async move {
                for _ in 0..PER_PROD {
                    a.cast(ractor_actors::RCounterMsg::Tell(1)).unwrap();
                }
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        assert_eq!(rx.await.unwrap(), TOTAL);
        let d = t0.elapsed();
        println!("  Ractor v0.16.6             : {} ({d:?})", fmt_rate(TOTAL, d));
        actor.stop(None);
        let _ = handle.await;
    }
}

async fn bench_s07_fanout_scatter() {
    const ACTORS: usize = 16;
    const PER_ACTOR: u64 = 62_500;
    const TOTAL: u64 = ACTORS as u64 * PER_ACTOR;
    println!("\n### S07: 1P16C Parallel Fan-Out ({TOTAL} messages across {ACTORS} actors)");

    // Taozi Tier A
    {
        let sys = ActorSystem::try_builder("s07_ta")
            .unwrap()
            .worker_count(4)
            .build();
        let mut actors = Vec::with_capacity(ACTORS);
        let mut rxs = Vec::with_capacity(ACTORS);
        for _ in 0..ACTORS {
            let (tx, rx) = oneshot::channel();
            let tx = std::sync::Mutex::new(Some(tx));
            actors.push(
                sys.spawn(
                    move || taozi_actors::ClosedCounter {
                        count: 0,
                        target: PER_ACTOR,
                        done: tx.lock().unwrap().take(),
                    },
                    SpawnOptions::new().with_mailbox_capacity(MAILBOX_CAP),
                )
                .await
                .unwrap(),
            );
            rxs.push(rx);
        }
        let t0 = Instant::now();
        for _ in 0..PER_ACTOR {
            for a in &actors {
                let msg = taozi_actors::TellAdd { v: 1 };
                if let Err(SendError::MailboxFull(m)) = a.send(msg) {
                    a.send_wait(m).await.unwrap();
                }
            }
        }
        for rx in rxs {
            assert_eq!(rx.await.unwrap(), PER_ACTOR);
        }
        let d = t0.elapsed();
        println!("  Taozi Tier A (Closed)      : {} ({d:?})", fmt_rate(TOTAL, d));
        sys.shutdown(Duration::from_secs(2)).await.unwrap();
    }

    // Taozi Tier B (4 Pinned Shards)
    {
        let sys = ActorSystem::try_builder("s07_tb")
            .unwrap()
            .worker_count(2)
            .pinned_shards(4)
            .build();
        let mut actors = Vec::with_capacity(ACTORS);
        let mut rxs = Vec::with_capacity(ACTORS);
        for i in 0..ACTORS {
            let (tx, rx) = oneshot::channel();
            let tx = std::sync::Mutex::new(Some(tx));
            actors.push(
                sys.spawn_pinned(
                    ShardId((i % 4) as u16),
                    move || taozi_actors::PinnedCounter {
                        count: Rc::new(Cell::new(0)),
                        target: PER_ACTOR,
                        done: tx.lock().unwrap().take(),
                    },
                    SpawnOptions::new().with_mailbox_capacity(MAILBOX_CAP),
                )
                .await
                .unwrap(),
            );
            rxs.push(rx);
        }
        let t0 = Instant::now();
        for _ in 0..PER_ACTOR {
            for a in &actors {
                let msg = taozi_actors::PTell { v: 1 };
                if let Err(SendError::MailboxFull(m)) = a.send(msg) {
                    a.send_wait(m).await.unwrap();
                }
            }
        }
        for rx in rxs {
            assert_eq!(rx.await.unwrap(), PER_ACTOR);
        }
        let d = t0.elapsed();
        println!("  Taozi Tier B (4 Shards)    : {} ({d:?})", fmt_rate(TOTAL, d));
        sys.shutdown(Duration::from_secs(2)).await.unwrap();
    }

    // Kameo v0.22.2
    {
        let mut actors = Vec::with_capacity(ACTORS);
        let mut rxs = Vec::with_capacity(ACTORS);
        for _ in 0..ACTORS {
            let (tx, rx) = oneshot::channel();
            actors.push(kameo_actors::KCounter::spawn_with_mailbox(
                kameo_actors::KCounter {
                    count: 0,
                    target: PER_ACTOR,
                    done: Some(tx),
                },
                kmailbox::bounded(MAILBOX_CAP),
            ));
            rxs.push(rx);
        }
        let t0 = Instant::now();
        for _ in 0..PER_ACTOR {
            for a in &actors {
                if let Err(kameo::error::SendError::MailboxFull(m)) =
                    a.tell(kameo_actors::KTell(1)).try_send()
                {
                    a.tell(m).await.unwrap();
                }
            }
        }
        for rx in rxs {
            assert_eq!(rx.await.unwrap(), PER_ACTOR);
        }
        let d = t0.elapsed();
        println!("  Kameo v0.22.2              : {} ({d:?})", fmt_rate(TOTAL, d));
        for a in actors {
            let _ = a.stop_gracefully().await;
        }
    }

    // Ractor v0.16.6
    {
        let mut actors = Vec::with_capacity(ACTORS);
        let mut handles = Vec::with_capacity(ACTORS);
        let mut rxs = Vec::with_capacity(ACTORS);
        for _ in 0..ACTORS {
            let (tx, rx) = oneshot::channel();
            let (a, h) =
                ractor::Actor::spawn(None, ractor_actors::RCounter, (PER_ACTOR, Some(tx)))
                    .await
                    .unwrap();
            actors.push(a);
            handles.push(h);
            rxs.push(rx);
        }
        let t0 = Instant::now();
        for _ in 0..PER_ACTOR {
            for a in &actors {
                a.cast(ractor_actors::RCounterMsg::Tell(1)).unwrap();
            }
        }
        for rx in rxs {
            assert_eq!(rx.await.unwrap(), PER_ACTOR);
        }
        let d = t0.elapsed();
        println!("  Ractor v0.16.6             : {} ({d:?})", fmt_rate(TOTAL, d));
        for a in actors {
            a.stop(None);
        }
        for h in handles {
            let _ = h.await;
        }
    }
}

async fn bench_s08_parallel_ask_4x() {
    const WORKERS: usize = 4;
    const PER_WORKER: u64 = 100_000;
    const TOTAL: u64 = WORKERS as u64 * PER_WORKER;
    println!("\n### S08: 4x4 Parallel Ask Saturation ({TOTAL} total calls across 4 cores)");

    // Taozi Tier A
    {
        let sys = ActorSystem::try_builder("s08_ta")
            .unwrap()
            .worker_count(4)
            .build();
        let mut actors = Vec::new();
        for _ in 0..WORKERS {
            actors.push(
                sys.spawn(
                    || taozi_actors::ClosedCounter {
                        count: 0,
                        target: 0,
                        done: None,
                    },
                    SpawnOptions::new(),
                )
                .await
                .unwrap(),
            );
        }
        let t0 = Instant::now();
        let mut tasks = Vec::new();
        for a in actors {
            tasks.push(tokio::spawn(async move {
                for _ in 0..PER_WORKER {
                    let _ = a.call(taozi_actors::AskAdd { v: 1 }).await.unwrap();
                }
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        let d = t0.elapsed();
        println!("  Taozi Tier A (Closed)      : {} ({d:?})", fmt_rate(TOTAL, d));
        sys.shutdown(Duration::from_secs(2)).await.unwrap();
    }

    // Taozi Tier B (4 Shards)
    {
        let sys = ActorSystem::try_builder("s08_tb")
            .unwrap()
            .worker_count(4)
            .pinned_shards(4)
            .build();
        let mut actors = Vec::new();
        for i in 0..WORKERS {
            actors.push(
                sys.spawn_pinned(
                    ShardId(i as u16),
                    || taozi_actors::PinnedCounter {
                        count: Rc::new(Cell::new(0)),
                        target: 0,
                        done: None,
                    },
                    SpawnOptions::new(),
                )
                .await
                .unwrap(),
            );
        }
        let t0 = Instant::now();
        let mut tasks = Vec::new();
        for a in actors {
            tasks.push(tokio::spawn(async move {
                for _ in 0..PER_WORKER {
                    let _ = a.call(taozi_actors::PAsk { v: 1 }).await.unwrap();
                }
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        let d = t0.elapsed();
        println!("  Taozi Tier B (4 Shards)    : {} ({d:?})", fmt_rate(TOTAL, d));
        sys.shutdown(Duration::from_secs(2)).await.unwrap();
    }

    // Kameo v0.22.2
    {
        let mut actors = Vec::new();
        for _ in 0..WORKERS {
            actors.push(kameo_actors::KCounter::spawn_with_mailbox(
                kameo_actors::KCounter {
                    count: 0,
                    target: 0,
                    done: None,
                },
                kmailbox::bounded(MAILBOX_CAP),
            ));
        }
        let t0 = Instant::now();
        let mut tasks = Vec::new();
        for a in actors.clone() {
            tasks.push(tokio::spawn(async move {
                for _ in 0..PER_WORKER {
                    let _ = a.ask(kameo_actors::KAsk(1)).await.unwrap();
                }
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        let d = t0.elapsed();
        println!("  Kameo v0.22.2              : {} ({d:?})", fmt_rate(TOTAL, d));
        for a in actors {
            let _ = a.stop_gracefully().await;
        }
    }

    // Ractor v0.16.6
    {
        let mut actors = Vec::new();
        let mut handles = Vec::new();
        for _ in 0..WORKERS {
            let (a, h) =
                ractor::Actor::spawn(None, ractor_actors::RCounter, (0, None))
                    .await
                    .unwrap();
            actors.push(a);
            handles.push(h);
        }
        let t0 = Instant::now();
        let mut tasks = Vec::new();
        for a in actors.clone() {
            tasks.push(tokio::spawn(async move {
                for _ in 0..PER_WORKER {
                    let _ =
                        ractor::call!(a, |tx| ractor_actors::RCounterMsg::Ask(1, tx)).unwrap();
                }
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        let d = t0.elapsed();
        println!("  Ractor v0.16.6             : {} ({d:?})", fmt_rate(TOTAL, d));
        for a in actors {
            a.stop(None);
        }
        for h in handles {
            let _ = h.await;
        }
    }
}

async fn bench_s09_forward_chain() {
    const N: u64 = 100_000;
    println!("\n### S09: Proxy Forward Chain (Caller -> Proxy -> Backend, {N} calls)");

    // Taozi Tier A (`ctx.try_forward` zero-alloc ticket transfer)
    {
        let sys = ActorSystem::try_builder("s09_ta")
            .unwrap()
            .worker_count(4)
            .build();
        let backend = sys
            .spawn(
                || taozi_actors::ClosedCounter {
                    count: 0,
                    target: 0,
                    done: None,
                },
                SpawnOptions::new(),
            )
            .await
            .unwrap();
        let backend_c = backend.clone();
        let proxy = sys
            .spawn(
                move || taozi_actors::ForwardProxy {
                    backend: backend_c.clone(),
                },
                SpawnOptions::new(),
            )
            .await
            .unwrap();
        for _ in 0..1000 {
            let _ = proxy.call(taozi_actors::ProxyAsk(1)).await.unwrap();
        }
        let probe = AllocProbe::start();
        let t0 = Instant::now();
        for _ in 0..N {
            let _ = proxy.call(taozi_actors::ProxyAsk(1)).await.unwrap();
        }
        let d = t0.elapsed();
        let alloc_str = probe.format_per_op(N);
        println!(
            "  Taozi Tier A (try_forward) : {} ({d:?}) | {alloc_str}",
            fmt_rate(N, d)
        );
        sys.shutdown(Duration::from_secs(2)).await.unwrap();
    }

    // Kameo v0.22.2 (`ctx.forward`)
    {
        let backend = kameo_actors::KCounter::spawn_with_mailbox(
            kameo_actors::KCounter {
                count: 0,
                target: 0,
                done: None,
            },
            kmailbox::bounded(MAILBOX_CAP),
        );
        let proxy = kameo_actors::KForwardProxy::spawn_with_mailbox(
            kameo_actors::KForwardProxy {
                backend: backend.clone(),
            },
            kmailbox::bounded(MAILBOX_CAP),
        );
        for _ in 0..1000 {
            let _ = proxy.ask(kameo_actors::KAsk(1)).await.unwrap();
        }
        let probe = AllocProbe::start();
        let t0 = Instant::now();
        for _ in 0..N {
            let _ = proxy.ask(kameo_actors::KAsk(1)).await.unwrap();
        }
        let d = t0.elapsed();
        let alloc_str = probe.format_per_op(N);
        println!(
            "  Kameo v0.22.2 (forward)    : {} ({d:?}) | {alloc_str}",
            fmt_rate(N, d)
        );
        let _ = proxy.stop_gracefully().await;
        let _ = backend.stop_gracefully().await;
    }

    // Ractor v0.16.6 (reply-port cast forward)
    {
        let (backend, hb) =
            ractor::Actor::spawn(None, ractor_actors::RCounter, (0, None))
                .await
                .unwrap();
        let (proxy, hp) =
            ractor::Actor::spawn(None, ractor_actors::RForwardProxy, backend.clone())
                .await
                .unwrap();
        for _ in 0..1000 {
            let _ = ractor::call!(proxy, |tx| ractor_actors::RCounterMsg::Ask(1, tx)).unwrap();
        }
        let probe = AllocProbe::start();
        let t0 = Instant::now();
        for _ in 0..N {
            let _ = ractor::call!(proxy, |tx| ractor_actors::RCounterMsg::Ask(1, tx)).unwrap();
        }
        let d = t0.elapsed();
        let alloc_str = probe.format_per_op(N);
        println!(
            "  Ractor v0.16.6 (port cast) : {} ({d:?}) | {alloc_str}",
            fmt_rate(N, d)
        );
        proxy.stop(None);
        backend.stop(None);
        let _ = hp.await;
        let _ = hb.await;
    }
}

async fn bench_s10_spawn_stop_churn() {
    const N: u64 = 20_000;
    println!("\n### S10: Actor Spawn + Stop Churn ({N} actors)");

    // Taozi Tier A
    {
        let sys = ActorSystem::try_builder("s10_ta")
            .unwrap()
            .worker_count(4)
            .build();
        let t0 = Instant::now();
        let mut pids = Vec::with_capacity(N as usize);
        for _ in 0..N {
            pids.push(
                sys.spawn(
                    || taozi_actors::ClosedCounter {
                        count: 0,
                        target: 0,
                        done: None,
                    },
                    SpawnOptions::new().with_mailbox_capacity(8),
                )
                .await
                .unwrap(),
            );
        }
        for p in pids {
            p.stop();
        }
        sys.shutdown(Duration::from_secs(5)).await.unwrap();
        let d = t0.elapsed();
        println!("  Taozi Tier A (Shared)      : {} ({d:?})", fmt_rate(N, d));
    }

    // Taozi Tier B (Pinned)
    {
        let sys = ActorSystem::try_builder("s10_tb")
            .unwrap()
            .worker_count(2)
            .pinned_shards(4)
            .build();
        let t0 = Instant::now();
        let mut pids = Vec::with_capacity(N as usize);
        for i in 0..N {
            pids.push(
                sys.spawn_pinned(
                    ShardId((i % 4) as u16),
                    || taozi_actors::PinnedCounter {
                        count: Rc::new(Cell::new(0)),
                        target: 0,
                        done: None,
                    },
                    SpawnOptions::new().with_mailbox_capacity(8),
                )
                .await
                .unwrap(),
            );
        }
        for p in pids {
            p.stop();
        }
        sys.shutdown(Duration::from_secs(5)).await.unwrap();
        let d = t0.elapsed();
        println!("  Taozi Tier B (4 Shards)    : {} ({d:?})", fmt_rate(N, d));
    }

    // Kameo v0.22.2
    {
        let t0 = Instant::now();
        let mut actors = Vec::with_capacity(N as usize);
        for _ in 0..N {
            actors.push(kameo_actors::KCounter::spawn_with_mailbox(
                kameo_actors::KCounter {
                    count: 0,
                    target: 0,
                    done: None,
                },
                kmailbox::bounded(8),
            ));
        }
        for a in &actors {
            let _ = a.stop_gracefully().await;
        }
        for a in actors {
            let _ = a.wait_for_shutdown().await;
        }
        let d = t0.elapsed();
        println!("  Kameo v0.22.2              : {} ({d:?})", fmt_rate(N, d));
    }

    // Ractor v0.16.6
    {
        let t0 = Instant::now();
        let mut actors = Vec::with_capacity(N as usize);
        let mut handles = Vec::with_capacity(N as usize);
        for _ in 0..N {
            let (a, h) =
                ractor::Actor::spawn(None, ractor_actors::RCounter, (0, None))
                    .await
                    .unwrap();
            actors.push(a);
            handles.push(h);
        }
        for a in actors {
            a.stop(None);
        }
        for h in handles {
            let _ = h.await;
        }
        let d = t0.elapsed();
        println!("  Ractor v0.16.6             : {} ({d:?})", fmt_rate(N, d));
    }
}

async fn bench_s11_wide_tree_shutdown() {
    const N: usize = 100_000;
    println!("\n### S11: 100,000-Wide Supervision Tree Strict Reverse Shutdown");
    let sys = ActorSystem::try_builder("s11_wide")
        .unwrap()
        .worker_count(4)
        .build();
    let stopped = Arc::new(AtomicUsize::new(0));
    let (done_tx, done_rx) = oneshot::channel();
    let done_tx = std::sync::Mutex::new(Some(done_tx));
    let st_c = Arc::clone(&stopped);

    let t_spawn = Instant::now();
    let root = sys
        .spawn(
            move || taozi_actors::WideRoot {
                count: N,
                stopped: Arc::clone(&st_c),
                root_done: done_tx.lock().unwrap().take(),
            },
            SpawnOptions::new(),
        )
        .await
        .unwrap();
    let spawn_dur = t_spawn.elapsed();

    let t_stop = Instant::now();
    root.stop();
    done_rx.await.unwrap();
    let stop_dur = t_stop.elapsed();
    assert_eq!(stopped.load(Ordering::Acquire), N);
    println!(
        "  Taozi 100k Wide Tree       : spawn={spawn_dur:?} | reverse_shutdown={stop_dur:?} (gate < 500ms)"
    );
    sys.shutdown(Duration::from_secs(5)).await.unwrap();
}

async fn bench_s12_idle_100k_with_timers(mode: &str) {
    const N: usize = 100_000;
    println!("\n### S12: 100,000 Idle Actors with 60s Pending Timers ({mode})");

    let rss_before = read_vm_rss_kb();
    let t0 = Instant::now();
    match mode {
        "taozi" => {
            let sys = ActorSystem::try_builder("s12_taozi")
                .unwrap()
                .worker_count(4)
                .build();
            let mut pids = Vec::with_capacity(N);
            for _ in 0..N {
                pids.push(
                    sys.spawn(
                        || taozi_actors::IdleTimerActor,
                        SpawnOptions::new().with_mailbox_capacity(4),
                    )
                    .await
                    .unwrap(),
                );
            }
            let spawn_dur = t0.elapsed();
            // Yield briefly so newly spawned Kameo actor & timer tasks actually poll once before RSS read.
            tokio::time::sleep(Duration::from_millis(50)).await;
            let rss_after = read_vm_rss_kb();
            let delta_kb = rss_after.saturating_sub(rss_before);
            let bytes_per_actor = (delta_kb * 1024) / N as u64;
            println!(
                "  Taozi (sharded DelayQueue) : spawn={spawn_dur:?} | VmRSS delta={delta_kb} kB ({:.1} MiB) | ~{bytes_per_actor} B/actor | timer_tasks=4 (constant!)",
                delta_kb as f64 / 1024.0
            );
            drop(pids);
            sys.shutdown(Duration::from_secs(10)).await.unwrap();
        }
        "kameo" => {
            let mut actors = Vec::with_capacity(N);
            let mut timers = Vec::with_capacity(N);
            for _ in 0..N {
                let a = kameo_actors::KIdleTimer::spawn_with_mailbox(
                    kameo_actors::KIdleTimer,
                    kmailbox::bounded(4),
                );
                let a_c = a.clone();
                timers.push(tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_secs(60)).await;
                    let _ = a_c.tell(kameo_actors::KTick).await;
                }));
                actors.push(a);
            }
            let spawn_dur = t0.elapsed();
            // Yield briefly so newly spawned Kameo actor & timer tasks actually poll once before RSS read.
            tokio::time::sleep(Duration::from_millis(50)).await;
            let rss_after = read_vm_rss_kb();
            let delta_kb = rss_after.saturating_sub(rss_before);
            let bytes_per_actor = (delta_kb * 1024) / N as u64;
            println!(
                "  Kameo v0.22.2 (per-actor)  : spawn={spawn_dur:?} | VmRSS delta={delta_kb} kB ({:.1} MiB) | ~{bytes_per_actor} B/actor | tasks={}",
                delta_kb as f64 / 1024.0,
                N * 2
            );
            for t in timers {
                t.abort();
            }
            for a in actors {
                a.kill();
            }
        }
        "ractor" => {
            let mut actors = Vec::with_capacity(N);
            let mut handles = Vec::with_capacity(N);
            for _ in 0..N {
                let (a, h) = ractor::Actor::spawn(None, ractor_actors::RIdleTimer, ())
                    .await
                    .unwrap();
                actors.push(a);
                handles.push(h);
            }
            let spawn_dur = t0.elapsed();
            // Yield briefly so newly spawned Kameo actor & timer tasks actually poll once before RSS read.
            tokio::time::sleep(Duration::from_millis(50)).await;
            let rss_after = read_vm_rss_kb();
            let delta_kb = rss_after.saturating_sub(rss_before);
            let bytes_per_actor = (delta_kb * 1024) / N as u64;
            println!(
                "  Ractor v0.16.6 (send_after): spawn={spawn_dur:?} | VmRSS delta={delta_kb} kB ({:.1} MiB) | ~{bytes_per_actor} B/actor | tasks={}",
                delta_kb as f64 / 1024.0,
                N * 2
            );
            for a in actors {
                a.kill();
            }
            for h in handles {
                h.abort();
            }
        }
        _ => panic!("unknown s12 mode: {mode}"),
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let only = args
        .windows(2)
        .find(|w| w[0] == "--only")
        .map(|w| w[1].as_str());

    if let Some(target) = only {
        let target = target.to_owned();
        tokio::spawn(async move {
            match target.as_str() {
                "s01" => bench_s01_tell_single().await,
                "s02" => bench_s02_ask_single_and_allocs().await,
                "s03" => bench_s03_ask_sbo_string().await,
                "s04" => bench_s04_ping_pong().await,
                "s05" => bench_s05_thread_ring().await,
                "s06" => bench_s06_fanin_mpsc().await,
                "s07" => bench_s07_fanout_scatter().await,
                "s08" => bench_s08_parallel_ask_4x().await,
                "s09" => bench_s09_forward_chain().await,
                "s10" => bench_s10_spawn_stop_churn().await,
                "s11" => bench_s11_wide_tree_shutdown().await,
                "s12-taozi" => bench_s12_idle_100k_with_timers("taozi").await,
                "s12-kameo" => bench_s12_idle_100k_with_timers("kameo").await,
                "s12-ractor" => bench_s12_idle_100k_with_timers("ractor").await,
                "alloc-audit" => {
                    bench_s02_ask_single_and_allocs().await;
                    bench_s03_ask_sbo_string().await;
                    bench_s09_forward_chain().await;
                }
                other => panic!("unknown --only target: {other}"),
            }
        })
        .await
        .unwrap();
        return;
    }

    println!("=== Taozi Dual-Mode 12-Scenario Compare Suite (4 worker threads) ===");
    // Run inside a Tokio worker task (not `block_on`'s main-thread futex parker) so
    // Rust async callers match real server tasks and Go's `main()` goroutine fairly.
    tokio::spawn(async {
        bench_s01_tell_single().await;
        bench_s02_ask_single_and_allocs().await;
        bench_s03_ask_sbo_string().await;
        bench_s04_ping_pong().await;
        bench_s05_thread_ring().await;
        bench_s06_fanin_mpsc().await;
        bench_s07_fanout_scatter().await;
        bench_s08_parallel_ask_4x().await;
        bench_s09_forward_chain().await;
        bench_s10_spawn_stop_churn().await;
        bench_s11_wide_tree_shutdown().await;
    })
    .await
    .unwrap();
}
