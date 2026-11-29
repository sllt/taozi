#![forbid(unsafe_code)]

//! Observability example (`TracingObserver` + embedded `WebObserverServer`):
//! - Pass `--demo` to run a non-interactive self-check against `/api/snapshot` and `/api/inspect/{id}`
//!   and exit cleanly (used in CI).
//! - Run without arguments to serve the live Web dashboard on `http://127.0.0.1:8088` until Ctrl+C.

use std::cell::RefCell;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use taozi::prelude::*;
use taozi_observer::{TracingObserver, WebObserverConfig, WebObserverServer};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[derive(Actor)]
#[actor(inspect = Self::inspect_json)]
pub struct PinnedLedger {
    symbol: String,
    entries: Rc<RefCell<Vec<u64>>>,
}

impl PinnedLedger {
    #[allow(clippy::unnecessary_wraps)]
    fn inspect_json(&self) -> Option<String> {
        let entries = self.entries.borrow();
        Some(
            serde_json::json!({
                "symbol": self.symbol,
                "count": entries.len(),
                "last": entries.last().copied(),
            })
            .to_string(),
        )
    }
}

#[messages]
impl PinnedLedger {
    pub fn record(&mut self, amount: u64) -> usize {
        let mut guard = self.entries.borrow_mut();
        guard.push(amount);
        guard.len()
    }
}

async fn http_get(addr: SocketAddr, path: &str) -> Result<String, Box<dyn std::error::Error>> {
    let mut stream = TcpStream::connect(addr).await?;
    let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await?;
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await?;
    let text = String::from_utf8(raw)?;
    let (_, body) = text.split_once("\r\n\r\n").unwrap_or(("", ""));
    Ok(body.to_owned())
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let demo_mode = std::env::args().any(|a| a == "--demo");

    let observer = Arc::new(TracingObserver::new());
    let sys = ActorSystem::try_builder("observer_demo")?
        .worker_count(2)
        .pinned_shards(2)
        .observer_hook(Arc::clone(&observer) as Arc<dyn taozi::ObserverHook>)
        .build();

    let ledger = sys
        .spawn_pinned(
            ShardId(0),
            || PinnedLedger {
                symbol: String::from("ETH-USD"),
                entries: Rc::new(RefCell::new(Vec::new())),
            },
            SpawnOptions::new().with_name("ledger_eth"),
        )
        .await?;

    assert_eq!(ledger.call(Record { amount: 3_200 }).await?, 1);
    assert_eq!(ledger.call(Record { amount: 3_250 }).await?, 2);

    let port = if demo_mode { 0 } else { 8088 };
    let bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
    let web = WebObserverServer::start(sys.clone(), WebObserverConfig::new(bind)).await?;
    println!("Taozi Web Observer listening at {}", web.url());

    if demo_mode {
        let snapshot_body = http_get(web.local_addr(), "/api/snapshot").await?;
        let inspect_body =
            http_get(web.local_addr(), &format!("/api/inspect/{}", ledger.pid().id)).await?;
        let snap: serde_json::Value = serde_json::from_str(&snapshot_body)?;
        let insp: serde_json::Value = serde_json::from_str(&inspect_body)?;
        println!(
            "Demo probe OK: node={}, pinned_actors={}, inspected_state={}",
            snap["node_name"], snap["pinned_actor_count"], insp["state"]
        );
        assert_eq!(insp["state"]["symbol"], "ETH-USD");
        assert_eq!(insp["state"]["count"], 2);
    } else {
        println!("Press Ctrl+C to shut down.");
        tokio::signal::ctrl_c().await?;
    }

    web.shutdown().await;
    sys.shutdown(Duration::from_secs(3)).await?;
    Ok(())
}
