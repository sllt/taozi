#![forbid(unsafe_code)]

//! JSON-serializable diagnostic DTOs and deterministic supervision tree layout
//! shared by the embedded Web Observer and Ratatui TUI.

use std::collections::{HashMap, HashSet};

use serde::Serialize;
use taozi::{
    ActorInspectReport, ActorMode, ActorStatsSnapshot, DeadlockCycle, DeadlockHop,
    PinnedShardSnapshot, SystemStatsSnapshot,
};

/// Maximum visual indentation depth before compacting tree prefixes (prevents `O(D^2)` string growth).
const MAX_TREE_INDENT_DEPTH: usize = 64;

/// JSON DTO for one live actor's metrics.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ActorStatsDto {
    pub pid: String,
    pub id: u64,
    pub path: Option<String>,
    pub type_name: String,
    pub tier: &'static str,
    pub shard: Option<u16>,
    pub parent_id: Option<u64>,
    pub children_ids: Vec<u64>,
    pub mailbox_len: usize,
    pub mailbox_capacity: usize,
    pub mailbox_pct: u8,
    pub sys_queue_len: usize,
    pub messages_processed: u64,
    pub restarts: u64,
    pub total_turn_nanos: u64,
    pub max_turn_nanos: u64,
    pub is_async_busy: bool,
}

impl From<&ActorStatsSnapshot> for ActorStatsDto {
    fn from(s: &ActorStatsSnapshot) -> Self {
        let (tier, shard) = match s.mode {
            ActorMode::Shared => ("shared", None),
            ActorMode::Pinned(id) => ("pinned", Some(id.0)),
        };
        let mailbox_pct = if s.mailbox_capacity == 0 || s.mailbox_len == 0 {
            0
        } else {
            u8::try_from(
                s.mailbox_len
                    .saturating_mul(100)
                    .saturating_div(s.mailbox_capacity)
                    .min(100),
            )
            .unwrap_or(100)
        };
        Self {
            pid: s.pid.to_string(),
            id: s.pid.id,
            path: s.path.clone(),
            type_name: s.type_name.to_owned(),
            tier,
            shard,
            parent_id: s.parent_pid.as_ref().map(|p| p.id),
            children_ids: s.children_pids.iter().map(|p| p.id).collect(),
            mailbox_len: s.mailbox_len,
            mailbox_capacity: s.mailbox_capacity,
            mailbox_pct,
            sys_queue_len: s.sys_queue_len,
            messages_processed: s.messages_processed,
            restarts: s.restarts,
            total_turn_nanos: s.total_turn_nanos,
            max_turn_nanos: s.max_turn_nanos,
            is_async_busy: s.is_async_busy,
        }
    }
}

/// JSON DTO for one Tier B (`Pinned`) core shard summary.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct PinnedShardDto {
    pub shard: u16,
    pub actor_count: usize,
    pub total_mailbox_len: usize,
    pub total_mailbox_capacity: usize,
    pub max_watermark_pct: u8,
    pub remote_wakeups: u64,
    pub local_fast_enqueues: u64,
}

impl From<&PinnedShardSnapshot> for PinnedShardDto {
    fn from(s: &PinnedShardSnapshot) -> Self {
        Self {
            shard: s.shard.0,
            actor_count: s.actor_count,
            total_mailbox_len: s.total_mailbox_len,
            total_mailbox_capacity: s.total_mailbox_capacity,
            max_watermark_pct: s.max_watermark_pct,
            remote_wakeups: s.remote_wakeups,
            local_fast_enqueues: s.local_fast_enqueues,
        }
    }
}

/// Flattened supervision tree row for both Web and TUI rendering.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct TreeRow {
    pub id: u64,
    pub depth: usize,
    pub prefix: String,
    pub label: String,
    pub tier: &'static str,
    pub shard: Option<u16>,
    pub mailbox_len: usize,
    pub mailbox_capacity: usize,
    pub messages_processed: u64,
    pub restarts: u64,
}

/// Complete JSON DTO for `/api/snapshot`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct SystemSnapshotDto {
    pub node_name: String,
    pub uptime_millis: u64,
    pub timing_enabled: bool,
    pub shared_worker_count: usize,
    pub shared_actor_count: usize,
    pub pinned_actor_count: usize,
    pub total_live_actors: usize,
    pub total_spawns: u64,
    pub total_stops: u64,
    pub total_restarts: u64,
    pub total_messages_processed: u64,
    pub pinned_shards: Vec<PinnedShardDto>,
    pub actors: Vec<ActorStatsDto>,
    pub supervision_tree: Vec<TreeRow>,
}

impl From<&SystemStatsSnapshot> for SystemSnapshotDto {
    fn from(snap: &SystemStatsSnapshot) -> Self {
        let supervision_tree = build_supervision_tree(&snap.actors);
        Self {
            node_name: snap.node_name.clone(),
            uptime_millis: snap.uptime_millis,
            timing_enabled: snap.timing_enabled,
            shared_worker_count: snap.shared_worker_count,
            shared_actor_count: snap.shared_actor_count,
            pinned_actor_count: snap.pinned_actor_count,
            total_live_actors: snap.total_live_actors,
            total_spawns: snap.total_spawns,
            total_stops: snap.total_stops,
            total_restarts: snap.total_restarts,
            total_messages_processed: snap.total_messages_processed,
            pinned_shards: snap.pinned_shards.iter().map(PinnedShardDto::from).collect(),
            actors: snap.actors.iter().map(ActorStatsDto::from).collect(),
            supervision_tree,
        }
    }
}

/// JSON DTO for a single hop in a detected sync wait cycle.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct DeadlockHopDto {
    pub pid: String,
    pub id: u64,
    pub path: Option<String>,
    pub type_name: String,
    pub tier: &'static str,
    pub shard: Option<u16>,
    pub waiting_millis: u64,
}

impl From<&DeadlockHop> for DeadlockHopDto {
    fn from(h: &DeadlockHop) -> Self {
        let (tier, shard) = match h.mode {
            ActorMode::Shared => ("shared", None),
            ActorMode::Pinned(s) => ("pinned", Some(s.0)),
        };
        Self {
            pid: h.pid.to_string(),
            id: h.pid.id,
            path: h.path.clone(),
            type_name: h.type_name.to_owned(),
            tier,
            shard,
            waiting_millis: h.waiting_millis,
        }
    }
}

/// JSON DTO for a detected deadlock cycle (`hops[i] -> hops[(i + 1) % len]`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct DeadlockCycleDto {
    pub hops: Vec<DeadlockHopDto>,
    pub summary: String,
}

impl From<&DeadlockCycle> for DeadlockCycleDto {
    fn from(c: &DeadlockCycle) -> Self {
        let hops: Vec<DeadlockHopDto> = c.hops.iter().map(DeadlockHopDto::from).collect();
        let mut parts: Vec<String> = hops
            .iter()
            .map(|h| {
                h.path
                    .clone()
                    .unwrap_or_else(|| format!("#{}({})", h.id, short_type_name(&h.type_name)))
            })
            .collect();
        if let Some(first) = parts.first().cloned() {
            parts.push(first);
        }
        let summary = parts.join(" -> ");
        Self { hops, summary }
    }
}

/// JSON DTO returned by `/api/inspect/:id`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ActorInspectDto {
    pub stats: ActorStatsDto,
    pub state_json: Option<String>,
    pub state: Option<serde_json::Value>,
}

impl From<&ActorInspectReport> for ActorInspectDto {
    fn from(rep: &ActorInspectReport) -> Self {
        let parsed = rep
            .state_json
            .as_deref()
            .and_then(|s| serde_json::from_str::<serde_json::Value>(s).ok());
        Self {
            stats: ActorStatsDto::from(&rep.stats),
            state_json: rep.state_json.clone(),
            state: parsed,
        }
    }
}

/// Shortens a fully-qualified Rust type path without mangling generic arguments
/// (e.g. `my_crate::book::Worker<std::string::String>` -> `Worker<std::string::String>`).
pub(crate) fn short_type_name(full: &str) -> &str {
    let head_end = full.find('<').unwrap_or(full.len());
    let head = &full[..head_end];
    let start = head.rfind("::").map_or(0, |pos| pos + 2);
    &full[start..]
}

struct TreeFrame {
    id: u64,
    depth: usize,
    is_last: bool,
    bars: Vec<bool>,
}

fn drain_tree_stack(
    stack: &mut Vec<TreeFrame>,
    visited: &mut HashSet<u64>,
    by_id: &HashMap<u64, &ActorStatsSnapshot>,
    children_map: &HashMap<u64, Vec<u64>>,
    rows: &mut Vec<TreeRow>,
) {
    while let Some(frame) = stack.pop() {
        if !visited.insert(frame.id) {
            continue;
        }
        let Some(&actor) = by_id.get(&frame.id) else {
            continue;
        };
        let (tier, shard) = match actor.mode {
            ActorMode::Shared => ("shared", None),
            ActorMode::Pinned(s) => ("pinned", Some(s.0)),
        };
        let prefix = format_tree_prefix(frame.depth, frame.is_last, &frame.bars);
        let label = actor
            .path
            .clone()
            .unwrap_or_else(|| format!("#{} {}", actor.pid.id, short_type_name(actor.type_name)));
        rows.push(TreeRow {
            id: actor.pid.id,
            depth: frame.depth,
            prefix,
            label,
            tier,
            shard,
            mailbox_len: actor.mailbox_len,
            mailbox_capacity: actor.mailbox_capacity,
            messages_processed: actor.messages_processed,
            restarts: actor.restarts,
        });

        if let Some(children) = children_map.get(&frame.id) {
            let len = children.len();
            for (i, &child_id) in children.iter().enumerate().rev() {
                if visited.contains(&child_id) {
                    continue;
                }
                let mut child_bars = frame.bars.clone();
                if frame.depth > 0 && child_bars.len() < MAX_TREE_INDENT_DEPTH {
                    child_bars.push(!frame.is_last);
                }
                stack.push(TreeFrame {
                    id: child_id,
                    depth: frame.depth + 1,
                    is_last: i + 1 == len,
                    bars: child_bars,
                });
            }
        }
    }
}

/// Builds a deterministic, strictly `O(N)`, iterative (zero recursion stack overflow),
/// cycle-safe visual supervision tree from actor snapshots.
pub fn build_supervision_tree(actors: &[ActorStatsSnapshot]) -> Vec<TreeRow> {
    let by_id: HashMap<u64, &ActorStatsSnapshot> = actors.iter().map(|a| (a.pid.id, a)).collect();

    // `O(N)` edge deduplication preserving child creation order.
    let mut seen_edges: HashSet<(u64, u64)> = HashSet::with_capacity(actors.len());
    let mut children_map: HashMap<u64, Vec<u64>> = HashMap::new();
    for actor in actors {
        for cpid in &actor.children_pids {
            if by_id.contains_key(&cpid.id) && seen_edges.insert((actor.pid.id, cpid.id)) {
                children_map.entry(actor.pid.id).or_default().push(cpid.id);
            }
        }
        if let Some(ref ppid) = actor.parent_pid
            && by_id.contains_key(&ppid.id)
            && seen_edges.insert((ppid.id, actor.pid.id))
        {
            children_map.entry(ppid.id).or_default().push(actor.pid.id);
        }
    }

    let mut roots: Vec<u64> = actors
        .iter()
        .filter(|a| {
            a.parent_pid
                .as_ref()
                .is_none_or(|p| !by_id.contains_key(&p.id))
        })
        .map(|a| a.pid.id)
        .collect();
    roots.sort_unstable();

    let mut visited = HashSet::with_capacity(actors.len());
    let mut rows = Vec::with_capacity(actors.len());
    let mut stack: Vec<TreeFrame> = Vec::with_capacity(roots.len().max(16));
    let root_count = roots.len();
    for (idx, root_id) in roots.into_iter().enumerate().rev() {
        stack.push(TreeFrame {
            id: root_id,
            depth: 0,
            is_last: idx + 1 == root_count,
            bars: Vec::new(),
        });
    }

    drain_tree_stack(&mut stack, &mut visited, &by_id, &children_map, &mut rows);

    // Include any actors left unvisited (e.g. concurrent snapshot skew).
    for actor in actors {
        if !visited.contains(&actor.pid.id) {
            stack.push(TreeFrame {
                id: actor.pid.id,
                depth: 0,
                is_last: true,
                bars: Vec::new(),
            });
            drain_tree_stack(&mut stack, &mut visited, &by_id, &children_map, &mut rows);
        }
    }

    rows
}

fn format_tree_prefix(depth: usize, is_last: bool, bars: &[bool]) -> String {
    if depth == 0 {
        return String::new();
    }
    let mut out = String::with_capacity(bars.len().saturating_mul(4) + 12);
    for &has_more in bars {
        if has_more {
            out.push_str("│  ");
        } else {
            out.push_str("   ");
        }
    }
    if depth > MAX_TREE_INDENT_DEPTH {
        out.push_str("… ");
    }
    if is_last {
        out.push_str("└─ ");
    } else {
        out.push_str("├─ ");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn short_type_name_preserves_generics() {
        assert_eq!(short_type_name("my_crate::book::OrderBook"), "OrderBook");
        assert_eq!(
            short_type_name("my_crate::Worker<std::string::String>"),
            "Worker<std::string::String>"
        );
        assert_eq!(short_type_name("Plain"), "Plain");
    }
}
