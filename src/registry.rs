#![forbid(unsafe_code)]

//! Thin-pointer 32-shard Copy-on-Write sparse page-table `PidRegistry`.
//!
//! - 32 independent shards (`id - 1` striped by low 5 bits) for write concurrency.
//! - Sparse pages of 256 lock-free `ArcSwapOption` slots per page.
//! - `published` release/acquire barrier so half-initialized actors are invisible
//!   to external lookups until `on_start` succeeds.
//! - Single empty-page anti-thrashing cache per shard (`cached_empty_page`).
//! - `TypeId` verification on typed lookups.
//! - All dropped entries and replaced page tables are dropped strictly outside
//!   shard writer mutexes.

use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};

use arc_swap::{ArcSwap, ArcSwapOption};

use crate::addr::Pid;
use crate::diagnostics::{InspectError, RawActorDiag};
use crate::error::StopReason;
use crate::supervision::{AddLinkError, ChildExitEvent};
use crate::traits::{MonitorRef, Signal};

/// Number of independent shards in `PidRegistry`.
pub const REGISTRY_SHARDS: usize = 32;

/// Number of slots per sparse page.
pub const REGISTRY_PAGE_SIZE: usize = 256;

/// Type-erased process control interface stored in [`PidRegistry`].
pub(crate) trait ErasedProcess: Any + Send + Sync + 'static {
    fn actor_type_id(&self) -> TypeId;
    fn process_pid(&self) -> Option<Pid> {
        None
    }
    fn stop(&self, reason: StopReason);
    /// Returns `Arc<EndpointBox<A>>` erased as `Arc<dyn Any + Send + Sync>` so
    /// [`ActorRef<A>`](crate::handle::ActorRef) resolves both Tier A (`Send`)
    /// and Tier B (`!Send`) actors uniformly without requiring `A: Send`.
    fn as_endpoint_box(self: Arc<Self>) -> Arc<dyn Any + Send + Sync>;

    // --- L2.3 Observation hooks (default no-op for unit-test dummy procs) ---
    fn add_monitor(&self, _mref: MonitorRef, _watcher: Weak<dyn ErasedProcess>) -> Option<StopReason> {
        None
    }
    fn remove_monitor(&self, _mref: MonitorRef) {}
    fn add_link(
        &self,
        _peer_pid: Pid,
        _peer: Weak<dyn ErasedProcess>,
    ) -> Result<(), AddLinkError> {
        Ok(())
    }
    fn add_remote_inbound_link(
        &self,
        _peer_pid: Pid,
        _token: u64,
        _peer: Weak<dyn ErasedProcess>,
    ) -> Result<(), AddLinkError> {
        Ok(())
    }
    fn remove_link(&self, _peer_pid: &Pid) -> bool {
        false
    }
    fn remove_link_by_token(&self, _peer_pid: &Pid, _token: u64) -> bool {
        false
    }
    fn deliver_signal(&self, _sig: Signal) {}
    fn deliver_link_exit(&self, _from_pid: Pid, _reason: StopReason) {}

    // --- L2.2 Supervision hooks ---
    fn on_child_exited(&self, _ev: ChildExitEvent) {}
    fn mark_unresponsive(&self) {}
    /// Attempts to terminate an idle leaf Tier A actor inline on the supervisor's
    /// reverse-shutdown task (zero thread hops for 100k-wide trees). Returns `true`
    /// if terminated inline; returns `false` if active, pinned, or non-leaf.
    fn try_terminate_idle_leaf_inline(&self, _reason: &StopReason) -> bool {
        false
    }

    // --- O1.1 Diagnostics & Serial-Boundary Inspector hooks ---
    fn diag_snapshot(&self) -> Option<RawActorDiag> {
        None
    }
    fn request_inspect(
        &self,
    ) -> Result<tokio::sync::oneshot::Receiver<Option<String>>, InspectError> {
        Err(InspectError::TargetStopped)
    }
}

struct RegistryEntry {
    id: u64,
    type_id: TypeId,
    published: AtomicBool,
    process: Arc<dyn ErasedProcess>,
}

struct Page {
    slots: Box<[ArcSwapOption<RegistryEntry>; REGISTRY_PAGE_SIZE]>,
}

impl Page {
    fn new() -> Self {
        let slots: Vec<ArcSwapOption<RegistryEntry>> = (0..REGISTRY_PAGE_SIZE)
            .map(|_| ArcSwapOption::empty())
            .collect();
        let boxed: Box<[ArcSwapOption<RegistryEntry>; REGISTRY_PAGE_SIZE]> = slots
            .into_boxed_slice()
            .try_into()
            .unwrap_or_else(|_| unreachable!("exact page size"));
        Self { slots: boxed }
    }
}

/// Sorted sparse page directory copied on write when pages are added/removed.
type PageDir = Vec<(u64, Arc<Page>)>;

struct ShardWriter {
    pages: PageDir,
    live_counts: HashMap<u64, usize>,
    cached_empty_page: Option<Arc<Page>>,
}

struct RegistryShard {
    dir: ArcSwap<PageDir>,
    writer: Mutex<ShardWriter>,
}

impl RegistryShard {
    fn new() -> Self {
        Self {
            dir: ArcSwap::from_pointee(Vec::new()),
            writer: Mutex::new(ShardWriter {
                pages: Vec::new(),
                live_counts: HashMap::new(),
                cached_empty_page: None,
            }),
        }
    }

    #[inline]
    fn find_page(dir: &PageDir, page_id: u64) -> Option<&Arc<Page>> {
        dir.binary_search_by_key(&page_id, |(pid, _)| *pid)
            .ok()
            .map(|idx| &dir[idx].1)
    }
}

#[inline]
const fn decode_id(id: u64) -> Option<(usize, u64, usize)> {
    if id == 0 {
        return None;
    }
    let idx = id - 1;
    let shard = (idx & 31) as usize;
    let local = idx >> 5;
    let page_id = local >> 8;
    let slot = (local & 255) as usize;
    Some((shard, page_id, slot))
}

/// Lock-free read, 32-shard `CoW` sparse page-table registry mapping local
/// incarnation IDs (`1..=u64::MAX`) to live processes.
pub(crate) struct PidRegistry {
    next_id: AtomicU64,
    live_total: AtomicUsize,
    shards: Box<[RegistryShard; REGISTRY_SHARDS]>,
}

impl PidRegistry {
    pub(crate) fn new() -> Self {
        let shards: Vec<RegistryShard> = (0..REGISTRY_SHARDS)
            .map(|_| RegistryShard::new())
            .collect();
        let boxed: Box<[RegistryShard; REGISTRY_SHARDS]> = shards
            .into_boxed_slice()
            .try_into()
            .unwrap_or_else(|_| unreachable!("exact shard count"));
        Self {
            next_id: AtomicU64::new(1),
            live_total: AtomicUsize::new(0),
            shards: boxed,
        }
    }

    /// Allocates a strictly monotonic non-zero incarnation ID (`1..=u64::MAX`).
    ///
    /// # Panics
    ///
    /// Panics if the 64-bit ID space is exhausted (never wraps).
    #[inline]
    pub(crate) fn alloc_id(&self) -> u64 {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        assert!(id != 0 && id != u64::MAX, "PidRegistry u64 ID space exhausted");
        id
    }

    /// Inserts an entry with `published = false` (invisible to public lookups
    /// until [`Self::publish`] is called).
    pub(crate) fn insert_unpublished(&self, id: u64, process: Arc<dyn ErasedProcess>) {
        let (shard_idx, page_id, slot_idx) =
            decode_id(id).expect("PidRegistry ID must be non-zero");
        let type_id = process.actor_type_id();
        let entry = Arc::new(RegistryEntry {
            id,
            type_id,
            published: AtomicBool::new(false),
            process,
        });

        let shard = &self.shards[shard_idx];
        let old_dir;
        let old_slot;
        {
            let mut w = shard
                .writer
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let page = if let Some(existing) = RegistryShard::find_page(&w.pages, page_id) {
                old_dir = None;
                Arc::clone(existing)
            } else {
                let fresh = w
                    .cached_empty_page
                    .take()
                    .unwrap_or_else(|| Arc::new(Page::new()));
                let pos = w
                    .pages
                    .binary_search_by_key(&page_id, |(pid, _)| *pid)
                    .expect_err("page_id must not already exist");
                w.pages.insert(pos, (page_id, Arc::clone(&fresh)));
                let snapshot = Arc::new(w.pages.clone());
                old_dir = Some(shard.dir.swap(snapshot));
                fresh
            };

            old_slot = page.slots[slot_idx].swap(Some(entry));
            *w.live_counts.entry(page_id).or_insert(0) += 1;
        }
        // Drop any displaced values strictly outside the shard mutex.
        drop(old_slot);
        drop(old_dir);
        self.live_total.fetch_add(1, Ordering::AcqRel);
    }

    /// Flips the entry's `published` barrier to `true` (`Release`), making it
    /// visible to lock-free readers.
    pub(crate) fn publish(&self, id: u64) -> bool {
        let Some((shard_idx, page_id, slot_idx)) = decode_id(id) else {
            return false;
        };
        let dir = self.shards[shard_idx].dir.load();
        if let Some(page) = RegistryShard::find_page(&dir, page_id) {
            let guard = page.slots[slot_idx].load();
            if let Some(entry) = guard.as_ref()
                && entry.id == id
            {
                entry.published.store(true, Ordering::Release);
                return true;
            }
        }
        false
    }

    /// Lock-free lookup of a published erased process by incarnation ID.
    #[inline]
    pub(crate) fn get(&self, id: u64) -> Option<Arc<dyn ErasedProcess>> {
        let (shard_idx, page_id, slot_idx) = decode_id(id)?;
        let dir = self.shards[shard_idx].dir.load();
        let page = RegistryShard::find_page(&dir, page_id)?;
        let guard = page.slots[slot_idx].load();
        let entry = guard.as_ref()?;
        if entry.id == id && entry.published.load(Ordering::Acquire) {
            Some(Arc::clone(&entry.process))
        } else {
            None
        }
    }

    /// Lock-free lookup including still-initializing (unpublished) local processes
    /// so `ctx.monitor`/`ctx.link` immediately after `spawn_child_pinned` or inside
    /// `on_start` attach to the live `ObserveState` without spurious `Down`/`noproc`.
    #[inline]
    pub(crate) fn get_for_observe(&self, id: u64) -> Option<Arc<dyn ErasedProcess>> {
        let (shard_idx, page_id, slot_idx) = decode_id(id)?;
        let dir = self.shards[shard_idx].dir.load();
        let page = RegistryShard::find_page(&dir, page_id)?;
        let guard = page.slots[slot_idx].load();
        let entry = guard.as_ref()?;
        if entry.id == id {
            Some(Arc::clone(&entry.process))
        } else {
            None
        }
    }

    /// Lock-free lookup with `TypeId` verification.
    #[inline]
    pub(crate) fn get_typed(&self, id: u64, expected_type: TypeId) -> Option<Arc<dyn ErasedProcess>> {
        let (shard_idx, page_id, slot_idx) = decode_id(id)?;
        let dir = self.shards[shard_idx].dir.load();
        let page = RegistryShard::find_page(&dir, page_id)?;
        let guard = page.slots[slot_idx].load();
        let entry = guard.as_ref()?;
        if entry.id == id
            && entry.type_id == expected_type
            && entry.published.load(Ordering::Acquire)
        {
            Some(Arc::clone(&entry.process))
        } else {
            None
        }
    }

    /// Removes `id` from the registry, caching at most one empty page per shard
    /// to avoid page allocation thrashing. Drops displaced structures strictly
    /// outside the shard lock.
    pub(crate) fn remove(&self, id: u64) -> Option<Arc<dyn ErasedProcess>> {
        let (shard_idx, page_id, slot_idx) = decode_id(id)?;
        let shard = &self.shards[shard_idx];

        let removed_entry;
        let old_dir;
        let extra_empty_page;
        {
            let mut w = shard
                .writer
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Ok(pos) = w.pages.binary_search_by_key(&page_id, |(pid, _)| *pid) else {
                return None;
            };
            let page = &w.pages[pos].1;
            // Verify entry matches `id` before removing.
            let current = page.slots[slot_idx].load();
            if current.as_ref().is_none_or(|e| e.id != id) {
                return None;
            }
            drop(current);
            removed_entry = page.slots[slot_idx].swap(None);

            let became_empty = if let Some(cnt) = w.live_counts.get_mut(&page_id) {
                *cnt = cnt.saturating_sub(1);
                *cnt == 0
            } else {
                false
            };

            if became_empty {
                w.live_counts.remove(&page_id);
                let (_, empty_page) = w.pages.remove(pos);
                let snapshot = Arc::new(w.pages.clone());
                old_dir = Some(shard.dir.swap(snapshot));
                if w.cached_empty_page.is_none() {
                    w.cached_empty_page = Some(empty_page);
                    extra_empty_page = None;
                } else {
                    extra_empty_page = Some(empty_page);
                }
            } else {
                old_dir = None;
                extra_empty_page = None;
            }
        }

        // Drop all CoW directory/page remnants strictly outside the mutex.
        drop(old_dir);
        drop(extra_empty_page);

        if let Some(entry) = removed_entry {
            self.live_total.fetch_sub(1, Ordering::AcqRel);
            Some(Arc::clone(&entry.process))
        } else {
            None
        }
    }

    /// Returns the number of currently registered (published or unpublished) entries.
    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.live_total.load(Ordering::Acquire)
    }

    /// Snapshots all currently published live processes completely lock-free
    /// (used by read-side diagnostics without contending on writer mutexes).
    pub(crate) fn collect_live_processes(&self) -> Vec<Arc<dyn ErasedProcess>> {
        let mut out = Vec::with_capacity(self.len());
        for shard in self.shards.iter() {
            let dir = shard.dir.load();
            for (_, page) in dir.iter() {
                for slot in page.slots.iter() {
                    let guard = slot.load();
                    if let Some(entry) = guard.as_ref()
                        && entry.published.load(Ordering::Acquire)
                    {
                        out.push(Arc::clone(&entry.process));
                    }
                }
            }
        }
        out
    }

    /// Snapshots all currently registered processes (used during system shutdown).
    pub(crate) fn snapshot_all(&self) -> Vec<Arc<dyn ErasedProcess>> {
        let mut out = Vec::with_capacity(self.len());
        for shard in self.shards.iter() {
            let dir = shard.dir.load();
            for (_, page) in dir.iter() {
                for slot in page.slots.iter() {
                    let guard = slot.load();
                    if let Some(entry) = guard.as_ref() {
                        out.push(Arc::clone(&entry.process));
                    }
                }
            }
        }
        out
    }

    #[cfg(test)]
    fn shard_page_and_cache_counts(&self, shard_idx: usize) -> (usize, bool) {
        let w = self.shards[shard_idx].writer.lock().unwrap();
        (w.pages.len(), w.cached_empty_page.is_some())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct DummyProc {
        type_id: TypeId,
    }

    impl DummyProc {
        fn new(type_id: TypeId) -> Arc<Self> {
            Arc::new(Self { type_id })
        }
    }

    impl ErasedProcess for DummyProc {
        fn actor_type_id(&self) -> TypeId {
            self.type_id
        }
        fn stop(&self, _reason: StopReason) {}
        fn as_endpoint_box(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
            self
        }
    }

    struct ActorA;
    struct ActorB;

    #[test]
    fn published_barrier_and_type_id_check() {
        let reg = PidRegistry::new();
        let id = reg.alloc_id();
        assert_eq!(id, 1);

        let proc = DummyProc::new(TypeId::of::<ActorA>());
        reg.insert_unpublished(id, proc);
        assert_eq!(reg.len(), 1);

        // Unpublished entry MUST be invisible to public lookups.
        assert!(reg.get(id).is_none());
        assert!(reg.get_typed(id, TypeId::of::<ActorA>()).is_none());

        assert!(reg.publish(id));
        assert!(reg.get(id).is_some());
        assert!(reg.get_typed(id, TypeId::of::<ActorA>()).is_some());
        assert!(reg.get_typed(id, TypeId::of::<ActorB>()).is_none());

        assert!(reg.remove(id).is_some());
        assert_eq!(reg.len(), 0);
        assert!(reg.get(id).is_none());
    }

    #[test]
    fn sparse_pages_and_single_empty_page_anti_thrashing_cache() {
        let reg = PidRegistry::new();

        // Pick two IDs on shard 0 residing in page 0 and page 1.
        let id_p0 = 1; // idx 0 -> shard 0, local 0 -> page 0, slot 0
        let id_p1 = 1 + (REGISTRY_SHARDS as u64) * (REGISTRY_PAGE_SIZE as u64); // shard 0, page 1, slot 0
        assert_eq!(decode_id(id_p0), Some((0, 0, 0)));
        assert_eq!(decode_id(id_p1), Some((0, 1, 0)));

        reg.insert_unpublished(id_p0, DummyProc::new(TypeId::of::<ActorA>()));
        reg.insert_unpublished(id_p1, DummyProc::new(TypeId::of::<ActorA>()));
        reg.publish(id_p0);
        reg.publish(id_p1);
        assert_eq!(reg.shard_page_and_cache_counts(0), (2, false));

        // Removing page 0 caches the single empty page.
        assert!(reg.remove(id_p0).is_some());
        assert_eq!(reg.shard_page_and_cache_counts(0), (1, true));

        // Removing page 1 keeps cache size at 1 (drops the excess empty page).
        assert!(reg.remove(id_p1).is_some());
        assert_eq!(reg.shard_page_and_cache_counts(0), (0, true));

        // Inserting into page 2 reuses the cached empty page!
        let id_p2 = 1 + 2 * (REGISTRY_SHARDS as u64) * (REGISTRY_PAGE_SIZE as u64);
        reg.insert_unpublished(id_p2, DummyProc::new(TypeId::of::<ActorA>()));
        reg.publish(id_p2);
        assert_eq!(reg.shard_page_and_cache_counts(0), (1, false));
        assert!(reg.get(id_p2).is_some());
    }

    #[test]
    fn concurrent_inserts_lookups_and_removals() {
        let reg = Arc::new(PidRegistry::new());
        let mut handles = Vec::new();
        for _ in 0..4 {
            let r = Arc::clone(&reg);
            handles.push(std::thread::spawn(move || {
                let mut ids = Vec::with_capacity(200);
                for _ in 0..200 {
                    let id = r.alloc_id();
                    r.insert_unpublished(id, DummyProc::new(TypeId::of::<ActorA>()));
                    assert!(r.publish(id));
                    assert!(r.get_typed(id, TypeId::of::<ActorA>()).is_some());
                    ids.push(id);
                }
                for id in ids {
                    assert!(r.remove(id).is_some());
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(reg.len(), 0);
        assert!(reg.snapshot_all().is_empty());
    }
}
