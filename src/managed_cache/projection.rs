use std::{borrow::Borrow, marker::PhantomData};

use super::{CacheLookupFailure, ManagedCache};
use crate::hydration::{CacheLookupSuccess, Hydrator};

/// A keyed read view over a managed cache containing a single snapshot at key `()`.
///
/// The inner cache owns hydration, freshness, stale policy, and storage. Each lookup obtains one
/// snapshot and projects a record from it; this view keeps no per-record cache or freshness state.
/// With an `Arc<HashMap<K, V>>` snapshot, publication replaces the entire table while existing
/// readers retain their original immutable snapshot. No incarnation counter is needed because
/// records are never retained independently of the snapshot that supplied their freshness.
///
/// Missing records in fresh snapshots return [`CacheLookupFailure::NotFound`] without another
/// fetch. Missing records in stale snapshots return [`CacheLookupFailure::NotValid`]: an outdated
/// table cannot establish current absence, even when the inner cache permits stale values.
/// Lookup metadata describes the snapshot operation, not a separate per-record cache.
///
/// Pull and polling hydrators can both back the inner cache. Polling begins tracking the snapshot
/// on the first lookup (even if that record is absent). For source-call coalescing, wrap the source
/// in [`CoalescingSourceOfRecord`][crate::source_of_record::concurrent::CoalescingSourceOfRecord]:
/// every fetch then shares the same ordinary unit key and the whole snapshot result.
///
/// There is deliberately no per-record `stop_tracking`: removing a view key must not discard the
/// shared table. [`Self::flush_snapshot`] explicitly releases the whole snapshot, using the inner
/// cache's normal cleanup semantics. A later lookup rehydrates it.
///
/// # Example
///
/// Given a catalog source with `Key = ()` and `Value = Arc<HashMap<u32, String>>`, expose ordinary
/// keyed reads without a second store. The source's trait implementation is omitted here.
/// Run `cargo run --example snapshot_projection` for a complete example covering pull, polling,
/// incarnation-based freshness, concurrent readers, deletions, stale fallback, and snapshot cleanup.
///
/// ```
/// use std::{collections::HashMap, sync::Arc};
/// use cache_browns::{
///     managed_cache::{InvalidCacheEntryBehavior, ManagedCache, projection::ProjectedCache},
///     source_of_record::concurrent::CoalescingSourceOfRecord,
/// };
/// # use std::borrow::Borrow;
/// # use cache_browns::source_of_record::SourceOfRecord;
/// # struct Catalog;
/// # impl SourceOfRecord for Catalog {
/// #     type Key = ();
/// #     type Value = Arc<HashMap<u32, String>>;
/// #     async fn retrieve<Q: Borrow<()> + Sync>(&self, _: &Q) -> Option<Self::Value> {
/// #         Some(Arc::new(HashMap::from([(1, "first".into()), (2, "second".into())])))
/// #     }
/// #     async fn is_valid(&self, _: &(), _: &Self::Value) -> bool { true }
/// # }
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let snapshots = ManagedCache::memory(
///     CoalescingSourceOfRecord::new(Catalog),
///     InvalidCacheEntryBehavior::ReturnNotValid,
/// );
/// let mut records = ProjectedCache::new(
///     snapshots,
///     |table: &Arc<HashMap<u32, String>>, key: &u32| table.get(key).cloned(),
/// );
/// assert_eq!(records.get(&1).await.unwrap().into_inner(), "first");
/// assert_eq!(records.get(&2).await.unwrap().into_inner(), "second");
/// # }
/// ```
pub struct ProjectedCache<H, F, K, V> {
    snapshots: ManagedCache<H>,
    project: F,
    types: PhantomData<fn(K) -> V>,
}

impl<H, F: Clone, K, V> Clone for ProjectedCache<H, F, K, V> {
    fn clone(&self) -> Self {
        Self {
            snapshots: self.snapshots.clone(),
            project: self.project.clone(),
            types: PhantomData,
        }
    }
}

impl<H, F, K, V> ProjectedCache<H, F, K, V>
where
    H: Hydrator<Key = ()>,
    V: Clone,
    F: Fn(&H::Value, &K) -> Option<V>,
{
    pub fn new(snapshots: ManagedCache<H>, project: F) -> Self {
        Self {
            snapshots,
            project,
            types: PhantomData,
        }
    }

    /// Read one record from one snapshot, preserving its lookup classification.
    pub async fn get<Q: Borrow<K> + Sync>(
        &mut self,
        key: &Q,
    ) -> Result<CacheLookupSuccess<V>, CacheLookupFailure> {
        let result = self.snapshots.get(&()).await?;
        let project = |snapshot| (self.project)(snapshot, key.borrow());
        match result {
            CacheLookupSuccess::Miss(snapshot) => project(&snapshot)
                .map(CacheLookupSuccess::Miss)
                .ok_or(CacheLookupFailure::NotFound),
            CacheLookupSuccess::Refresh(snapshot) => project(&snapshot)
                .map(CacheLookupSuccess::Refresh)
                .ok_or(CacheLookupFailure::NotFound),
            CacheLookupSuccess::Hit(snapshot) => project(&snapshot)
                .map(CacheLookupSuccess::Hit)
                .ok_or(CacheLookupFailure::NotFound),
            CacheLookupSuccess::Stale(snapshot) => project(&snapshot)
                .map(CacheLookupSuccess::Stale)
                .ok_or(CacheLookupFailure::NotValid),
        }
    }

    /// Release the entire shared snapshot, not an individual projected record.
    pub async fn flush_snapshot(&self) -> H::FlushResultIterator {
        self.snapshots.flush().await
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashMap,
        sync::{
            Arc, Mutex,
            atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
        },
        time::Duration,
    };

    use tokio::sync::Notify;

    use super::*;
    use crate::{
        hydration::{polling::PollingHydrator, pull::PullHydrator},
        managed_cache::InvalidCacheEntryBehavior,
        source_of_record::{
            SourceOfRecord,
            concurrent::{CoalescingSourceOfRecord, ConcurrencyLimitedSourceOfRecord},
            ttl::{TtlRecord, TtlSourceOfRecord},
        },
        store::memory::MemoryStore,
    };

    type Table = Arc<HashMap<u32, u32>>;

    struct State {
        table: Mutex<Option<Table>>,
        valid: AtomicBool,
        calls: AtomicUsize,
        gate: Option<Arc<Gate>>,
    }

    #[derive(Default)]
    struct Gate {
        started: Notify,
        release: Notify,
    }

    #[derive(Clone)]
    struct Catalog(Arc<State>);

    impl Catalog {
        fn new() -> Self {
            Self(Arc::new(State {
                table: Mutex::new(Some(Arc::new(HashMap::from([(1, 10), (2, 20)])))),
                valid: AtomicBool::new(true),
                calls: AtomicUsize::new(0),
                gate: None,
            }))
        }

        fn replace(&self, table: Option<HashMap<u32, u32>>) {
            *self.0.table.lock().unwrap() = table.map(Arc::new);
        }
    }

    impl SourceOfRecord for Catalog {
        type Key = ();
        type Value = Table;

        async fn retrieve<Q: Borrow<()> + Sync>(&self, _: &Q) -> Option<Table> {
            self.0.calls.fetch_add(1, SeqCst);
            if let Some(gate) = &self.0.gate {
                gate.started.notify_one();
                gate.release.notified().await;
            }
            self.0.table.lock().unwrap().clone()
        }

        async fn is_valid(&self, _: &(), _: &Table) -> bool {
            self.0.valid.load(SeqCst)
        }
    }

    fn select(table: &Table, key: &u32) -> Option<u32> {
        table.get(key).copied()
    }

    async fn bounded<F: std::future::Future>(future: F) -> F::Output {
        tokio::time::timeout(Duration::from_secs(5), future)
            .await
            .expect("projection timed out")
    }

    #[tokio::test]
    async fn sibling_reads_and_missing_keys_reuse_one_snapshot_and_cleanup_is_shared() {
        let source = Catalog::new();
        let snapshots =
            ManagedCache::memory(source.clone(), InvalidCacheEntryBehavior::ReturnNotValid);
        let mut view = ProjectedCache::new(snapshots, select);
        let mut other = view.clone();

        assert_eq!(view.get(&1).await.unwrap(), CacheLookupSuccess::Miss(10));
        assert_eq!(other.get(&2).await.unwrap(), CacheLookupSuccess::Hit(20));
        assert!(matches!(
            view.get(&3).await,
            Err(CacheLookupFailure::NotFound)
        ));
        assert!(matches!(
            view.get(&3).await,
            Err(CacheLookupFailure::NotFound)
        ));
        assert_eq!(source.0.calls.load(SeqCst), 1);
        assert_eq!(
            view.flush_snapshot()
                .await
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            vec![()]
        );
        assert_eq!(other.get(&2).await.unwrap(), CacheLookupSuccess::Miss(20));
        assert_eq!(source.0.calls.load(SeqCst), 2);
    }

    #[tokio::test]
    async fn replacing_a_snapshot_changes_values_and_removes_records_without_a_second_cache() {
        let source = Catalog::new();
        let snapshots =
            ManagedCache::memory(source.clone(), InvalidCacheEntryBehavior::ReturnNotValid);
        let mut view = ProjectedCache::new(snapshots, select);
        view.get(&1).await.unwrap();
        let retained_old = source.0.table.lock().unwrap().clone().unwrap();

        source.replace(Some(HashMap::from([(1, 11), (3, 30)])));
        source.0.valid.store(false, SeqCst);
        assert_eq!(view.get(&1).await.unwrap(), CacheLookupSuccess::Refresh(11));
        source.0.valid.store(true, SeqCst);
        assert!(matches!(
            view.get(&2).await,
            Err(CacheLookupFailure::NotFound)
        ));
        assert_eq!(view.get(&3).await.unwrap(), CacheLookupSuccess::Hit(30));
        assert_eq!(retained_old.get(&1), Some(&10));
        assert_eq!(retained_old.get(&2), Some(&20));
        assert_eq!(source.0.calls.load(SeqCst), 2);

        source.replace(Some(HashMap::new()));
        source.0.valid.store(false, SeqCst);
        assert!(matches!(
            view.get(&1).await,
            Err(CacheLookupFailure::NotFound)
        ));
        source.0.valid.store(true, SeqCst);
        assert!(matches!(
            view.get(&3).await,
            Err(CacheLookupFailure::NotFound)
        ));
        assert_eq!(source.0.calls.load(SeqCst), 3);
    }

    #[tokio::test]
    async fn stale_values_preserve_policy_and_stale_absence_is_not_authoritative() {
        for policy in [
            InvalidCacheEntryBehavior::ReturnNotValid,
            InvalidCacheEntryBehavior::ReturnStale,
        ] {
            let source = Catalog::new();
            let snapshots = ManagedCache::memory(source.clone(), policy.clone());
            let mut view = ProjectedCache::new(snapshots, select);
            view.get(&1).await.unwrap();
            source.replace(None);
            source.0.valid.store(false, SeqCst);

            match policy {
                InvalidCacheEntryBehavior::ReturnNotValid => {
                    assert!(matches!(
                        view.get(&1).await,
                        Err(CacheLookupFailure::NotValid)
                    ));
                }
                InvalidCacheEntryBehavior::ReturnStale => {
                    assert_eq!(view.get(&1).await.unwrap(), CacheLookupSuccess::Stale(10));
                }
            }
            assert!(matches!(
                view.get(&99).await,
                Err(CacheLookupFailure::NotValid)
            ));
        }
    }

    #[tokio::test]
    async fn ttl_and_concurrency_wrappers_compose_without_copying_the_table() {
        let source = Catalog::new();
        let wrapped = TtlSourceOfRecord::new(
            Duration::from_secs(60),
            ConcurrencyLimitedSourceOfRecord::new(
                source.clone(),
                std::num::NonZeroUsize::new(1).unwrap(),
            ),
        );
        let snapshots = ManagedCache::new(
            PullHydrator::new(MemoryStore::new(), wrapped),
            InvalidCacheEntryBehavior::ReturnNotValid,
        );
        let mut view = ProjectedCache::new(snapshots, |record: &TtlRecord<Table>, key: &u32| {
            select(record.inner(), key)
        });
        assert_eq!(view.get(&1).await.unwrap(), CacheLookupSuccess::Miss(10));
        assert_eq!(view.get(&2).await.unwrap(), CacheLookupSuccess::Hit(20));
        assert_eq!(source.0.calls.load(SeqCst), 1);
    }

    #[tokio::test]
    async fn different_projected_keys_share_the_unit_key_source_flight() {
        bounded(async {
            let gate = Arc::new(Gate::default());
            let mut source = Catalog::new();
            Arc::get_mut(&mut source.0).unwrap().gate = Some(gate.clone());
            let snapshots = ManagedCache::memory(
                CoalescingSourceOfRecord::new(source.clone()),
                InvalidCacheEntryBehavior::ReturnNotValid,
            );
            let mut first = ProjectedCache::new(snapshots, select);
            let mut second = first.clone();
            let (one, two, ()) = tokio::join!(first.get(&1), second.get(&2), async {
                gate.started.notified().await;
                gate.release.notify_one();
            });
            assert_eq!(one.unwrap(), CacheLookupSuccess::Miss(10));
            assert_eq!(two.unwrap(), CacheLookupSuccess::Miss(20));
            assert_eq!(source.0.calls.load(SeqCst), 1);
            assert_eq!(second.get(&1).await.unwrap(), CacheLookupSuccess::Hit(10));
        })
        .await;
    }

    #[tokio::test]
    async fn a_different_projected_key_can_resume_a_cancelled_source_driver() {
        bounded(async {
            let gate = Arc::new(Gate::default());
            let mut source = Catalog::new();
            Arc::get_mut(&mut source.0).unwrap().gate = Some(gate.clone());
            let snapshots = ManagedCache::memory(
                CoalescingSourceOfRecord::new(source.clone()),
                InvalidCacheEntryBehavior::ReturnNotValid,
            );
            let mut first = ProjectedCache::new(snapshots, select);
            let mut second = first.clone();
            let mut driver = Box::pin(first.get(&1));
            tokio::select! {
                biased;
                _ = &mut driver => panic!("source must wait for release"),
                _ = gate.started.notified() => {}
            }
            let mut waiter = Box::pin(second.get(&2));
            tokio::select! {
                biased;
                _ = &mut waiter => panic!("source must wait for release"),
                _ = std::future::ready(()) => {}
            }
            drop(driver);
            gate.release.notify_one();
            assert_eq!(waiter.await.unwrap(), CacheLookupSuccess::Miss(20));
            assert_eq!(first.get(&1).await.unwrap(), CacheLookupSuccess::Hit(10));
            assert_eq!(source.0.calls.load(SeqCst), 1);
        })
        .await;
    }

    #[tokio::test]
    async fn cold_fetch_failure_is_reported_and_a_later_lookup_retries() {
        let source = Catalog::new();
        source.replace(None);
        let snapshots =
            ManagedCache::memory(source.clone(), InvalidCacheEntryBehavior::ReturnStale);
        let mut view = ProjectedCache::new(snapshots, select);
        assert!(matches!(
            view.get(&1).await,
            Err(CacheLookupFailure::NotFound)
        ));
        source.replace(Some(HashMap::from([(1, 11)])));
        assert_eq!(view.get(&1).await.unwrap(), CacheLookupSuccess::Miss(11));
        assert_eq!(source.0.calls.load(SeqCst), 2);
    }

    #[tokio::test]
    async fn polling_bootstraps_on_a_missing_record_and_publishes_replacement_tables() {
        bounded(async {
            let gate = Arc::new(Gate::default());
            let mut source = Catalog::new();
            Arc::get_mut(&mut source.0).unwrap().gate = Some(gate.clone());
            let snapshots = ManagedCache::new(
                PollingHydrator::new(
                    source.clone(),
                    MemoryStore::new(),
                    Duration::from_millis(10),
                ),
                InvalidCacheEntryBehavior::ReturnNotValid,
            );
            let mut view = ProjectedCache::new(snapshots, select);
            let (absent, ()) = tokio::join!(view.get(&99), async {
                gate.started.notified().await;
                gate.release.notify_one();
            });
            assert!(matches!(absent, Err(CacheLookupFailure::NotFound)));
            source.replace(Some(HashMap::from([(2, 21), (3, 30)])));
            gate.started.notified().await;
            gate.release.notify_one();
            loop {
                match view.get(&3).await {
                    Ok(CacheLookupSuccess::Hit(30)) => break,
                    Err(CacheLookupFailure::NotFound) => tokio::task::yield_now().await,
                    other => panic!("unexpected lookup result: {other:?}"),
                }
            }
            assert!(matches!(
                view.get(&1).await,
                Err(CacheLookupFailure::NotFound)
            ));
            assert_eq!(view.get(&2).await.unwrap(), CacheLookupSuccess::Hit(21));
        })
        .await;
    }
}
