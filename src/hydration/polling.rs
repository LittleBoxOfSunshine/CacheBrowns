use std::{borrow::Borrow, sync::Arc, time::Duration};

use interruptible_polling::tokio::{PollingTaskBuilder, PollingTaskHandle, TaskChecker};
use itertools::Itertools;
use tokio::sync::RwLock;

use super::{CacheLookupSuccess, Hydrator, StoreResult};
use crate::{CacheBrownsResult, source_of_record::SourceOfRecord, store::Store};

/// [`PollingHydrator`] initially hydrates values the same way that [`super::pull::PullHydrator`]
/// does, by immediately fetching the missing data from the [`SourceOfRecord`], but it refreshes
/// data by polling the [`SourceOfRecord`] for updates rather than as needed when stale data is
/// encountered.
///
/// Note, this hydrator does not attempt to prevent parallel or redundant calls to the [`SourceOfRecord`].
/// If your data source can be overwhelmed, or you need to avoid wasting cycles this way, the
/// provided [`SourceOfRecord`] must internally enforce this logic. See [`crate::source_of_record::concurrent`]
/// for generic wrappers.
///
/// Refresh passes use [`SourceOfRecord::batch_retrieve_with_hint`], with batch sizes chosen by the
/// source. No store lock is held during source I/O. Dropping the hydrator lets an in-flight batch
/// finish, including its store updates, then stops before starting another batch.
pub struct PollingHydrator<S, Sor>
where
    S: Store + Send + Sync + 'static,
    Sor: SourceOfRecord + Send + Sync + 'static,
{
    shared_inner_state: Arc<InnerState<S, Sor>>,
    // We can't know if the underlying store is volatile, clean exit property of PollingTask
    // increases probability of maintaining data integrity.
    _polling_thread: PollingTaskHandle,
}

struct InnerState<S, Sor>
where
    S: Store + Send + Sync,
    Sor: SourceOfRecord + Send + Sync + 'static,
{
    data_source: Sor,
    store: RwLock<S>,
}

impl<S, Sor> PollingHydrator<S, Sor>
where
    S: Store + Send + Sync,
    S::Key: Clone,
    S::Value: Clone,
    Sor: SourceOfRecord<Key = S::Key, Value = S::Value> + Send + Sync + 'static,
{
    pub fn new(data_source: Sor, store: S, polling_interval: Duration) -> Self {
        let shared_state = Arc::new(InnerState {
            data_source,
            store: RwLock::from(store),
        });

        Self {
            shared_inner_state: shared_state.clone(),
            _polling_thread: PollingTaskBuilder::new().task_with_checker(
                polling_interval,
                move |checker| {
                    let shared_state_clone = shared_state.clone();
                    async move {
                        Self::poll(&shared_state_clone, checker).await;
                    }
                },
            ),
        }
    }

    async fn poll(shared_inner_state: &Arc<InnerState<S, Sor>>, checker: TaskChecker) {
        let keys: Vec<S::Key> = shared_inner_state
            .store
            .read()
            .await
            .keys()
            .await
            .collect_vec();

        let mut hints = Vec::with_capacity(keys.len());
        for key in keys {
            if !checker.is_running() {
                return;
            }

            // Fetch separately to release the lock
            let peeked_value = shared_inner_state.store.read().await.peek(&key).await;

            // If value was deleted since pulling keys, don't issue a superfluous retrieve.
            if let Some(value) = peeked_value {
                hints.push((key, value));
            }
        }

        if hints.is_empty() || !checker.is_running() {
            return;
        }
        let batches = shared_inner_state
            .data_source
            .batch_retrieve_with_hint(hints.into_iter())
            .await;
        for batch in batches {
            if !checker.is_running() {
                break;
            }
            for (key, value) in batch.await {
                if let Some(value) = value {
                    let mut store_handle = shared_inner_state.store.write().await;

                    // TODO: During telemetry pass, consider making this not silent
                    // Respect delete if delete occurred during retrieval
                    let _ = store_handle.update(key, value).await;
                }
            }
        }
    }
}

impl<Key, Value, S, Sor> Hydrator for PollingHydrator<S, Sor>
where
    Key: Clone,
    Value: Clone + Send + Sync,
    S: Store<Key = Key, Value = Value> + Send + Sync,
    Sor: SourceOfRecord<Key = Key, Value = Value> + Send + Sync + 'static,
{
    type Key = Key;
    type Value = Value;
    type FlushResultIterator = S::FlushResultIterator;

    async fn get<Q: Borrow<Self::Key> + Sync>(&self, key: &Q) -> Option<CacheLookupSuccess<Value>> {
        let read_lock = self.shared_inner_state.store.read().await;
        let value = read_lock.get(key).await;

        match value {
            None => {
                drop(read_lock);
                match self.shared_inner_state.data_source.retrieve(key).await.map(
                    |value: Self::Value| async {
                        // TODO: During telemetry pass, consider making this not silent
                        let _ = self
                            .shared_inner_state
                            .store
                            .write()
                            .await
                            .put(key.borrow().clone(), value.clone())
                            .await;
                        // TODO: Option to spawn as background
                        CacheLookupSuccess::new(StoreResult::NotFound, true, value)
                    },
                ) {
                    Some(fut) => Some(fut.await),
                    None => None,
                }
            }
            Some(value) => Some(CacheLookupSuccess::new(
                if self
                    .shared_inner_state
                    .data_source
                    .is_valid(key.borrow(), &value)
                    .await
                {
                    StoreResult::Valid
                } else {
                    StoreResult::Invalid
                },
                false,
                value,
            )),
        }
    }

    async fn flush(&self) -> Self::FlushResultIterator {
        self.shared_inner_state.store.write().await.flush().await
    }

    async fn stop_tracking<Q: Borrow<Self::Key> + Sync>(&self, key: &Q) -> CacheBrownsResult<()> {
        match self
            .shared_inner_state
            .store
            .write()
            .await
            .delete(key)
            .await
        {
            Ok(_) => Ok(()),
            Err(e) => Err(e),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        borrow::Borrow,
        collections::HashMap,
        future::Future,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use interruptible_polling::tokio::PollingTaskBuilder;
    use mockall::predicate::eq;
    use tokio::sync::{Notify, RwLock};

    use super::InnerState;
    use crate::{
        hydration::{CacheLookupSuccess, Hydrator, polling::PollingHydrator},
        source_of_record::{
            SourceOfRecord,
            test_helpers::{BatchSorWrapper, MockSor, MockSorWrapper},
        },
        store::{
            Store,
            memory::MemoryStore,
            test_helpers::{MockStore, MockStoreWrapper},
        },
    };

    const CONTINUOUS: Duration = Duration::from_secs(0);
    const NEVER: Duration = Duration::MAX;

    fn base_fakes() -> (MockStore, MockSor) {
        (MockStore::new(), MockSor::new())
    }

    #[tokio::test]
    async fn native_batches_refresh_by_key_and_preserve_failed_or_omitted_values() {
        let mut source = MockSor::new();
        source
            .expect_batch_retrieve_with_hint()
            .once()
            .withf(|hints| {
                let mut hints = hints.clone();
                hints.sort();
                hints == vec![(1, 10), (2, 20), (3, 30), (4, 40)]
            })
            .returning(|_| vec![vec![(2, None), (1, Some(11))], vec![(3, Some(31))]]);
        let polling = manual_polling(
            MemoryStore::from(HashMap::from([(1, 10), (2, 20), (3, 30), (4, 40)])),
            BatchSorWrapper(source),
        );
        poll_once(&polling).await;
        let store = polling.shared_inner_state.store.read().await;
        assert_eq!(store.peek(&1).await, Some(11));
        assert_eq!(store.peek(&2).await, Some(20));
        assert_eq!(store.peek(&3).await, Some(31));
        assert_eq!(store.peek(&4).await, Some(40));
    }

    #[tokio::test]
    async fn native_batch_finishes_on_drop_respects_deletion_and_skips_later_batches() {
        bounded(async {
            let gate = Arc::new(Gate::default());
            let calls = Arc::new(AtomicUsize::new(0));
            let polling = PollingHydrator::new(
                BatchCancellationSource(CancellationSource {
                    gate: gate.clone(),
                    calls: calls.clone(),
                }),
                MemoryStore::from(HashMap::from([(1, 10), (2, 20), (3, 30), (4, 40)])),
                NEVER,
            );
            let state = polling.shared_inner_state.clone();
            gate.started.notified().await;
            polling.stop_tracking(&1).await.unwrap();
            drop(polling);
            gate.release.notify_one();
            while Arc::strong_count(&state) > 1 {
                tokio::task::yield_now().await;
            }
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            let store = state.store.read().await;
            assert_eq!(store.peek(&1).await, None);
            assert_eq!(store.peek(&2).await, Some(21));
            assert_eq!(store.peek(&3).await, Some(30));
            assert_eq!(store.peek(&4).await, Some(40));
        })
        .await;
    }

    #[tokio::test]
    async fn not_found_on_demand_succeeds() {
        let (mut store, mut data_source) = base_fakes();

        store.expect_keys().return_const(vec![].into_iter());
        store.expect_peek().return_const(None);
        store.expect_get().return_const(None);
        store.expect_put().once().returning(|_, _| Ok(()));
        data_source.expect_retrieve().return_const(Some(42));

        let polling = PollingHydrator::new(
            MockSorWrapper::new(data_source),
            MockStoreWrapper::new(store),
            CONTINUOUS,
        );
        assert!(polling.get(&32).await.is_some());
    }

    #[tokio::test]
    async fn not_found_on_demand_fails() {
        let (mut store, mut data_source) = base_fakes();

        store.expect_keys().return_const(vec![].into_iter());
        store.expect_peek().return_const(None);
        store.expect_get().return_const(None);
        data_source.expect_retrieve().return_const(None);

        let polling = PollingHydrator::new(
            MockSorWrapper::new(data_source),
            MockStoreWrapper::new(store),
            CONTINUOUS,
        );
        assert!(polling.get(&32).await.is_none());
    }

    #[tokio::test]
    async fn found_no_fetch_fresh_or_stale() {
        let (mut store, mut data_source) = base_fakes();

        store.expect_keys().return_const(vec![&32].into_iter());
        store.expect_peek().return_const(Some(42));
        store.expect_get().return_const(Some(42));
        data_source
            .expect_is_valid()
            .once()
            .withf(|k, v| k == &32 && *v == 42)
            .return_const(true);
        data_source
            .expect_is_valid()
            .withf(|k, v| k == &32 && *v == 42)
            .return_const(false);

        let polling = PollingHydrator::new(
            MockSorWrapper::new(data_source),
            MockStoreWrapper::new(store),
            NEVER,
        );
        assert!(
            polling
                .get(&32)
                .await
                .is_some_and(|v| v == CacheLookupSuccess::Hit(42))
        );
        assert!(
            polling
                .get(&32)
                .await
                .is_some_and(|v| v == CacheLookupSuccess::Stale(42))
        );
    }

    #[tokio::test]
    async fn poll_during_on_demand() {
        bounded(async {
            let gate = Arc::new(Gate::default());
            let source = GatedSource {
                retrieve_gate: Some(gate.clone()),
                refresh_gate: None,
                refresh_value: Some(11),
            };
            let polling = manual_polling(MemoryStore::from(HashMap::from([(1, 10)])), source);

            let (lookup, ()) = tokio::join!(polling.get(&2), async {
                gate.started.notified().await;
                poll_once(&polling).await;
                assert_eq!(polling.get(&1).await, Some(CacheLookupSuccess::Hit(11)));
                assert!(
                    !polling
                        .shared_inner_state
                        .store
                        .read()
                        .await
                        .contains(&2)
                        .await
                );
                gate.release.notify_one();
            });

            assert_eq!(lookup, Some(CacheLookupSuccess::Miss(20)));
            assert_eq!(polling.get(&2).await, Some(CacheLookupSuccess::Hit(20)));
        })
        .await;
    }

    #[tokio::test]
    async fn on_demand_during_poll() {
        bounded(async {
            let gate = Arc::new(Gate::default());
            let polling = manual_polling(
                MemoryStore::from(HashMap::from([(1, 10)])),
                GatedSource {
                    retrieve_gate: None,
                    refresh_gate: Some(gate.clone()),
                    refresh_value: Some(11),
                },
            );

            tokio::join!(poll_once(&polling), async {
                gate.started.notified().await;
                assert_eq!(polling.get(&1).await, Some(CacheLookupSuccess::Hit(10)));
                assert_eq!(polling.get(&2).await, Some(CacheLookupSuccess::Miss(20)));
                gate.release.notify_one();
            });

            assert_eq!(polling.get(&1).await, Some(CacheLookupSuccess::Hit(11)));
            assert_eq!(polling.get(&2).await, Some(CacheLookupSuccess::Hit(20)));
        })
        .await;
    }

    #[tokio::test]
    async fn deleted_before_poll_remains_deleted() {
        bounded(async {
            let gate = Arc::new(Gate::default());
            let mut store = MockStore::new();
            store
                .expect_keys()
                .once()
                .returning(|| vec![&1, &2].into_iter());
            store
                .expect_peek()
                .once()
                .with(eq(1))
                .return_const(Some(10));
            store.expect_peek().once().with(eq(2)).return_const(None);
            store
                .expect_delete()
                .once()
                .with(eq(2))
                .returning(|_| Ok(Some(2)));
            store
                .expect_update()
                .once()
                .with(eq(1), eq(11))
                .returning(|_, _| Ok(()));
            let polling = manual_polling(
                MockStoreWrapper::new(store),
                GatedSource {
                    retrieve_gate: None,
                    refresh_gate: Some(gate.clone()),
                    refresh_value: Some(11),
                },
            );

            tokio::join!(poll_once(&polling), async {
                // Key 2 disappeared between enumeration and the hint snapshot.
                gate.started.notified().await;
                polling.stop_tracking(&2).await.unwrap();
                gate.release.notify_one();
            });
        })
        .await;
    }

    #[tokio::test]
    async fn delete_during_poll_remains_deleted() {
        bounded(async {
            let gate = Arc::new(Gate::default());
            let polling = manual_polling(
                MemoryStore::from(HashMap::from([(1, 10)])),
                GatedSource {
                    retrieve_gate: None,
                    refresh_gate: Some(gate.clone()),
                    refresh_value: Some(11),
                },
            );

            tokio::join!(poll_once(&polling), async {
                gate.started.notified().await;
                polling.stop_tracking(&1).await.unwrap();
                gate.release.notify_one();
            });

            let store = polling.shared_inner_state.store.read().await;
            assert_eq!(store.peek(&1).await, None);
            assert_eq!(store.keys().await.count(), 0);
        })
        .await;
    }

    #[tokio::test]
    async fn stop_tracking_during_read_and_write() {
        bounded(async {
            let polling = manual_polling(
                MemoryStore::from(HashMap::from([(1, 10), (2, 20)])),
                GatedSource {
                    retrieve_gate: None,
                    refresh_gate: None,
                    refresh_value: None,
                },
            );

            let read = polling.shared_inner_state.store.read().await;
            let deletion = polling.stop_tracking(&1);
            tokio::pin!(deletion);
            tokio::select! {
                biased;
                _ = &mut deletion => panic!("delete must wait for the active reader"),
                _ = std::future::ready(()) => {}
            }
            assert_eq!(read.peek(&1).await, Some(10));
            drop(read);
            deletion.await.unwrap();

            let mut write = polling.shared_inner_state.store.write().await;
            let deletion = polling.stop_tracking(&2);
            tokio::pin!(deletion);
            tokio::select! {
                biased;
                _ = &mut deletion => panic!("delete must wait for the active writer"),
                _ = std::future::ready(()) => {}
            }
            write.update(2, 22).await.unwrap();
            drop(write);
            deletion.await.unwrap();

            assert_eq!(
                polling
                    .shared_inner_state
                    .store
                    .read()
                    .await
                    .keys()
                    .await
                    .count(),
                0
            );
        })
        .await;
    }

    #[tokio::test]
    async fn scheduled_poll_refreshes_existing_entries() {
        let updated = Arc::new(Notify::new());
        let signal = updated.clone();
        let mut store = MockStore::new();
        store
            .expect_keys()
            .once()
            .returning(|| vec![&1].into_iter());
        store
            .expect_peek()
            .once()
            .with(eq(1))
            .return_const(Some(10));
        store
            .expect_update()
            .once()
            .with(eq(1), eq(11))
            .returning(move |_, _| {
                signal.notify_one();
                Ok(())
            });
        let mut source = MockSor::new();
        source
            .expect_retrieve_with_hint()
            .once()
            .with(eq(1), eq(10))
            .return_const(Some(11));
        let polling = PollingHydrator::new(
            MockSorWrapper::new(source),
            MockStoreWrapper::new(store),
            NEVER,
        );

        bounded(updated.notified()).await;
        // Acquiring the lock also waits for the update to finish.
        let _store = polling.shared_inner_state.store.read().await;
    }

    #[tokio::test]
    async fn drop_finishes_current_refresh_but_skips_remaining_entries() {
        bounded(async {
            let gate = Arc::new(Gate::default());
            let calls = Arc::new(AtomicUsize::new(0));
            let polling = PollingHydrator::new(
                CancellationSource {
                    gate: gate.clone(),
                    calls: calls.clone(),
                },
                MemoryStore::from(HashMap::from([(1, 10), (2, 20)])),
                NEVER,
            );
            let state = polling.shared_inner_state.clone();

            gate.started.notified().await;
            drop(polling);
            gate.release.notify_one();
            while Arc::strong_count(&state) > 1 {
                tokio::task::yield_now().await;
            }

            assert_eq!(calls.load(Ordering::SeqCst), 1);
            let store = state.store.read().await;
            let values = (store.peek(&1).await.unwrap(), store.peek(&2).await.unwrap());
            assert!(values == (11, 20) || values == (10, 21));
        })
        .await;
    }

    #[tokio::test]
    async fn drop_before_first_pass_skips_all_entries() {
        bounded(async {
            let calls = Arc::new(AtomicUsize::new(0));
            let polling = PollingHydrator::new(
                CancellationSource {
                    gate: Arc::new(Gate::default()),
                    calls: calls.clone(),
                },
                MemoryStore::from(HashMap::from([(1, 10)])),
                NEVER,
            );
            let state = polling.shared_inner_state.clone();
            // No yield has occurred on this single-threaded runtime, so the task has not started.
            drop(polling);
            while Arc::strong_count(&state) > 1 {
                tokio::task::yield_now().await;
            }

            assert_eq!(calls.load(Ordering::SeqCst), 0);
            assert_eq!(state.store.read().await.peek(&1).await, Some(10));
        })
        .await;
    }

    #[tokio::test]
    async fn failed_poll_retrieval_preserves_cached_value() {
        let polling = manual_polling(
            MemoryStore::from(HashMap::from([(1, 10)])),
            GatedSource {
                retrieve_gate: None,
                refresh_gate: None,
                refresh_value: None,
            },
        );
        poll_once(&polling).await;
        assert_eq!(polling.get(&1).await, Some(CacheLookupSuccess::Hit(10)));
    }

    #[tokio::test]
    async fn empty_pass_does_not_prevent_later_hydration_and_refresh() {
        bounded(async {
            let polling = manual_polling(
                MemoryStore::from(HashMap::new()),
                GatedSource {
                    retrieve_gate: None,
                    refresh_gate: None,
                    refresh_value: Some(11),
                },
            );

            poll_once(&polling).await;
            assert_eq!(polling.get(&1).await, Some(CacheLookupSuccess::Miss(10)));
            poll_once(&polling).await;
            assert_eq!(polling.get(&1).await, Some(CacheLookupSuccess::Hit(11)));
        })
        .await;
    }

    #[tokio::test]
    async fn failed_retrieval_or_update_does_not_skip_remaining_keys() {
        bounded(async {
            let mut store = MockStore::new();
            store
                .expect_keys()
                .once()
                .returning(|| vec![&1, &2, &3].into_iter());
            store.expect_peek().times(3).returning(|key| Some(key * 10));
            store
                .expect_update()
                .once()
                .with(eq(2), eq(21))
                .returning(|_, _| Err(Box::new(std::io::Error::other("update failed"))));
            store
                .expect_update()
                .once()
                .with(eq(3), eq(31))
                .returning(|_, _| Ok(()));
            let mut source = MockSor::new();
            source
                .expect_retrieve_with_hint()
                .once()
                .with(eq(1), eq(10))
                .return_const(None);
            source
                .expect_retrieve_with_hint()
                .once()
                .with(eq(2), eq(20))
                .return_const(Some(21));
            source
                .expect_retrieve_with_hint()
                .once()
                .with(eq(3), eq(30))
                .return_const(Some(31));

            let polling = manual_polling(MockStoreWrapper::new(store), MockSorWrapper::new(source));
            poll_once(&polling).await;
        })
        .await;
    }

    #[tokio::test]
    async fn flush_forwards_partial_results() {
        let mut store = MockStore::new();
        store.expect_flush().once().returning(|| {
            vec![
                Ok(1),
                Err(Box::new(std::io::Error::other("delete failed"))
                    as Box<dyn std::error::Error + Send>),
                Ok(3),
            ]
            .into_iter()
        });
        let polling = manual_polling(
            MockStoreWrapper::new(store),
            MockSorWrapper::new(MockSor::new()),
        );

        let mut results = polling.flush().await;
        assert_eq!(results.next().unwrap().unwrap(), 1);
        assert_eq!(
            results.next().unwrap().unwrap_err().to_string(),
            "delete failed"
        );
        assert_eq!(results.next().unwrap().unwrap(), 3);
        assert!(results.next().is_none());
    }

    #[tokio::test]
    async fn stop_tracking_handles_missing_keys_and_propagates_errors() {
        let mut store = MockStore::new();
        store
            .expect_delete()
            .once()
            .with(eq(1))
            .returning(|_| Ok(None));
        store
            .expect_delete()
            .once()
            .with(eq(2))
            .returning(|_| Err(Box::new(std::io::Error::other("delete failed"))));
        let polling = manual_polling(
            MockStoreWrapper::new(store),
            MockSorWrapper::new(MockSor::new()),
        );

        polling.stop_tracking(&1).await.unwrap();
        assert_eq!(
            polling.stop_tracking(&2).await.unwrap_err().to_string(),
            "delete failed"
        );
    }

    async fn bounded<F: Future>(future: F) -> F::Output {
        tokio::time::timeout(Duration::from_secs(5), future)
            .await
            .expect("polling operation did not complete")
    }

    async fn poll_once<S, Sor>(polling: &PollingHydrator<S, Sor>)
    where
        S: Store + Sync + 'static,
        Sor: SourceOfRecord<Key = S::Key, Value = S::Value> + 'static,
    {
        let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
        let handle = PollingTaskBuilder::new().task_with_checker(NEVER, move |checker| {
            let sender = sender.clone();
            async move {
                sender
                    .send(checker)
                    .await
                    .expect("checker receiver dropped");
            }
        });
        let checker = receiver.recv().await.expect("checker task exited");
        PollingHydrator::poll(&polling.shared_inner_state, checker).await;
        drop(handle);
    }

    fn manual_polling<S, Sor>(store: S, data_source: Sor) -> PollingHydrator<S, Sor>
    where
        S: Store + Sync + 'static,
        Sor: SourceOfRecord<Key = S::Key, Value = S::Value> + 'static,
    {
        PollingHydrator {
            shared_inner_state: Arc::new(InnerState {
                store: RwLock::new(store),
                data_source,
            }),
            // These tests drive each polling pass explicitly to control interleavings.
            _polling_thread: PollingTaskBuilder::new().task(NEVER, || async {}),
        }
    }

    #[derive(Default)]
    struct Gate {
        started: Notify,
        release: Notify,
    }

    impl Gate {
        async fn pause(&self) {
            self.started.notify_one();
            self.release.notified().await;
        }
    }

    struct GatedSource {
        retrieve_gate: Option<Arc<Gate>>,
        refresh_gate: Option<Arc<Gate>>,
        refresh_value: Option<i32>,
    }

    struct BatchCancellationSource(CancellationSource);

    impl SourceOfRecord for BatchCancellationSource {
        type Key = i32;
        type Value = i32;

        async fn retrieve<Q: Borrow<i32> + Sync>(&self, _: &Q) -> Option<i32> {
            panic!("polling must use native batches")
        }

        async fn batch_retrieve_with_hint<I>(
            &self,
            hints: I,
        ) -> impl Iterator<
            Item = impl Future<Output = impl Iterator<Item = (i32, Option<i32>)> + Send> + Send,
        > + Send
        where
            I: Iterator<Item = (i32, i32)> + Send + Sync,
        {
            let mut hints: Vec<_> = hints.collect();
            hints.sort();
            let batches: Vec<_> = hints.chunks(2).map(|chunk| chunk.to_vec()).collect();
            batches.into_iter().map(move |batch| async move {
                self.0.calls.fetch_add(1, Ordering::SeqCst);
                self.0.gate.pause().await;
                batch.into_iter().map(|(key, value)| (key, Some(value + 1)))
            })
        }

        async fn is_valid(&self, _: &i32, _: &i32) -> bool {
            true
        }
    }

    struct CancellationSource {
        gate: Arc<Gate>,
        calls: Arc<AtomicUsize>,
    }

    impl SourceOfRecord for CancellationSource {
        type Key = i32;
        type Value = i32;

        async fn retrieve<Q: Borrow<i32> + Sync>(&self, key: &Q) -> Option<i32> {
            Some(*key.borrow() * 10)
        }

        async fn retrieve_with_hint<Q: Borrow<i32> + Sync, V: Borrow<i32> + Sync>(
            &self,
            _key: &Q,
            current_value: &V,
        ) -> Option<i32> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.gate.pause().await;
            Some(*current_value.borrow() + 1)
        }

        async fn is_valid(&self, _key: &i32, _value: &i32) -> bool {
            true
        }
    }

    impl SourceOfRecord for GatedSource {
        type Key = i32;
        type Value = i32;

        async fn retrieve<Q: Borrow<i32> + Sync>(&self, key: &Q) -> Option<i32> {
            if let Some(gate) = &self.retrieve_gate {
                gate.pause().await;
            }
            Some(*key.borrow() * 10)
        }

        async fn retrieve_with_hint<Q: Borrow<i32> + Sync, V: Borrow<i32> + Sync>(
            &self,
            key: &Q,
            current_value: &V,
        ) -> Option<i32> {
            assert_eq!((*key.borrow(), *current_value.borrow()), (1, 10));
            if let Some(gate) = &self.refresh_gate {
                gate.pause().await;
            }
            self.refresh_value
        }

        async fn is_valid(&self, _key: &i32, _value: &i32) -> bool {
            true
        }
    }
}
