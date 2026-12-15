use std::{
    borrow::Borrow,
    collections::HashMap,
    future::Future,
    hash::Hash,
    num::NonZeroUsize,
    pin::Pin,
    sync::{Arc, Mutex, MutexGuard, Weak},
};

use tokio::sync::{Mutex as AsyncMutex, Semaphore};

use crate::source_of_record::SourceOfRecord;

enum Flight<'a, V> {
    Pending(Pin<Box<dyn Future<Output = Option<V>> + Send + Sync + 'a>>),
    Done(Option<V>),
}

type Flights<'a, K, V> = Mutex<HashMap<K, Weak<AsyncMutex<Flight<'a, V>>>>>;

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().expect("in-flight registry poisoned")
}

/// Collapses concurrent calls for the same key into a single call to the wrapped
/// [`SourceOfRecord`]. Every caller waiting on that call receives its result, including failures.
///
/// Only calls that overlap are shared. Results are not cached: a call that starts after the shared
/// call has finished always reaches the wrapped source, so this can't serve stale data.
///
/// [`SourceOfRecord::retrieve`] and [`SourceOfRecord::retrieve_with_hint`] share calls with each
/// other. Both return the canonical value, the hint is only an optimization, so whichever caller
/// arrived first determines how the shared call is made. Batch functions deliberately use those
/// single-key operations, preserving per-key sharing rather than native batching. For a whole
/// dataset cached at key `()`, that ordinary key already identifies the entire fetch scope.
///
/// If the caller driving a shared call is dropped, another waiter resumes the same future.
/// Dropping all callers cancels the future; no background task is spawned.
///
/// Hydrators deliberately don't prevent parallel or redundant calls. Put
/// [`CoalescingSourceOfRecord`] as the outermost layer so that callers waiting on a shared call
/// don't hold a [`ConcurrencyLimitedSourceOfRecord`] permit.
pub struct CoalescingSourceOfRecord<'a, Sor: SourceOfRecord> {
    inner: Arc<Sor>,
    in_flight: Flights<'a, Sor::Key, Sor::Value>,
}

impl<Sor: SourceOfRecord> CoalescingSourceOfRecord<'_, Sor> {
    pub fn new(inner: Sor) -> Self {
        Self {
            inner: Arc::new(inner),
            in_flight: Mutex::new(HashMap::new()),
        }
    }
}

impl<'a, Sor> CoalescingSourceOfRecord<'a, Sor>
where
    Sor: SourceOfRecord,
    Sor::Key: Eq + Hash,
{
    async fn coalesce<Fut>(
        &self,
        key: &Sor::Key,
        retrieve: impl FnOnce() -> Fut + Send,
    ) -> Option<Sor::Value>
    where
        Fut: Future<Output = Option<Sor::Value>> + Send + Sync + 'a,
    {
        // Declare this first so the caller releases its strong reference before pruning the map.
        let _departure = Departure {
            in_flight: &self.in_flight,
            key,
        };
        let flight = {
            let mut flights = lock(&self.in_flight);
            let slot = flights.entry(key.clone()).or_default();
            slot.upgrade().unwrap_or_else(|| {
                let flight = Arc::new(AsyncMutex::new(Flight::Pending(Box::pin(retrieve()))));
                *slot = Arc::downgrade(&flight);
                flight
            })
        };
        let mut state = flight.lock().await;
        match &mut *state {
            Flight::Pending(future) => {
                let result = future.await;
                lock(&self.in_flight).remove(key);
                *state = Flight::Done(result.clone());
                result
            }
            Flight::Done(result) => result.clone(),
        }
    }
}

struct Departure<'r, 'a, Key: Eq + Hash, Value> {
    in_flight: &'r Flights<'a, Key, Value>,
    key: &'r Key,
}

impl<Key: Eq + Hash, Value> Drop for Departure<'_, '_, Key, Value> {
    fn drop(&mut self) {
        // A poisoned registry is no longer usable. Don't panic again during cleanup.
        let Ok(mut in_flight) = self.in_flight.lock() else {
            return;
        };
        if in_flight
            .get(self.key)
            .is_some_and(|current| current.strong_count() == 0)
        {
            in_flight.remove(self.key);
        }
    }
}

impl<'a, Sor> SourceOfRecord for CoalescingSourceOfRecord<'a, Sor>
where
    Sor: SourceOfRecord + 'a,
    Sor::Key: Eq + Hash + 'a,
    Sor::Value: 'a,
{
    type Key = Sor::Key;
    type Value = Sor::Value;

    async fn retrieve<Q: Borrow<Self::Key> + Sync>(&self, key: &Q) -> Option<Self::Value> {
        let key = key.borrow();
        self.coalesce(key, || {
            let (inner, key) = (self.inner.clone(), key.clone());
            async move { inner.retrieve(&key).await }
        })
        .await
    }

    async fn retrieve_with_hint<Q: Borrow<Self::Key> + Sync, V: Borrow<Self::Value> + Sync>(
        &self,
        key: &Q,
        current_value: &V,
    ) -> Option<Self::Value> {
        let key = key.borrow();
        self.coalesce(key, || {
            let (inner, key, hint) = (
                self.inner.clone(),
                key.clone(),
                current_value.borrow().clone(),
            );
            async move { inner.retrieve_with_hint(&key, &hint).await }
        })
        .await
    }

    async fn is_valid(&self, key: &Self::Key, value: &Self::Value) -> bool {
        // Validity is a question about data already held, so there is no call to share.
        self.inner.is_valid(key, value).await
    }
}

/// Bounds how many calls to the wrapped [`SourceOfRecord`] can be in progress at once. Further
/// calls wait for a slot, so a burst of cache misses can't overwhelm a source that can't take it.
///
/// This limits calls, it doesn't remove redundant ones. Combine it with
/// [`CoalescingSourceOfRecord`] to also avoid duplicate calls for the same key.
///
/// Native batches are preserved, with one permit held per executing batch future, not per key.
/// Preparing the batch iterator does not hold a permit.
pub struct ConcurrencyLimitedSourceOfRecord<Sor> {
    inner: Sor,
    permits: Semaphore,
}

impl<Sor> ConcurrencyLimitedSourceOfRecord<Sor> {
    pub fn new(inner: Sor, max_concurrent_calls: NonZeroUsize) -> Self {
        Self {
            inner,
            permits: Semaphore::new(max_concurrent_calls.get()),
        }
    }

    async fn limited<Fut: Future>(&self, call: Fut) -> Fut::Output {
        let _permit = self
            .permits
            .acquire()
            .await
            .expect("the semaphore is never closed");
        call.await
    }
}

impl<Sor> SourceOfRecord for ConcurrencyLimitedSourceOfRecord<Sor>
where
    Sor: SourceOfRecord + Send + Sync,
{
    type Key = Sor::Key;
    type Value = Sor::Value;

    async fn retrieve<Q: Borrow<Self::Key> + Sync>(&self, key: &Q) -> Option<Self::Value> {
        self.limited(self.inner.retrieve(key)).await
    }

    async fn retrieve_with_hint<Q: Borrow<Self::Key> + Sync, V: Borrow<Self::Value> + Sync>(
        &self,
        key: &Q,
        current_value: &V,
    ) -> Option<Self::Value> {
        self.limited(self.inner.retrieve_with_hint(key, current_value))
            .await
    }

    async fn batch_retrieve<I>(
        &self,
        keys: I,
    ) -> impl Iterator<
        Item = impl Future<Output = impl Iterator<Item = (Self::Key, Option<Self::Value>)> + Send>
               + Send,
    > + Send
    where
        I: Iterator<Item = Self::Key> + Send + Sync,
    {
        self.inner
            .batch_retrieve(keys)
            .await
            .map(move |batch| async move { self.limited(batch).await })
    }

    async fn batch_retrieve_with_hint<I>(
        &self,
        keys_with_hints: I,
    ) -> impl Iterator<
        Item = impl Future<Output = impl Iterator<Item = (Self::Key, Option<Self::Value>)> + Send>
               + Send,
    > + Send
    where
        I: Iterator<Item = (Self::Key, Self::Value)> + Send + Sync,
    {
        self.inner
            .batch_retrieve_with_hint(keys_with_hints)
            .await
            .map(move |batch| async move { self.limited(batch).await })
    }

    async fn is_valid(&self, key: &Self::Key, value: &Self::Value) -> bool {
        self.inner.is_valid(key, value).await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    use tokio::{sync::Notify, task::yield_now};

    use super::*;

    #[derive(Default)]
    struct Gate {
        started: Notify,
        release: Notify,
    }

    /// Returns `key * 10`. Yields while running so that overlapping calls really do overlap.
    #[derive(Default)]
    struct CountingSource {
        calls: AtomicUsize,
        hinted_calls: AtomicUsize,
        running: AtomicUsize,
        max_running: AtomicUsize,
        fails: bool,
        gate: Option<Arc<Gate>>,
    }

    impl CountingSource {
        async fn run(&self, key: u32) -> Option<u32> {
            let running = self.running.fetch_add(1, SeqCst) + 1;
            self.max_running.fetch_max(running, SeqCst);

            if let Some(gate) = &self.gate {
                gate.started.notify_one();
                gate.release.notified().await;
            } else {
                for _ in 0..3 {
                    yield_now().await;
                }
            }

            self.running.fetch_sub(1, SeqCst);
            (!self.fails).then_some(key * 10)
        }
    }

    impl SourceOfRecord for CountingSource {
        type Key = u32;
        type Value = u32;

        async fn retrieve<Q: Borrow<u32> + Sync>(&self, key: &Q) -> Option<u32> {
            self.calls.fetch_add(1, SeqCst);
            self.run(*key.borrow()).await
        }

        async fn retrieve_with_hint<Q: Borrow<u32> + Sync, V: Borrow<u32> + Sync>(
            &self,
            key: &Q,
            _current_value: &V,
        ) -> Option<u32> {
            self.hinted_calls.fetch_add(1, SeqCst);
            self.run(*key.borrow()).await
        }

        async fn is_valid(&self, _key: &u32, value: &u32) -> bool {
            *value == 10
        }
    }

    fn coalescing(source: CountingSource) -> CoalescingSourceOfRecord<'static, CountingSource> {
        CoalescingSourceOfRecord::new(source)
    }

    struct NativeBatchSource(CountingSource);

    impl SourceOfRecord for NativeBatchSource {
        type Key = u32;
        type Value = u32;

        async fn retrieve<Q: Borrow<u32> + Sync>(&self, key: &Q) -> Option<u32> {
            self.0.retrieve(key).await
        }

        async fn batch_retrieve<I>(
            &self,
            keys: I,
        ) -> impl Iterator<
            Item = impl Future<Output = impl Iterator<Item = (u32, Option<u32>)> + Send> + Send,
        > + Send
        where
            I: Iterator<Item = u32> + Send + Sync,
        {
            let keys: Vec<_> = keys.collect();
            let chunks: Vec<_> = keys.chunks(2).map(|chunk| chunk.to_vec()).collect();
            chunks.into_iter().map(move |keys| async move {
                self.0.calls.fetch_add(1, SeqCst);
                self.0.run(keys[0]).await;
                keys.into_iter().map(|key| (key, Some(key * 10)))
            })
        }

        async fn batch_retrieve_with_hint<I>(
            &self,
            hints: I,
        ) -> impl Iterator<
            Item = impl Future<Output = impl Iterator<Item = (u32, Option<u32>)> + Send> + Send,
        > + Send
        where
            I: Iterator<Item = (u32, u32)> + Send + Sync,
        {
            self.batch_retrieve(hints.map(|(key, _)| key)).await
        }

        async fn is_valid(&self, key: &u32, value: &u32) -> bool {
            self.0.is_valid(key, value).await
        }
    }

    #[test_case::test_case(1)]
    #[test_case::test_case(2)]
    #[tokio::test]
    async fn native_batch_calls_and_single_key_calls_share_the_same_limit(limit: usize) {
        let sor = ConcurrencyLimitedSourceOfRecord::new(
            NativeBatchSource(CountingSource::default()),
            NonZeroUsize::new(limit).unwrap(),
        );
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let held = sor.permits.acquire().await.unwrap();
            let mut batches = sor.batch_retrieve([1, 2, 3, 4].into_iter()).await;
            let mut hinted = sor
                .batch_retrieve_with_hint([(6, 0), (7, 0)].into_iter())
                .await;
            assert_eq!(sor.inner.0.calls.load(SeqCst), 0);
            drop(held);
            let (one, two, hint, single) = tokio::join!(
                batches.next().unwrap(),
                batches.next().unwrap(),
                hinted.next().unwrap(),
                sor.retrieve(&5)
            );
            assert_eq!(one.collect::<Vec<_>>(), vec![(1, Some(10)), (2, Some(20))]);
            assert_eq!(two.collect::<Vec<_>>(), vec![(3, Some(30)), (4, Some(40))]);
            assert_eq!(hint.collect::<Vec<_>>(), vec![(6, Some(60)), (7, Some(70))]);
            assert_eq!(single, Some(50));
            assert_eq!(sor.inner.0.calls.load(SeqCst), 4);
            assert_eq!(sor.inner.0.max_running.load(SeqCst), limit);
            assert_eq!(sor.permits.available_permits(), limit);
        })
        .await
        .expect("batch limiter deadlocked");
    }

    #[tokio::test]
    #[should_panic(expected = "in-flight registry poisoned")]
    async fn retrieval_rejects_a_poisoned_registry() {
        let sor = coalescing(CountingSource::default());
        std::thread::scope(|scope| {
            let poison = scope.spawn(|| {
                let _guard = lock(&sor.in_flight);
                panic!("interrupted registry update");
            });
            assert!(poison.join().is_err());
        });
        sor.retrieve(&1).await;
    }

    #[tokio::test]
    async fn overlapping_calls_for_one_key_share_a_single_call() {
        let sor = coalescing(CountingSource::default());

        let results = tokio::join!(sor.retrieve(&1), sor.retrieve(&1), sor.retrieve(&1));

        assert_eq!((Some(10), Some(10), Some(10)), results);
        assert_eq!(1, sor.inner.calls.load(SeqCst));
        assert!(lock(&sor.in_flight).is_empty());
    }

    #[tokio::test]
    async fn overlapping_calls_for_different_keys_are_independent() {
        let sor = coalescing(CountingSource::default());

        let results = tokio::join!(sor.retrieve(&1), sor.retrieve(&2));

        assert_eq!((Some(10), Some(20)), results);
        assert_eq!(2, sor.inner.calls.load(SeqCst));
    }

    #[tokio::test]
    async fn calls_after_completion_reach_the_source_again() {
        let sor = coalescing(CountingSource::default());

        assert_eq!(Some(10), sor.retrieve(&1).await);
        assert_eq!(Some(10), sor.retrieve(&1).await);

        assert_eq!(2, sor.inner.calls.load(SeqCst));
    }

    #[tokio::test]
    async fn failures_are_shared_with_waiting_callers() {
        let sor = coalescing(CountingSource {
            fails: true,
            ..Default::default()
        });

        let results = tokio::join!(sor.retrieve(&1), sor.retrieve(&1));

        assert_eq!((None, None), results);
        assert_eq!(1, sor.inner.calls.load(SeqCst));
    }

    #[tokio::test]
    async fn hinted_calls_are_coalesced_and_share_with_unhinted_calls() {
        let sor = coalescing(CountingSource::default());

        let results = tokio::join!(
            sor.retrieve_with_hint(&1, &0),
            sor.retrieve_with_hint(&1, &0),
            sor.retrieve(&1)
        );

        assert_eq!((Some(10), Some(10), Some(10)), results);
        assert_eq!(1, sor.inner.hinted_calls.load(SeqCst));
        assert_eq!(0, sor.inner.calls.load(SeqCst));
    }

    #[tokio::test]
    async fn is_valid_is_passed_through() {
        let sor = coalescing(CountingSource::default());

        assert!(sor.is_valid(&1, &10).await);
        assert!(!sor.is_valid(&1, &11).await);
    }

    #[tokio::test]
    async fn waiter_takes_over_when_the_driving_call_is_dropped() {
        let gate = Arc::new(Gate::default());
        let sor = coalescing(CountingSource {
            gate: Some(gate.clone()),
            ..Default::default()
        });

        let mut leader = Box::pin(sor.retrieve(&1));
        let mut waiter = Box::pin(sor.retrieve(&1));
        // Start the leader and let it reach the gate, then register the waiter behind it.
        tokio::select! {
            biased;
            _ = &mut leader => unreachable!("the gate is closed"),
            _ = gate.started.notified() => {}
        }
        tokio::select! {
            biased;
            _ = &mut waiter => unreachable!("the leader hasn't finished"),
            _ = std::future::ready(()) => {}
        }

        drop(leader);

        let (result, late_result, ()) = tokio::join!(biased; waiter, sor.retrieve(&1), async {
            gate.release.notify_waiters();
        });
        assert_eq!(Some(10), result);
        assert_eq!(Some(10), late_result);
        assert_eq!(1, sor.inner.calls.load(SeqCst));
        assert!(lock(&sor.in_flight).is_empty());
    }

    #[tokio::test]
    async fn abandoned_call_leaves_nothing_behind() {
        let gate = Arc::new(Gate::default());
        let sor = coalescing(CountingSource {
            gate: Some(gate.clone()),
            ..Default::default()
        });

        let mut call = Box::pin(sor.retrieve(&1));
        tokio::select! {
            biased;
            _ = &mut call => unreachable!("the gate is closed"),
            _ = gate.started.notified() => {}
        }
        assert_eq!(1, lock(&sor.in_flight).len());

        drop(call);

        assert!(lock(&sor.in_flight).is_empty());
    }

    #[tokio::test]
    async fn limit_caps_in_progress_calls() {
        let sor = ConcurrencyLimitedSourceOfRecord::new(
            CountingSource::default(),
            NonZeroUsize::new(2).unwrap(),
        );

        let results = tokio::join!(
            sor.retrieve(&1),
            sor.retrieve(&2),
            sor.retrieve(&3),
            sor.retrieve_with_hint(&4, &0),
            sor.retrieve(&5)
        );

        assert_eq!((Some(10), Some(20), Some(30), Some(40), Some(50)), results);
        assert_eq!(2, sor.inner.max_running.load(SeqCst));
        assert_eq!(0, sor.inner.running.load(SeqCst));
    }

    #[tokio::test]
    async fn limit_of_one_runs_calls_one_at_a_time() {
        let sor = ConcurrencyLimitedSourceOfRecord::new(
            CountingSource::default(),
            NonZeroUsize::new(1).unwrap(),
        );

        tokio::join!(sor.retrieve(&1), sor.retrieve(&2), sor.retrieve(&3));

        assert_eq!(1, sor.inner.max_running.load(SeqCst));
        assert_eq!(3, sor.inner.calls.load(SeqCst));
    }

    #[tokio::test]
    async fn limit_does_not_apply_to_validity_checks() {
        let sor = ConcurrencyLimitedSourceOfRecord::new(
            CountingSource::default(),
            NonZeroUsize::new(1).unwrap(),
        );
        let _held = sor.permits.acquire().await.unwrap();

        assert!(sor.is_valid(&1, &10).await);
    }

    #[tokio::test]
    async fn wrappers_compose() {
        let sor = CoalescingSourceOfRecord::new(ConcurrencyLimitedSourceOfRecord::new(
            CountingSource::default(),
            NonZeroUsize::new(1).unwrap(),
        ));

        let results = tokio::join!(sor.retrieve(&1), sor.retrieve(&1), sor.retrieve(&2));

        assert_eq!((Some(10), Some(10), Some(20)), results);
        assert_eq!(2, sor.inner.inner.calls.load(SeqCst));
    }
}
