use std::{
    borrow::Borrow,
    collections::{BTreeMap, HashMap},
    hash::Hash,
    ops::Bound::{Excluded, Unbounded},
    time::{Duration, Instant},
    vec,
};

use itertools::Itertools;

use crate::{CacheBrownsResult, store::Store};

/// Implements a time to live replacement strategy on top of an arbitrary data store. An entry is
/// served only for `ttl` after it was last written. Expiration immediately hides the entry from
/// reads, but does not immediately delete its data: storage is reclaimed lazily, as described
/// below.
//
/// Unlike a validity check, this makes the entry unavailable even as a stale fallback. If you are
/// looking for a generic implementation of TTL with regard to *staleness* rather than with regard
/// to replacement (i.e. eviction form a cache), use [`TtlSourceOfRecord`][crate::source_of_record::ttl::TtlSourceOfRecord].
///
/// Writes are [`Store::put`] and [`Store::update`]. Reads, including [`Store::get`], do not extend
/// an entry's life. Because a hydrator calls [`Store::update`] each time it confirms an entry with
/// the source of record, `ttl` bounds how long data can be served without such a confirmation.
/// When the source can't be reached, entries age out instead of being served indefinitely.
///
/// ## Volatility
///
/// Write times are held in memory. Instant is an opaque reading from a monotonic clock, not a
/// timestamp with a defined epoch. Rust supports comparing instants within a running process,
/// but provides no portable way to serialize one and reconstruct it after restart.
///
/// ## Reclaiming space
///
/// Expired entries are never served, but they're only removed from the underlying store when
/// something reclaims them. [`Store::put`] and [`Store::update`] reclaim expired entries before
/// writing, including updates whose target is expired or missing. Cleanup failures do not fail
/// the write; failed deletions remain tracked for the next purge. Call
/// [`TtlReplacement::purge_expired`] to inspect cleanup outcomes explicitly.
///
/// A read-only workload can retain expired data indefinitely. Consider using a background task
/// to periodically call [`TtlReplacement::purge_expired`] in this case or more generally if more
/// aggressive and/or minimum guaranteed frequency of reclamation is required.
///
/// Time is measured with [`Instant`], so it isn't affected by changes to the system clock.
pub struct TtlReplacement<Key, Value, S, C = fn() -> Instant>
where
    Key: Eq + Hash + Send + Sync,
    S: Store<Key = Key, Value = Value>,
{
    store: S,
    ttl: Duration,
    clock: C,
    // When each live key was last written, and the same information ordered oldest first so that
    // reclaiming expired entries only visits entries that are actually expired. The sequence
    // number keeps entries written at the same instant distinct.
    written: HashMap<Key, (Instant, u64)>,
    expiry_order: BTreeMap<(Instant, u64), Key>,
    /// Breaks ties between writes at the same instant so expiry index entries cannot overwrite
    /// one another.
    sequence: u64,
}

impl<Key, Value, S> TtlReplacement<Key, Value, S>
where
    Key: Eq + Hash + Clone + Send + Sync,
    Value: Clone + Send + Sync,
    S: Store<Key = Key, Value = Value> + Send + Sync,
{
    /// Wraps `store`, deleting anything it already holds because its age is unknown. Fails if that
    /// data can't be deleted.
    pub async fn new(ttl: Duration, store: S) -> CacheBrownsResult<Self> {
        Self::with_clock(ttl, store, Instant::now).await
    }
}

impl<Key, Value, S, C> TtlReplacement<Key, Value, S, C>
where
    Key: Eq + Hash + Clone + Send + Sync,
    Value: Clone + Send + Sync,
    S: Store<Key = Key, Value = Value> + Send + Sync,
    C: Fn() -> Instant + Send + Sync,
{
    /// Wraps `store` using a custom clock, deleting anything it already holds because its age is
    /// unknown. Fails if that data can't be deleted.
    ///
    /// The clock must return nondecreasing [`Instant`] values. A controllable clock allows tests
    /// to advance time without waiting for real time to pass.
    pub async fn with_clock(ttl: Duration, store: S, clock: C) -> CacheBrownsResult<Self> {
        let mut replacement = Self {
            store,
            ttl,
            clock,
            written: HashMap::new(),
            expiry_order: BTreeMap::new(),
            sequence: 0,
        };

        for result in replacement.store.flush().await {
            result?;
        }

        Ok(replacement)
    }

    /// Deletes every expired entry from the underlying store and returns the outcome for each key.
    /// An entry that couldn't be deleted is never served, and is retried by the next purge.
    /// A failed deletion does not prevent attempts to delete the remaining expired entries.
    pub async fn purge_expired(&mut self) -> Vec<CacheBrownsResult<Key>> {
        let mut results = Vec::new();
        self.purge_expired_with(|result| results.push(result)).await;
        results
    }

    /// Reclaims space before writes without allocating a results vector. Cleanup failures are
    /// reported without failing the write: expired entries remain hidden and tracked for retry.
    async fn purge_expired_untracked_results(&mut self) {
        self.purge_expired_with(|result| {
            if let Err(error) = result {
                crate::report_error("ttl.purge_expired", error.as_ref());
            }
        })
        .await;
    }

    /// Shared purge implementation. Do not call directly; use [`Self::purge_expired`] to collect
    /// outcomes or [`Self::purge_expired_untracked_results`] for cleanup before writes.
    async fn purge_expired_with(
        &mut self,
        mut on_result: impl FnMut(CacheBrownsResult<Key>) + Send,
    ) {
        let now = (self.clock)();
        let mut lower_bound = Unbounded;
        while let Some((&stamp, key)) = self.expiry_order.range((lower_bound, Unbounded)).next() {
            if !self.is_expired(stamp.0, now) {
                break;
            }
            lower_bound = Excluded(stamp);

            on_result(match self.store.delete(key).await {
                Ok(_) => {
                    let key = self
                        .expiry_order
                        .remove(&stamp)
                        .expect("entry remains tracked until deletion succeeds");
                    self.written.remove(&key);
                    Ok(key)
                }
                Err(e) => Err(e),
            });
        }
    }

    fn is_expired(&self, written_at: Instant, now: Instant) -> bool {
        now.saturating_duration_since(written_at) >= self.ttl
    }

    fn is_live(&self, key: &Key) -> bool {
        let now = (self.clock)();
        self.written
            .get(key)
            .is_some_and(|(written_at, _)| !self.is_expired(*written_at, now))
    }

    fn track(&mut self, key: Key) {
        self.untrack(&key);
        self.sequence += 1;
        let stamp = ((self.clock)(), self.sequence);
        self.expiry_order.insert(stamp, key.clone());
        self.written.insert(key, stamp);
    }

    fn untrack(&mut self, key: &Key) {
        if let Some(stamp) = self.written.remove(key) {
            self.expiry_order.remove(&stamp);
        }
    }
}

impl<Key, Value, S, C> Store for TtlReplacement<Key, Value, S, C>
where
    Key: Eq + Hash + Clone + Send + Sync,
    Value: Clone + Send + Sync,
    S: Store<Key = Key, Value = Value> + Send + Sync,
    C: Fn() -> Instant + Send + Sync,
{
    type Key = Key;
    type Value = Value;

    // Only live keys are reported, which the in memory write times answer without the store.
    type KeyIterator = vec::IntoIter<Key>;

    // Because flush can fail, we can't rely on our own iterator as a potential optimization.
    type FlushResultIterator = vec::IntoIter<CacheBrownsResult<Self::Key>>;

    async fn get<Q: Borrow<Self::Key> + Sync>(&self, key: &Q) -> Option<Self::Value> {
        crate::legacy_lookup(self.try_get(key).await, "ttl.get")
    }

    async fn try_get<Q: Borrow<Self::Key> + Sync>(
        &self,
        key: &Q,
    ) -> CacheBrownsResult<Option<Self::Value>> {
        if self.is_live(key.borrow()) {
            self.store.try_get(key).await
        } else {
            Ok(None)
        }
    }

    async fn poke<Q: Borrow<Self::Key> + Sync>(&self, key: &Q) {
        if self.is_live(key.borrow()) {
            self.store.poke(key).await;
        }
    }

    async fn peek<Q: Borrow<Self::Key> + Sync>(&self, key: &Q) -> Option<Self::Value> {
        crate::legacy_lookup(self.try_peek(key).await, "ttl.peek")
    }

    async fn try_peek<Q: Borrow<Self::Key> + Sync>(
        &self,
        key: &Q,
    ) -> CacheBrownsResult<Option<Self::Value>> {
        if self.is_live(key.borrow()) {
            self.store.try_peek(key).await
        } else {
            Ok(None)
        }
    }

    async fn update(&mut self, key: Self::Key, value: Self::Value) -> CacheBrownsResult<()> {
        self.purge_expired_untracked_results().await;

        // An expired entry is absent, and updating must not bring it back.
        if !self.is_live(&key) {
            return Ok(());
        }

        self.store.update(key.clone(), value).await?;
        self.track(key);
        Ok(())
    }

    async fn put(&mut self, key: Self::Key, value: Self::Value) -> CacheBrownsResult<()> {
        self.purge_expired_untracked_results().await;

        self.store.put(key.clone(), value).await?;
        self.track(key);
        Ok(())
    }

    async fn delete<Q: Borrow<Self::Key> + Sync>(
        &mut self,
        key: &Q,
    ) -> CacheBrownsResult<Option<Self::Key>> {
        let deleted = self.store.delete(key).await?;
        self.untrack(key.borrow());
        Ok(deleted)
    }

    async fn take<Q: Borrow<Self::Key> + Sync>(
        &mut self,
        key: &Q,
    ) -> CacheBrownsResult<Option<(Self::Key, Self::Value)>> {
        if !self.is_live(key.borrow()) {
            // Reclaim it, but don't hand out data that is past its limit.
            self.store.delete(key).await?;
            self.untrack(key.borrow());
            return Ok(None);
        }

        let taken = self.store.take(key).await?;
        self.untrack(key.borrow());
        Ok(taken)
    }

    async fn flush(&mut self) -> Self::FlushResultIterator {
        let mut results = Vec::new();

        // Only what was successfully deleted stops being tracked.
        for result in self.store.flush().await {
            results.push(result.inspect(|key| self.untrack(key)));
        }

        results.into_iter()
    }

    async fn keys(&self) -> Self::KeyIterator {
        let now = (self.clock)();
        self.written
            .iter()
            .filter(|(_, (written_at, _))| !self.is_expired(*written_at, now))
            .map(|(key, _)| key.clone())
            .collect_vec()
            .into_iter()
    }

    async fn contains<Q: Borrow<Self::Key> + Sync>(&self, key: &Q) -> bool {
        self.is_live(key.borrow())
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicU64, Ordering::SeqCst},
        },
        time::{Duration, Instant},
    };

    use itertools::Itertools;
    use mockall::{Sequence, predicate::eq};

    use crate::{
        CacheBrownsResult,
        hydration::{CacheLookupSuccess, Hydrator, pull::PullHydrator},
        source_of_record::test_helpers::{MockSor, MockSorWrapper},
        store::{
            Store,
            memory::MemoryStore,
            replacement::ttl::TtlReplacement,
            test_helpers::{MockStore, MockStoreWrapper},
        },
    };

    const TTL: Duration = Duration::from_millis(100);

    /// A clock the tests move by hand.
    #[derive(Clone)]
    struct TestClock {
        start: Instant,
        elapsed_ms: Arc<AtomicU64>,
    }

    impl TestClock {
        fn new() -> Self {
            Self {
                start: Instant::now(),
                elapsed_ms: Arc::new(AtomicU64::new(0)),
            }
        }

        fn advance_ms(&self, ms: u64) {
            self.elapsed_ms.fetch_add(ms, SeqCst);
        }

        fn into_fn(self) -> impl Fn() -> Instant + Send + Sync {
            move || self.start + Duration::from_millis(self.elapsed_ms.load(SeqCst))
        }
    }

    async fn ttl_store() -> (
        TtlReplacement<u32, u32, MemoryStore<u32, u32>, impl Fn() -> Instant + Send + Sync>,
        TestClock,
    ) {
        let clock = TestClock::new();
        let store = TtlReplacement::with_clock(TTL, MemoryStore::new(), clock.clone().into_fn())
            .await
            .unwrap();
        (store, clock)
    }

    async fn mock_ttl_store(
        mock: MockStore,
    ) -> (
        TtlReplacement<i32, i32, MockStoreWrapper, impl Fn() -> Instant + Send + Sync>,
        TestClock,
    ) {
        let clock = TestClock::new();
        let store =
            TtlReplacement::with_clock(TTL, MockStoreWrapper::new(mock), clock.clone().into_fn())
                .await
                .unwrap();
        (store, clock)
    }

    fn empty_mock() -> MockStore {
        let mut mock = MockStore::new();
        mock.expect_flush().once().returning(|| vec![].into_iter());
        mock
    }

    fn failure() -> Box<dyn std::error::Error + Send + Sync> {
        Box::new(std::io::Error::other("store failure"))
    }

    #[tokio::test]
    async fn value_is_served_until_the_ttl_elapses() {
        let (mut store, clock) = ttl_store().await;
        store.put(1, 10).await.unwrap();

        clock.advance_ms(99);
        assert_eq!(Some(10), store.get(&1).await);
        assert_eq!(Some(10), store.peek(&1).await);
        assert!(store.contains(&1).await);
        assert_eq!(vec![1], store.keys().await.collect_vec());

        // The limit is inclusive: an entry that is exactly `ttl` old is expired.
        clock.advance_ms(1);
        assert_eq!(None, store.get(&1).await);
        assert_eq!(None, store.peek(&1).await);
        assert!(!store.contains(&1).await);
        assert_eq!(0, store.keys().await.count());
    }

    #[tokio::test]
    async fn reads_do_not_extend_the_ttl() {
        let (mut store, clock) = ttl_store().await;
        store.put(1, 10).await.unwrap();

        clock.advance_ms(60);
        assert_eq!(Some(10), store.get(&1).await);
        store.poke(&1).await;
        clock.advance_ms(60);

        assert_eq!(None, store.get(&1).await);
    }

    #[tokio::test]
    async fn put_restarts_the_ttl() {
        let (mut store, clock) = ttl_store().await;
        store.put(1, 10).await.unwrap();

        clock.advance_ms(60);
        store.put(1, 11).await.unwrap();
        clock.advance_ms(60);

        assert_eq!(Some(11), store.get(&1).await);
    }

    #[tokio::test]
    async fn update_of_a_live_entry_restarts_the_ttl() {
        let (mut store, clock) = ttl_store().await;
        store.put(1, 10).await.unwrap();

        clock.advance_ms(60);
        store.update(1, 11).await.unwrap();
        clock.advance_ms(60);

        assert_eq!(Some(11), store.get(&1).await);
    }

    #[tokio::test]
    async fn update_does_not_resurrect_expired_or_missing_entries() {
        let (mut store, clock) = ttl_store().await;
        store.put(1, 10).await.unwrap();
        clock.advance_ms(100);

        store.update(1, 11).await.unwrap();
        store.update(2, 20).await.unwrap();

        assert_eq!(None, store.get(&1).await);
        assert_eq!(None, store.get(&2).await);
        assert!(!store.store.contains(&1).await);
        assert!(!store.store.contains(&2).await);
    }

    #[tokio::test]
    async fn update_reclaims_expired_entries_even_when_target_is_missing() {
        let (mut store, clock) = ttl_store().await;
        store.put(1, 10).await.unwrap();
        clock.advance_ms(60);
        store.put(2, 20).await.unwrap();
        clock.advance_ms(40);

        store.update(2, 21).await.unwrap();

        assert!(!store.store.contains(&1).await);
        assert_eq!(Some(21), store.get(&2).await);

        clock.advance_ms(100);
        store.update(3, 30).await.unwrap();

        assert!(!store.store.contains(&2).await);
        assert!(!store.store.contains(&3).await);
    }

    #[tokio::test]
    async fn expiry_is_tracked_per_entry() {
        let (mut store, clock) = ttl_store().await;
        store.put(1, 10).await.unwrap();
        clock.advance_ms(50);
        store.put(2, 20).await.unwrap();
        clock.advance_ms(50);

        assert_eq!(None, store.get(&1).await);
        assert_eq!(Some(20), store.get(&2).await);
        assert_eq!(vec![2], store.keys().await.collect_vec());
    }

    #[tokio::test]
    async fn put_reclaims_expired_entries() {
        let (mut store, clock) = ttl_store().await;
        store.put(1, 10).await.unwrap();
        store.put(2, 20).await.unwrap();
        clock.advance_ms(60);
        store.put(3, 30).await.unwrap();
        clock.advance_ms(60);

        store.put(4, 40).await.unwrap();

        assert_eq!(
            vec![3, 4],
            store.store.keys().await.sorted().collect_vec(),
            "entries 1 and 2 expired and should have been deleted"
        );
    }

    #[tokio::test]
    async fn purge_expired_deletes_only_expired_entries() {
        let (mut store, clock) = ttl_store().await;
        store.put(1, 10).await.unwrap();
        clock.advance_ms(60);
        store.put(2, 20).await.unwrap();
        clock.advance_ms(60);

        let purged = store.purge_expired().await;

        assert_eq!(
            vec![1],
            purged.into_iter().map(Result::unwrap).collect_vec()
        );
        assert_eq!(vec![2], store.store.keys().await.collect_vec());
        assert!(store.purge_expired().await.is_empty());
    }

    #[tokio::test]
    async fn purge_failure_is_reported_and_retried() {
        let mut mock = empty_mock();
        mock.expect_put().returning(|_, _| Ok(()));
        let mut sequence = Sequence::new();
        mock.expect_delete()
            .once()
            .with(eq(1))
            .in_sequence(&mut sequence)
            .returning(|_| Err(failure()));
        mock.expect_delete()
            .once()
            .with(eq(1))
            .in_sequence(&mut sequence)
            .returning(|key| Ok(Some(*key)));
        let (mut store, clock) = mock_ttl_store(mock).await;
        store.put(1, 10).await.unwrap();
        clock.advance_ms(100);

        let first = store.purge_expired().await;
        // Whether or not it could be deleted, an expired entry is never served.
        assert!(!store.contains(&1).await);
        let second = store.purge_expired().await;

        assert_eq!(1, first.len());
        assert!(first[0].is_err());
        assert_eq!(1, second.len());
        assert_eq!(1, *second[0].as_ref().unwrap());
        assert!(store.purge_expired().await.is_empty());
    }

    #[tokio::test]
    async fn put_succeeds_even_if_reclaiming_fails() {
        let mut mock = empty_mock();
        mock.expect_put().times(2).returning(|_, _| Ok(()));
        mock.expect_delete().returning(|_| Err(failure()));
        let (mut store, clock) = mock_ttl_store(mock).await;
        store.put(1, 10).await.unwrap();
        clock.advance_ms(100);

        store.put(2, 20).await.unwrap();

        assert!(store.contains(&2).await);
    }

    #[tokio::test]
    async fn update_succeeds_even_if_reclaiming_fails_and_keeps_failed_entries_tracked() {
        let mut mock = empty_mock();
        mock.expect_put().times(2).returning(|_, _| Ok(()));
        mock.expect_update()
            .once()
            .with(eq(2), eq(21))
            .returning(|_, _| Ok(()));
        let mut sequence = Sequence::new();
        mock.expect_delete()
            .once()
            .with(eq(1))
            .in_sequence(&mut sequence)
            .returning(|_| Err(failure()));
        mock.expect_delete()
            .once()
            .with(eq(1))
            .in_sequence(&mut sequence)
            .returning(|key| Ok(Some(*key)));
        let (mut store, clock) = mock_ttl_store(mock).await;
        store.put(1, 10).await.unwrap();
        clock.advance_ms(60);
        store.put(2, 20).await.unwrap();
        clock.advance_ms(40);

        store.update(2, 21).await.unwrap();

        assert!(store.contains(&2).await);
        assert!(!store.contains(&1).await);
        assert_eq!(
            vec![1],
            store
                .purge_expired()
                .await
                .into_iter()
                .map(Result::unwrap)
                .collect_vec()
        );
    }

    #[tokio::test]
    async fn purge_continues_after_failure_for_entries_with_the_same_timestamp() {
        let mut mock = empty_mock();
        mock.expect_put().times(2).returning(|_, _| Ok(()));
        let mut sequence = Sequence::new();
        mock.expect_delete()
            .once()
            .with(eq(1))
            .in_sequence(&mut sequence)
            .returning(|_| Err(failure()));
        mock.expect_delete()
            .once()
            .with(eq(2))
            .in_sequence(&mut sequence)
            .returning(|key| Ok(Some(*key)));
        let (mut store, clock) = mock_ttl_store(mock).await;
        store.put(1, 10).await.unwrap();
        store.put(2, 20).await.unwrap();
        clock.advance_ms(100);

        let results = store.purge_expired().await;

        assert_eq!(2, results.len());
        assert!(results[0].is_err());
        assert_eq!(2, *results[1].as_ref().unwrap());
        assert!(store.written.contains_key(&1));
        assert!(!store.written.contains_key(&2));
    }

    #[tokio::test]
    async fn failed_put_is_not_tracked() {
        let mut mock = empty_mock();
        mock.expect_put().returning(|_, _| Err(failure()));
        let (mut store, _clock) = mock_ttl_store(mock).await;

        assert!(store.put(1, 10).await.is_err());

        assert!(!store.contains(&1).await);
        assert_eq!(0, store.keys().await.count());
    }

    #[tokio::test]
    async fn failed_update_keeps_the_original_expiry() {
        let mut mock = empty_mock();
        mock.expect_put().returning(|_, _| Ok(()));
        mock.expect_update().returning(|_, _| Err(failure()));
        let (mut store, clock) = mock_ttl_store(mock).await;
        store.put(1, 10).await.unwrap();

        clock.advance_ms(60);
        assert!(store.update(1, 11).await.is_err());
        clock.advance_ms(40);

        assert!(!store.contains(&1).await);
    }

    #[tokio::test]
    async fn delete_propagates_and_stops_tracking() {
        let (mut store, _clock) = ttl_store().await;
        store.put(1, 10).await.unwrap();

        assert_eq!(None, store.delete(&2).await.unwrap());
        assert_eq!(Some(1), store.delete(&1).await.unwrap());

        assert!(!store.contains(&1).await);
        assert!(!store.store.contains(&1).await);
    }

    #[tokio::test]
    async fn failed_delete_keeps_tracking() {
        let mut mock = empty_mock();
        mock.expect_put().returning(|_, _| Ok(()));
        mock.expect_delete().returning(|_| Err(failure()));
        let (mut store, _clock) = mock_ttl_store(mock).await;
        store.put(1, 10).await.unwrap();

        assert!(store.delete(&1).await.is_err());

        assert!(store.contains(&1).await);
    }

    #[tokio::test]
    async fn take_returns_live_values_only() {
        let (mut store, clock) = ttl_store().await;
        store.put(1, 10).await.unwrap();
        store.put(2, 20).await.unwrap();

        assert_eq!(Some((1, 10)), store.take(&1).await.unwrap());
        assert_eq!(None, store.take(&1).await.unwrap());
        assert!(!store.contains(&1).await);

        clock.advance_ms(100);
        assert_eq!(None, store.take(&2).await.unwrap());
        assert!(
            !store.store.contains(&2).await,
            "the expired entry should have been reclaimed"
        );
    }

    #[tokio::test]
    async fn flush_stops_tracking_only_what_was_deleted() {
        let mut mock = empty_mock();
        mock.expect_put().returning(|_, _| Ok(()));
        mock.expect_flush().returning(|| {
            let failed: CacheBrownsResult<i32> = Err(failure());
            vec![Ok(1), failed].into_iter()
        });
        let (mut store, _clock) = mock_ttl_store(mock).await;
        store.put(1, 10).await.unwrap();
        store.put(2, 20).await.unwrap();

        let results = store.flush().await.collect_vec();

        assert_eq!(2, results.len());
        assert!(!store.contains(&1).await);
        assert!(store.contains(&2).await);
    }

    #[tokio::test]
    async fn flush_clears_everything() {
        let (mut store, _clock) = ttl_store().await;
        store.put(1, 10).await.unwrap();
        store.put(2, 20).await.unwrap();

        assert_eq!(2, store.flush().await.count());

        assert_eq!(0, store.keys().await.count());
        assert_eq!(0, store.store.keys().await.count());
        assert!(store.purge_expired().await.is_empty());
    }

    #[tokio::test]
    async fn poke_skips_expired_entries() {
        let mut mock = empty_mock();
        mock.expect_put().returning(|_, _| Ok(()));
        mock.expect_poke().once().with(eq(1)).return_const(());
        let (mut store, clock) = mock_ttl_store(mock).await;
        store.put(1, 10).await.unwrap();

        store.poke(&1).await;
        clock.advance_ms(100);
        store.poke(&1).await;
    }

    #[tokio::test]
    async fn existing_data_is_deleted_because_its_age_is_unknown() {
        let mut inner = MemoryStore::new();
        inner.put(1, 10).await.unwrap();
        inner.put(2, 20).await.unwrap();

        let store = TtlReplacement::new(TTL, inner).await.unwrap();

        assert_eq!(0, store.keys().await.count());
        assert_eq!(0, store.store.keys().await.count());
    }

    #[tokio::test]
    async fn construction_fails_if_existing_data_cannot_be_deleted() {
        let mut mock = MockStore::new();
        mock.expect_flush()
            .once()
            .returning(|| vec![Ok(1), Err(failure()), Ok(3)].into_iter());

        let result = TtlReplacement::new(TTL, MockStoreWrapper::new(mock)).await;

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn zero_ttl_never_serves_anything() {
        let store = TtlReplacement::new(Duration::ZERO, MemoryStore::<u32, u32>::new()).await;
        let mut store = store.unwrap();

        store.put(1, 10).await.unwrap();

        assert_eq!(None, store.get(&1).await);
        assert!(!store.contains(&1).await);
    }

    #[tokio::test]
    async fn expired_entries_are_hydrated_again() {
        let clock = TestClock::new();
        let store = TtlReplacement::with_clock(TTL, MemoryStore::new(), clock.clone().into_fn())
            .await
            .unwrap();
        let mut source = MockSor::new();
        source.expect_retrieve().times(2).return_const(Some(7));
        source.expect_is_valid().return_const(true);
        let hydrator = PullHydrator::new(store, MockSorWrapper::new(source));

        assert_eq!(Some(CacheLookupSuccess::Miss(7)), hydrator.get(&1).await);
        clock.advance_ms(99);
        assert_eq!(Some(CacheLookupSuccess::Hit(7)), hydrator.get(&1).await);
        clock.advance_ms(1);
        assert_eq!(Some(CacheLookupSuccess::Miss(7)), hydrator.get(&1).await);
    }

    #[tokio::test]
    async fn real_clock_expires_entries() {
        let mut store = TtlReplacement::new(Duration::from_millis(20), MemoryStore::new())
            .await
            .unwrap();
        store.put(1, 10).await.unwrap();
        assert_eq!(Some(10), store.get(&1).await);

        std::thread::sleep(Duration::from_millis(40));

        assert_eq!(None, store.get(&1).await);
    }
}
