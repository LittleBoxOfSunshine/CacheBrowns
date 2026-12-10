use std::{
    borrow::Borrow,
    collections::VecDeque,
    num::NonZeroUsize,
    sync::{Mutex, MutexGuard},
    vec,
};

use crate::{CacheBrownsResult, store::Store};

/// Bounded Most Recently Used replacement over an arbitrary [`Store`].
///
/// Before admitting a new key at capacity, the most recently used resident is deleted.
/// The incoming key is then admitted as most recent (it does not evict itself).
/// Successful `get`, `poke`, `put`, and updates of existing keys refresh recency.
/// Misses, `peek`, `contains`, and `keys` do not. `poke` forwards to the inner store
/// and checks membership without fetching its value; `peek` bypasses usage tracking
/// in both layers.
///
/// Construction indexes existing keys in their iteration order, treating the last
/// key as most recent. [`Self::new`] rejects oversized stores without deleting entries;
/// [`Self::new_trimming`] explicitly opts into evicting from that end until within
/// capacity. This order is arbitrary if the inner iterator is unordered. Recency is
/// memory-only and is not restored across restarts. Mutate the inner store only
/// through this wrapper.
///
/// Both constructors take `(capacity: NonZeroUsize, store: S)` and are asynchronous.
/// `new` reports the entry count and capacity on rejection. If `new_trimming` fails
/// during deletion, previously deleted entries remain absent. On either constructor's
/// failure, the owned store is dropped; its destructor's behavior still applies.
///
/// Errors are propagated without retrying. Failed writes/removals do not change
/// recency. An eviction that succeeds before a failed insertion stays deleted:
/// generic stores cannot provide transactional rollback. Partial flushes retain
/// the relative recency of survivors, rebuilding membership from the inner keys.
///
/// Tracking uses a safe, mutex-protected deque: O(capacity) key comparisons per
/// touch/removal and O(capacity) memory. Locks are never held across an await.
/// Thread safety follows the inner store, without additional unsafe code.
///
/// ```
/// use std::num::NonZeroUsize;
/// use cache_browns::store::{Store, memory::MemoryStore, replacement::mru::MruReplacement};
///
/// # async fn example() -> cache_browns::CacheBrownsResult<()> {
/// let mut cache = MruReplacement::new(
///     NonZeroUsize::new(2).unwrap(), MemoryStore::new(),
/// ).await?;
/// cache.put(1, "one").await?;
/// cache.put(2, "two").await?;
/// assert_eq!(cache.get(&1).await, Some("one"));
/// cache.put(3, "three").await?;
/// assert_eq!(cache.peek(&1).await, None); // The most recent resident was evicted.
/// assert_eq!(cache.peek(&2).await, Some("two"));
/// # Ok(())
/// # }
/// ```
pub struct MruReplacement<Key, Value, S>
where
    S: Store<Key = Key, Value = Value>,
{
    store: S,
    usage: Mutex<VecDeque<Key>>,
    max_capacity: NonZeroUsize,
}

impl<Key, Value, S> MruReplacement<Key, Value, S>
where
    Key: Clone + Eq + Send + Sync,
    Value: Clone + Send + Sync,
    S: Store<Key = Key, Value = Value>,
{
    /// Builds recency metadata without deleting entries. Rejects oversized stores
    /// with an error reporting the entry count and configured capacity.
    ///
    /// On error, the owned store is dropped; its destructor's behavior still applies.
    pub async fn new(max_capacity: NonZeroUsize, store: S) -> CacheBrownsResult<Self> {
        Self::new_inner(max_capacity, store, false).await
    }

    /// Builds recency metadata and deletes excess entries from the end of the
    /// store's key iteration order, which is not necessarily historical usage order.
    ///
    /// A deletion failure is propagated without retrying. Previously deleted entries
    /// remain absent, and the owned store is dropped on error.
    pub async fn new_trimming(max_capacity: NonZeroUsize, store: S) -> CacheBrownsResult<Self> {
        Self::new_inner(max_capacity, store, true).await
    }

    async fn new_inner(
        max_capacity: NonZeroUsize,
        store: S,
        trim: bool,
    ) -> CacheBrownsResult<Self> {
        let mut mru = Self {
            store,
            usage: Mutex::new(VecDeque::new()),
            max_capacity,
        };
        for key in mru.store.keys().await {
            mru.touch(&key);
        }
        if !trim {
            super::validate_initial_capacity(mru.order().len(), max_capacity)?;
        }
        while mru.order().len() > max_capacity.get() {
            mru.evict_most_recent().await?;
        }
        Ok(mru)
    }

    fn order(&self) -> MutexGuard<'_, VecDeque<Key>> {
        self.usage.lock().expect("MRU usage lock poisoned")
    }

    fn touch(&self, key: &Key) {
        let mut usage = self.order();
        usage.retain(|candidate| candidate != key);
        usage.push_back(key.clone());
    }

    fn forget(&self, key: &Key) {
        self.order().retain(|candidate| candidate != key);
    }

    async fn evict_most_recent(&mut self) -> CacheBrownsResult<()> {
        let key = self.order().back().cloned().expect("nonempty MRU");
        self.store.delete(&key).await?;
        self.forget(&key);
        Ok(())
    }
}

impl<Key, Value, S> Store for MruReplacement<Key, Value, S>
where
    Key: Clone + Eq + Send + Sync,
    Value: Clone + Send + Sync,
    S: Store<Key = Key, Value = Value> + Sync,
{
    type Key = Key;
    type Value = Value;
    type KeyIterator = S::KeyIterator;
    type FlushResultIterator = vec::IntoIter<CacheBrownsResult<Key>>;

    async fn get<Q: Borrow<Key> + Sync>(&self, key: &Q) -> Option<Value> {
        crate::legacy_lookup(self.try_get(key).await, "mru.get")
    }

    async fn try_get<Q: Borrow<Key> + Sync>(&self, key: &Q) -> CacheBrownsResult<Option<Value>> {
        let value = self.store.try_get(key).await?;
        if value.is_some() {
            self.touch(key.borrow());
        } else {
            self.forget(key.borrow());
        }
        Ok(value)
    }

    async fn poke<Q: Borrow<Key> + Sync>(&self, key: &Q) {
        self.store.poke(key).await;
        if self.store.contains(key).await {
            self.touch(key.borrow());
        } else {
            self.forget(key.borrow());
        }
    }

    async fn peek<Q: Borrow<Key> + Sync>(&self, key: &Q) -> Option<Value> {
        self.store.peek(key).await
    }

    async fn try_peek<Q: Borrow<Key> + Sync>(&self, key: &Q) -> CacheBrownsResult<Option<Value>> {
        self.store.try_peek(key).await
    }

    async fn put(&mut self, key: Key, value: Value) -> CacheBrownsResult<()> {
        if !self.store.contains(&key).await {
            self.forget(&key);
            while self.order().len() >= self.max_capacity.get() {
                self.evict_most_recent().await?;
            }
        }
        self.store.put(key.clone(), value).await?;
        self.touch(&key);
        Ok(())
    }

    async fn update(&mut self, key: Key, value: Value) -> CacheBrownsResult<()> {
        self.store.update(key.clone(), value).await?;
        if self.store.contains(&key).await {
            self.touch(&key);
        } else {
            self.forget(&key);
        }
        Ok(())
    }

    async fn delete<Q: Borrow<Key> + Sync>(&mut self, key: &Q) -> CacheBrownsResult<Option<Key>> {
        let result = self.store.delete(key).await?;
        self.forget(key.borrow());
        Ok(result)
    }

    async fn take<Q: Borrow<Key> + Sync>(
        &mut self,
        key: &Q,
    ) -> CacheBrownsResult<Option<(Key, Value)>> {
        let result = self.store.take(key).await?;
        self.forget(key.borrow());
        Ok(result)
    }

    async fn flush(&mut self) -> Self::FlushResultIterator {
        let results: Vec<_> = self.store.flush().await.collect();
        let survivors: Vec<_> = self.store.keys().await.collect();
        let mut usage = self.order();
        usage.retain(|key| survivors.contains(key));
        for key in survivors {
            if !usage.contains(&key) {
                usage.push_back(key);
            }
        }
        results.into_iter()
    }

    async fn keys(&self) -> Self::KeyIterator {
        self.store.keys().await
    }

    async fn contains<Q: Borrow<Key> + Sync>(&self, key: &Q) -> bool {
        self.store.contains(key).await
    }
}

#[cfg(test)]
mod tests {
    use std::{io, sync::Arc};

    use mockall::predicate::eq;
    use test_case::test_case;

    use super::*;
    use crate::store::{
        memory::MemoryStore,
        test_helpers::{MockStore, MockStoreWrapper},
    };

    fn capacity(value: usize) -> NonZeroUsize {
        NonZeroUsize::new(value).unwrap()
    }

    fn failure<T>() -> CacheBrownsResult<T> {
        Err(Box::new(io::Error::other("injected failure")))
    }

    async fn populated() -> MruReplacement<i32, i32, MemoryStore<i32, i32>> {
        let mut mru = MruReplacement::new(capacity(2), MemoryStore::new())
            .await
            .unwrap();
        mru.put(1, 10).await.unwrap();
        mru.put(2, 20).await.unwrap();
        mru
    }

    #[tokio::test]
    async fn new_rejects_oversized_store_without_deleting_entries() {
        let mut mock = MockStore::new();
        mock.expect_keys()
            .once()
            .returning(|| vec![&1, &2, &3].into_iter());
        let result = MruReplacement::new(capacity(2), MockStoreWrapper::new(mock)).await;
        let error = result.err().expect("oversized store must be rejected");
        assert_eq!(
            error.to_string(),
            "Store contains 3 entries, exceeding capacity 2"
        );
        assert_eq!(
            error.downcast_ref::<io::Error>().unwrap().kind(),
            io::ErrorKind::InvalidInput
        );
    }

    #[tokio::test]
    #[test_case(0, false)]
    #[test_case(1, false)]
    #[test_case(2, false)]
    #[test_case(0, true)]
    #[test_case(1, true)]
    #[test_case(2, true)]
    async fn constructors_accept_stores_at_or_below_capacity(count: usize, trim: bool) {
        let mut mock = MockStore::new();
        mock.expect_keys().once().returning(move || {
            vec![&1, &2]
                .into_iter()
                .take(count)
                .collect::<Vec<_>>()
                .into_iter()
        });
        let store = MockStoreWrapper::new(mock);
        let mru = if trim {
            MruReplacement::new_trimming(capacity(2), store).await
        } else {
            MruReplacement::new(capacity(2), store).await
        }
        .unwrap();
        assert_eq!(*mru.order(), VecDeque::from(vec![1, 2][..count].to_vec()));
    }

    #[tokio::test]
    #[test_case("get", 1)]
    #[test_case("poke", 1)]
    #[test_case("put", 1)]
    #[test_case("update", 1)]
    #[test_case("peek", 2)]
    #[test_case("contains", 2)]
    #[test_case("keys", 2)]
    #[test_case("miss", 2)]
    #[test_case("missing_poke", 2)]
    #[test_case("missing_update", 2)]
    async fn recency_and_passive_operations(operation: &str, victim: i32) {
        let mut mru = populated().await;
        match operation {
            "get" => assert_eq!(mru.get(&1).await, Some(10)),
            "poke" => mru.poke(&1).await,
            "put" => mru.put(1, 11).await.unwrap(),
            "update" => mru.update(1, 11).await.unwrap(),
            "peek" => assert_eq!(mru.peek(&1).await, Some(10)),
            "contains" => assert!(mru.contains(&1).await),
            "keys" => assert_eq!(mru.keys().await.count(), 2),
            "miss" => assert_eq!(mru.get(&99).await, None),
            "missing_poke" => mru.poke(&99).await,
            "missing_update" => mru.update(99, 99).await.unwrap(),
            _ => unreachable!(),
        }
        assert_eq!(mru.keys().await.count(), 2);
        mru.put(3, 30).await.unwrap();
        assert!(!mru.contains(&victim).await);
        assert_eq!(mru.peek(&3).await, Some(30));
        assert_eq!(mru.keys().await.count(), 2);
    }

    #[tokio::test]
    async fn capacity_one_updates_then_replaces_resident() {
        let mut mru = MruReplacement::new(capacity(1), MemoryStore::new())
            .await
            .unwrap();
        mru.put(1, 10).await.unwrap();
        mru.put(1, 11).await.unwrap();
        assert_eq!(mru.peek(&1).await, Some(11));
        mru.put(2, 20).await.unwrap();
        assert!(!mru.contains(&1).await);
        assert_eq!(mru.get(&2).await, Some(20));
    }

    #[tokio::test]
    async fn removals_and_flush_release_capacity() {
        let mut mru = populated().await;
        assert_eq!(mru.delete(&1).await.unwrap(), Some(1));
        assert_eq!(mru.delete(&1).await.unwrap(), None);
        mru.put(3, 30).await.unwrap();
        assert_eq!(mru.take(&2).await.unwrap(), Some((2, 20)));
        assert_eq!(mru.take(&2).await.unwrap(), None);
        mru.put(4, 40).await.unwrap();
        let mut flushed: Vec<_> = mru.flush().await.map(Result::unwrap).collect();
        flushed.sort();
        assert_eq!(flushed, [3, 4]);
        assert!(mru.order().is_empty());
        mru.put(5, 50).await.unwrap();
        mru.put(6, 60).await.unwrap();
        assert_eq!(mru.keys().await.count(), 2);
    }

    #[tokio::test]
    async fn existing_store_is_trimmed_in_reverse_key_iteration_order() {
        let mut inner = MemoryStore::new();
        for key in 1..=4 {
            inner.put(key, key * 10).await.unwrap();
        }
        let order: Vec<_> = inner.keys().await.collect();
        let mut mru = MruReplacement::new_trimming(capacity(2), inner)
            .await
            .unwrap();
        assert_eq!(mru.keys().await.count(), 2);
        for key in &order[..2] {
            assert!(mru.contains(key).await);
        }
        mru.put(5, 50).await.unwrap();
        assert!(mru.contains(&order[0]).await);
        assert!(!mru.contains(&order[1]).await);
    }

    #[tokio::test]
    #[test_case(false; "first_eviction")]
    #[test_case(true; "after_successful_eviction")]
    async fn constructor_propagates_eviction_failure_without_retry(partial: bool) {
        let mut mock = MockStore::new();
        mock.expect_keys()
            .once()
            .returning(|| vec![&1, &2, &3].into_iter());
        let mut sequence = mockall::Sequence::new();
        if partial {
            mock.expect_delete()
                .with(eq(3))
                .once()
                .in_sequence(&mut sequence)
                .returning(|_| Ok(Some(3)));
        }
        mock.expect_delete()
            .with(eq(if partial { 2 } else { 3 }))
            .once()
            .in_sequence(&mut sequence)
            .returning(|_| failure());
        let result = MruReplacement::new_trimming(capacity(1), MockStoreWrapper::new(mock)).await;
        assert_eq!(
            result.err().expect("eviction must fail").to_string(),
            "injected failure"
        );
    }

    #[tokio::test]
    #[test_case(false; "put")]
    #[test_case(true; "update")]
    async fn failed_existing_write_does_not_refresh_recency(update: bool) {
        let mut mock = MockStore::new();
        mock.expect_keys()
            .once()
            .returning(|| vec![&1, &2].into_iter());
        if update {
            mock.expect_update()
                .with(eq(1), eq(11))
                .once()
                .returning(|_, _| failure());
        } else {
            mock.expect_contains().with(eq(1)).once().return_const(true);
            mock.expect_put()
                .with(eq(1), eq(11))
                .once()
                .returning(|_, _| failure());
        }
        mock.expect_contains()
            .with(eq(3))
            .once()
            .return_const(false);
        mock.expect_delete()
            .with(eq(2))
            .once()
            .returning(|_| Ok(Some(2)));
        mock.expect_put()
            .with(eq(3), eq(30))
            .once()
            .returning(|_, _| Ok(()));
        let mut mru = MruReplacement::new(capacity(2), MockStoreWrapper::new(mock))
            .await
            .unwrap();
        let result = if update {
            mru.update(1, 11).await
        } else {
            mru.put(1, 11).await
        };
        assert!(result.is_err());
        mru.put(3, 30).await.unwrap();
    }

    #[tokio::test]
    async fn failed_eviction_preserves_victim_and_blocks_admission() {
        let mut mock = MockStore::new();
        mock.expect_keys()
            .once()
            .returning(|| vec![&1, &2].into_iter());
        mock.expect_contains()
            .with(eq(3))
            .times(2)
            .return_const(false);
        let mut sequence = mockall::Sequence::new();
        mock.expect_delete()
            .with(eq(2))
            .once()
            .in_sequence(&mut sequence)
            .returning(|_| failure());
        mock.expect_delete()
            .with(eq(2))
            .once()
            .in_sequence(&mut sequence)
            .returning(|_| Ok(Some(2)));
        mock.expect_put()
            .with(eq(3), eq(30))
            .once()
            .returning(|_, _| Ok(()));
        let mut mru = MruReplacement::new(capacity(2), MockStoreWrapper::new(mock))
            .await
            .unwrap();
        assert!(mru.put(3, 30).await.is_err());
        mru.put(3, 30).await.unwrap();
    }

    #[tokio::test]
    async fn failed_admission_keeps_successful_eviction_but_no_phantom_key() {
        let mut mock = MockStore::new();
        mock.expect_keys()
            .once()
            .returning(|| vec![&1, &2].into_iter());
        mock.expect_contains()
            .with(eq(3))
            .once()
            .return_const(false);
        mock.expect_contains()
            .with(eq(4))
            .once()
            .return_const(false);
        mock.expect_delete()
            .with(eq(2))
            .once()
            .returning(|_| Ok(Some(2)));
        mock.expect_put()
            .with(eq(3), eq(30))
            .once()
            .returning(|_, _| failure());
        mock.expect_put()
            .with(eq(4), eq(40))
            .once()
            .returning(|_, _| Ok(()));
        let mut mru = MruReplacement::new(capacity(2), MockStoreWrapper::new(mock))
            .await
            .unwrap();
        assert!(mru.put(3, 30).await.is_err());
        mru.put(4, 40).await.unwrap();
        assert_eq!(*mru.order(), [1, 4]);
    }

    #[tokio::test]
    async fn eviction_of_an_already_missing_resident_clears_stale_tracking() {
        let mut mock = MockStore::new();
        mock.expect_keys()
            .once()
            .returning(|| vec![&1, &2].into_iter());
        mock.expect_contains()
            .with(eq(3))
            .once()
            .return_const(false);
        mock.expect_delete()
            .with(eq(2))
            .once()
            .returning(|_| Ok(None));
        mock.expect_put()
            .with(eq(3), eq(30))
            .once()
            .returning(|_, _| Ok(()));
        let mut mru = MruReplacement::new(capacity(2), MockStoreWrapper::new(mock))
            .await
            .unwrap();
        mru.put(3, 30).await.unwrap();
        assert_eq!(*mru.order(), [1, 3]);
    }

    #[tokio::test]
    #[test_case(false; "delete")]
    #[test_case(true; "take")]
    async fn failed_removal_preserves_tracking(take: bool) {
        let mut mock = MockStore::new();
        mock.expect_keys()
            .once()
            .returning(|| vec![&1, &2].into_iter());
        if take {
            mock.expect_take()
                .with(eq(2))
                .once()
                .returning(|_| failure());
        } else {
            mock.expect_delete()
                .with(eq(2))
                .once()
                .returning(|_| failure());
        }
        let mut mru = MruReplacement::new(capacity(2), MockStoreWrapper::new(mock))
            .await
            .unwrap();
        if take {
            assert!(mru.take(&2).await.is_err());
        } else {
            assert!(mru.delete(&2).await.is_err());
        }
        assert_eq!(*mru.order(), [1, 2]);
    }

    #[tokio::test]
    async fn partial_flush_preserves_survivor_recency_and_reports_all_results() {
        let mut mock = MockStore::new();
        let mut sequence = mockall::Sequence::new();
        mock.expect_keys()
            .once()
            .in_sequence(&mut sequence)
            .returning(|| vec![&1, &2, &3].into_iter());
        mock.expect_get().with(eq(1)).once().return_const(Some(10));
        mock.expect_flush()
            .once()
            .returning(|| vec![Ok(2), failure(), failure()].into_iter());
        mock.expect_keys()
            .once()
            .in_sequence(&mut sequence)
            .returning(|| vec![&1, &3].into_iter());
        let mut mru = MruReplacement::new(capacity(3), MockStoreWrapper::new(mock))
            .await
            .unwrap();
        assert_eq!(mru.get(&1).await, Some(10));
        let results: Vec<_> = mru.flush().await.collect();
        assert_eq!(results.len(), 3);
        assert_eq!(results[0].as_ref().unwrap(), &2);
        assert!(results[1..].iter().all(Result::is_err));
        assert_eq!(*mru.order(), [3, 1]);
    }

    #[tokio::test]
    async fn poke_forwards_without_reading_and_peek_bypasses_both_layers() {
        let mut mock = MockStore::new();
        mock.expect_keys()
            .once()
            .returning(|| vec![&1, &2].into_iter());
        mock.expect_poke().with(eq(1)).once().return_const(());
        mock.expect_contains().with(eq(1)).once().return_const(true);
        mock.expect_peek().with(eq(2)).once().return_const(Some(20));
        let mru = MruReplacement::new(capacity(2), MockStoreWrapper::new(mock))
            .await
            .unwrap();
        mru.poke(&1).await;
        assert_eq!(mru.peek(&2).await, Some(20));
        assert_eq!(*mru.order(), [2, 1]);
    }

    #[tokio::test]
    async fn shared_reads_are_send_and_sync_with_a_thread_safe_store() {
        fn assert_send_sync<T: Send + Sync>(_: &T) {}
        let mru = Arc::new(populated().await);
        assert_send_sync(&mru);
        let reader = Arc::clone(&mru);
        assert_eq!(
            tokio::spawn(async move { reader.get(&1).await })
                .await
                .unwrap(),
            Some(10)
        );
        let mut mru = Arc::try_unwrap(mru).ok().unwrap();
        mru.put(3, 30).await.unwrap();
        assert!(!mru.contains(&1).await);
    }
}
