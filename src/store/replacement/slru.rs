use std::{borrow::Borrow, collections::VecDeque, io, num::NonZeroUsize, sync::Mutex, vec};

use crate::{CacheBrownsResult, store::Store};

struct Usage<Key> {
    probationary: VecDeque<Key>,
    protected: VecDeque<Key>,
}

impl<Key: Eq> Usage<Key> {
    fn len(&self) -> usize {
        self.probationary.len() + self.protected.len()
    }

    fn contains(&self, key: &Key) -> bool {
        self.probationary.contains(key) || self.protected.contains(key)
    }

    fn remove(&mut self, key: &Key) -> Option<Key> {
        for segment in [&mut self.probationary, &mut self.protected] {
            if let Some(position) = segment.iter().position(|entry| entry == key) {
                return segment.remove(position);
            }
        }
        None
    }

    fn touch(&mut self, key: &Key, protected_capacity: usize) {
        if let Some(key) = self.remove(key) {
            self.protected.push_back(key);
            if self.protected.len() > protected_capacity {
                self.probationary
                    .push_back(self.protected.pop_front().unwrap());
            }
        }
    }
}

/// Segmented Least Recently Used replacement on top of an arbitrary [`Store`].
///
/// New entries enter the most-recent end of the probationary segment. Hits from
/// [`Store::get`] or [`Store::poke`], and successful writes to existing entries,
/// move them to the most-recent end of the protected segment. When that segment
/// exceeds its limit, its least-recent entry moves back to the most-recent end of
/// probationary. Eviction removes the least-recent probationary entry.
///
/// [`Store::peek`], [`Store::contains`], [`Store::keys`], and [`Store::update`] do
/// not change usage order. Metadata is volatile: existing store keys start in
/// probationary in the underlying store's iteration order.
///
/// Usage metadata is synchronized without holding a lock across store operations.
/// Queue lookups and removals take linear time in the number of cached keys.
pub struct SlruReplacement<Key, Value, S>
where
    S: Store<Key = Key, Value = Value>,
{
    store: S,
    usage: Mutex<Usage<Key>>,
    max_capacity: NonZeroUsize,
    protected_capacity: usize,
}

impl<Key, Value, S> SlruReplacement<Key, Value, S>
where
    Key: Eq + Clone + Send + Sync,
    Value: Clone + Send + Sync,
    S: Store<Key = Key, Value = Value>,
{
    /// Wraps a store with a total capacity and a protected-segment limit.
    ///
    /// `protected_capacity` must be less than `max_capacity`, leaving at least
    /// one probationary slot. Zero is allowed and gives ordinary LRU behavior,
    /// including for a total capacity of one.
    ///
    /// Invalid limits or a store already exceeding the total capacity return an
    /// error without deleting entries. Oversized-store errors report the entry
    /// count and configured capacity. Use [`Self::new_trimming`] to opt into evicting
    /// excess pre-existing entries. On error, the owned store is dropped; its
    /// destructor still applies.
    pub async fn new(
        max_capacity: NonZeroUsize,
        protected_capacity: usize,
        store: S,
    ) -> CacheBrownsResult<Self> {
        Self::initialize(max_capacity, protected_capacity, store, false).await
    }

    /// Like [`Self::new`], but evicts excess pre-existing entries from probationary
    /// in the underlying store's iteration order until the total capacity is met.
    ///
    /// Invalid limits or eviction failures return an error. If eviction fails,
    /// previously completed deletions are not rolled back.
    pub async fn new_trimming(
        max_capacity: NonZeroUsize,
        protected_capacity: usize,
        store: S,
    ) -> CacheBrownsResult<Self> {
        Self::initialize(max_capacity, protected_capacity, store, true).await
    }

    async fn initialize(
        max_capacity: NonZeroUsize,
        protected_capacity: usize,
        store: S,
        trim: bool,
    ) -> CacheBrownsResult<Self> {
        if protected_capacity >= max_capacity.get() {
            return Err(Box::new(io::Error::new(
                io::ErrorKind::InvalidInput,
                "protected capacity must be less than total capacity",
            )));
        }

        let probationary: VecDeque<_> = store.keys().await.collect();
        if !trim {
            super::validate_initial_capacity(probationary.len(), max_capacity)?;
        }
        let mut slru = Self {
            store,
            usage: Mutex::new(Usage {
                probationary,
                protected: VecDeque::new(),
            }),
            max_capacity,
            protected_capacity,
        };
        while slru.usage.get_mut().unwrap().len() > max_capacity.get() {
            slru.evict().await?;
        }
        Ok(slru)
    }

    async fn evict(&mut self) -> CacheBrownsResult<()> {
        let key = self
            .usage
            .get_mut()
            .unwrap()
            .probationary
            .front()
            .expect("a full SLRU cache has a probationary entry")
            .clone();
        self.store.delete(&key).await?;
        self.usage.get_mut().unwrap().remove(&key);
        Ok(())
    }
}

impl<Key, Value, S> Store for SlruReplacement<Key, Value, S>
where
    Key: Eq + Clone + Send + Sync,
    Value: Clone + Send + Sync,
    S: Store<Key = Key, Value = Value> + Sync,
{
    type Key = Key;
    type Value = Value;
    type KeyIterator = vec::IntoIter<Key>;
    type FlushResultIterator = vec::IntoIter<CacheBrownsResult<Key>>;

    async fn get<Q: Borrow<Key> + Sync>(&self, key: &Q) -> Option<Value> {
        let value = self.store.get(key).await;
        if value.is_some() {
            self.usage
                .lock()
                .unwrap()
                .touch(key.borrow(), self.protected_capacity);
        }
        value
    }

    async fn poke<Q: Borrow<Key> + Sync>(&self, key: &Q) {
        self.store.poke(key).await;
        self.usage
            .lock()
            .unwrap()
            .touch(key.borrow(), self.protected_capacity);
    }

    async fn peek<Q: Borrow<Key> + Sync>(&self, key: &Q) -> Option<Value> {
        self.store.peek(key).await
    }

    async fn put(&mut self, key: Key, value: Value) -> CacheBrownsResult<()> {
        let usage = self.usage.get_mut().unwrap();
        let exists = usage.contains(&key);
        if !exists && usage.len() >= self.max_capacity.get() {
            self.evict().await?;
        }

        self.store.put(key.clone(), value).await?;
        let usage = self.usage.get_mut().unwrap();
        if exists {
            usage.touch(&key, self.protected_capacity);
        } else {
            usage.probationary.push_back(key);
        }
        Ok(())
    }

    async fn update(&mut self, key: Key, value: Value) -> CacheBrownsResult<()> {
        self.store.update(key, value).await
    }

    async fn delete<Q: Borrow<Key> + Sync>(&mut self, key: &Q) -> CacheBrownsResult<Option<Key>> {
        let removed = self.store.delete(key).await?;
        self.usage.get_mut().unwrap().remove(key.borrow());
        Ok(removed)
    }

    async fn take<Q: Borrow<Key> + Sync>(
        &mut self,
        key: &Q,
    ) -> CacheBrownsResult<Option<(Key, Value)>> {
        let removed = self.store.take(key).await?;
        self.usage.get_mut().unwrap().remove(key.borrow());
        Ok(removed)
    }

    async fn flush(&mut self) -> Self::FlushResultIterator {
        let results = self.store.flush().await.collect::<Vec<_>>();
        let usage = self.usage.get_mut().unwrap();
        for key in results.iter().filter_map(|result| result.as_ref().ok()) {
            usage.remove(key);
        }
        results.into_iter()
    }

    async fn keys(&self) -> Self::KeyIterator {
        let usage = self.usage.lock().unwrap();
        usage
            .probationary
            .iter()
            .chain(&usage.protected)
            .cloned()
            .collect::<Vec<_>>()
            .into_iter()
    }

    async fn contains<Q: Borrow<Key> + Sync>(&self, key: &Q) -> bool {
        self.usage.lock().unwrap().contains(key.borrow())
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, io, num::NonZeroUsize, sync::Barrier, thread};

    use super::SlruReplacement;
    use crate::store::{
        Store,
        memory::MemoryStore,
        test_helpers::{MockStore, MockStoreWrapper},
    };

    async fn slru(
        capacity: usize,
        protected: usize,
    ) -> SlruReplacement<i32, i32, MemoryStore<i32, i32>> {
        SlruReplacement::new(
            NonZeroUsize::new(capacity).unwrap(),
            protected,
            MemoryStore::new(),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn promotion_refresh_and_demotion_determine_eviction() {
        let mut store = slru(4, 2).await;
        for key in 1..=4 {
            store.put(key, key).await.unwrap();
        }
        assert_eq!(Some(1), store.get(&1).await);
        store.get(&2).await;
        store.get(&1).await;
        store.get(&3).await;
        // Protected is [1, 3]; demoted 2 follows 4 in probationary.
        store.put(5, 5).await.unwrap();
        assert!(!store.contains(&4).await);
        assert!(store.contains(&2).await);
        store.put(6, 6).await.unwrap();
        assert!(!store.contains(&2).await);
        assert_eq!(Some(1), store.peek(&1).await);
        assert_eq!(Some(3), store.peek(&3).await);
    }

    #[tokio::test]
    async fn hot_entries_survive_a_scan() {
        let mut store = slru(3, 2).await;
        for key in 1..=2 {
            store.put(key, key).await.unwrap();
            store.get(&key).await;
        }
        for key in 3..20 {
            store.put(key, key).await.unwrap();
        }
        assert_eq!(Some(1), store.peek(&1).await);
        assert_eq!(Some(2), store.peek(&2).await);
        assert_eq!(3, store.keys().await.count());
    }

    #[tokio::test]
    async fn poke_promotes_but_inspection_and_update_do_not() {
        let mut store = slru(3, 1).await;
        for key in 1..=3 {
            store.put(key, key).await.unwrap();
        }
        store.poke(&1).await;
        store.poke(&99).await;
        assert_eq!(None, store.get(&99).await);
        assert_eq!(Some(2), store.peek(&2).await);
        assert!(store.contains(&2).await);
        assert_eq!(3, store.keys().await.count());
        store.update(2, 20).await.unwrap();
        store.update(99, 99).await.unwrap();
        assert_eq!(Some(20), store.peek(&2).await);
        store.put(4, 4).await.unwrap();
        assert!(!store.contains(&2).await);
        assert!(store.contains(&1).await);
        assert!(!store.contains(&99).await);
    }

    #[tokio::test]
    async fn overwriting_promotes_without_eviction_or_duplicate_keys() {
        let mut store = slru(2, 1).await;
        store.put(1, 1).await.unwrap();
        store.put(2, 2).await.unwrap();
        store.put(1, 10).await.unwrap();
        assert_eq!(2, store.keys().await.count());
        assert_eq!(Some(10), store.peek(&1).await);
        assert_eq!(Some(2), store.peek(&2).await);
        store.put(3, 3).await.unwrap();
        assert!(!store.contains(&2).await);
        assert!(store.contains(&1).await);
    }

    #[tokio::test]
    async fn zero_protected_capacity_is_lru_even_with_one_slot() {
        for capacity in [1, 3] {
            let mut store = slru(capacity, 0).await;
            for key in 1..=capacity as i32 {
                store.put(key, key).await.unwrap();
            }
            store.get(&1).await;
            store.put(4, 4).await.unwrap();
            let evicted = if capacity == 1 { 1 } else { 2 };
            assert!(!store.contains(&evicted).await);
            assert_eq!(capacity, store.keys().await.count());
        }
    }

    #[tokio::test]
    async fn invalid_protected_limits_are_rejected() {
        for protected in [2, 3] {
            assert!(
                SlruReplacement::new(
                    NonZeroUsize::new(2).unwrap(),
                    protected,
                    MemoryStore::<i32, i32>::new(),
                )
                .await
                .is_err()
            );
            assert!(
                SlruReplacement::new_trimming(
                    NonZeroUsize::new(2).unwrap(),
                    protected,
                    MemoryStore::<i32, i32>::new(),
                )
                .await
                .is_err()
            );
        }
    }

    #[tokio::test]
    async fn oversized_store_is_rejected_without_deletion() {
        let mut mock = MockStore::new();
        mock.expect_keys().returning(|| vec![&1, &2].into_iter());
        mock.expect_delete().never();
        let error = SlruReplacement::new(
            NonZeroUsize::new(1).unwrap(),
            0,
            MockStoreWrapper::new(mock),
        )
        .await
        .err()
        .expect("an oversized store must be rejected");
        assert_eq!(
            io::ErrorKind::InvalidInput,
            error.downcast_ref::<io::Error>().unwrap().kind()
        );
    }

    #[tokio::test]
    async fn existing_data_within_capacity_is_preserved_by_both_constructors() {
        for capacity in [2, 3] {
            for trim in [false, true] {
                let inner = MemoryStore::from(HashMap::from([(1, 10), (2, 20)]));
                let capacity = NonZeroUsize::new(capacity).unwrap();
                let store = if trim {
                    SlruReplacement::new_trimming(capacity, 1, inner).await
                } else {
                    SlruReplacement::new(capacity, 1, inner).await
                }
                .unwrap();
                assert_eq!(2, store.keys().await.count());
                assert_eq!(Some(10), store.peek(&1).await);
                assert_eq!(Some(20), store.peek(&2).await);
                assert_eq!(2, store.usage.lock().unwrap().probationary.len());
                assert!(store.usage.lock().unwrap().protected.is_empty());
            }
        }
    }

    #[tokio::test]
    async fn existing_data_is_tracked_and_trimmed() {
        let inner = MemoryStore::from(HashMap::from([(1, 10), (2, 20), (3, 30)]));
        let store = SlruReplacement::new_trimming(NonZeroUsize::new(2).unwrap(), 1, inner)
            .await
            .unwrap();
        assert_eq!(2, store.keys().await.count());
        assert_eq!(2, store.store.keys().await.count());
        for key in store.keys().await {
            assert_eq!(Some(key * 10), store.peek(&key).await);
        }
    }

    #[tokio::test]
    async fn delete_take_and_flush_remove_tracking_from_both_segments() {
        let mut store = slru(4, 2).await;
        for key in 1..=4 {
            store.put(key, key * 10).await.unwrap();
        }
        store.get(&1).await;
        store.get(&2).await;
        assert_eq!(Some(1), store.delete(&1).await.unwrap());
        assert_eq!(Some((3, 30)), store.take(&3).await.unwrap());
        assert_eq!(None, store.take(&99).await.unwrap());
        assert_eq!(None, store.delete(&99).await.unwrap());
        assert!(!store.contains(&1).await);
        assert!(!store.contains(&3).await);
        let mut flushed: Vec<_> = store.flush().await.map(Result::unwrap).collect();
        flushed.sort();
        assert_eq!(vec![2, 4], flushed);
        assert_eq!(0, store.keys().await.count());
        assert_eq!(0, store.store.keys().await.count());
        store.put(5, 50).await.unwrap();
        assert_eq!(Some(50), store.get(&5).await);
    }

    #[tokio::test]
    async fn concurrent_hits_preserve_tracking() {
        let mut store = slru(3, 2).await;
        for key in 1..=3 {
            store.put(key, key).await.unwrap();
        }
        let barrier = Barrier::new(3);
        thread::scope(|scope| {
            for key in 1..=3 {
                let store = &store;
                let barrier = &barrier;
                scope.spawn(move || {
                    let runtime = tokio::runtime::Builder::new_current_thread()
                        .build()
                        .unwrap();
                    barrier.wait();
                    runtime.block_on(async {
                        for _ in 0..100 {
                            assert_eq!(Some(key), store.get(&key).await);
                            store.poke(&key).await;
                        }
                    });
                });
            }
        });
        let mut keys: Vec<_> = store.keys().await.collect();
        keys.sort();
        assert_eq!(vec![1, 2, 3], keys);
        assert_eq!(2, store.usage.lock().unwrap().protected.len());
    }

    #[tokio::test]
    async fn failed_writes_do_not_add_or_promote_keys() {
        let mut mock = MockStore::new();
        mock.expect_keys().returning(|| vec![&1, &2].into_iter());
        mock.expect_put()
            .times(2)
            .returning(|_, _| Err(Box::new(io::Error::other("write failed"))));
        mock.expect_delete()
            .withf(|key| *key == 1)
            .once()
            .returning(|key| Ok(Some(*key)));
        let mut store = SlruReplacement::new(
            NonZeroUsize::new(2).unwrap(),
            1,
            MockStoreWrapper::new(mock),
        )
        .await
        .unwrap();
        assert!(store.put(1, 10).await.is_err());
        assert!(store.put(3, 30).await.is_err());
        assert_eq!(vec![2], store.keys().await.collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn failed_removals_preserve_tracking_and_block_insertion() {
        let mut mock = MockStore::new();
        mock.expect_keys().returning(|| vec![&1].into_iter());
        mock.expect_delete()
            .times(2)
            .returning(|_| Err(Box::new(io::Error::other("delete failed"))));
        mock.expect_take()
            .once()
            .returning(|_| Err(Box::new(io::Error::other("take failed"))));
        let mut store = SlruReplacement::new(
            NonZeroUsize::new(1).unwrap(),
            0,
            MockStoreWrapper::new(mock),
        )
        .await
        .unwrap();
        assert!(store.delete(&1).await.is_err());
        assert!(store.take(&1).await.is_err());
        assert!(store.put(2, 2).await.is_err());
        assert_eq!(vec![1], store.keys().await.collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn partial_flush_preserves_failed_entries() {
        let mut mock = MockStore::new();
        mock.expect_keys()
            .returning(|| vec![&1, &2, &3].into_iter());
        mock.expect_poke().once().returning(|_| ());
        mock.expect_flush().once().returning(|| {
            vec![
                Ok(1),
                Err(Box::new(io::Error::other("flush failed")) as _),
                Ok(3),
            ]
            .into_iter()
        });
        let mut store = SlruReplacement::new(
            NonZeroUsize::new(3).unwrap(),
            1,
            MockStoreWrapper::new(mock),
        )
        .await
        .unwrap();
        store.poke(&2).await;
        let results: Vec<_> = store.flush().await.collect();
        assert_eq!(3, results.len());
        assert!(results[1].is_err());
        assert_eq!(vec![2], store.keys().await.collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn initial_eviction_failure_is_propagated() {
        let mut mock = MockStore::new();
        mock.expect_keys().returning(|| vec![&1, &2].into_iter());
        mock.expect_delete()
            .once()
            .returning(|_| Err(Box::new(io::Error::other("delete failed"))));
        assert!(
            SlruReplacement::new_trimming(
                NonZeroUsize::new(1).unwrap(),
                0,
                MockStoreWrapper::new(mock),
            )
            .await
            .is_err()
        );
    }
}
