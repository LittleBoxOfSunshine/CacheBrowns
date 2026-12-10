//! Last-in, first-out replacement.

use std::{borrow::Borrow, num::NonZeroUsize, vec};

use crate::{CacheBrownsResult, store::Store};

/// A capacity-limited [`Store`] that evicts the newest most recently inserted key before
/// admitting a new key. The incoming key is not its own eviction victim.
///
/// Reads, overwrites, and updates preserve insertion order. Deleting and reinserting
/// a key makes it newest. Read side effects are forwarded to the wrapped store.
///
/// Insertion metadata is volatile. Construction tracks existing keys in the wrapped
/// store's iteration order; historical insertion times are not recovered from
/// persistent stores. [`Self::new`] rejects oversized stores. [`Self::new_trimming`]
/// explicitly opts into deleting excess entries during construction.
///
/// Eviction failures abort insertion. If insertion subsequently fails, an already
/// evicted entry remains absent. Metadata changes only after successful writes or
/// removals; errors are propagated without retrying. The wrapped store must not
/// mutate on a failed operation.
///
/// Membership checks and explicit removals take linear time in capacity. Eviction
/// and appending insertion metadata take constant and amortized constant time,
/// respectively. No read-side locking is needed.
pub struct LifoReplacement<Key, Value, S>
where
    S: Store<Key = Key, Value = Value>,
{
    store: S,
    order: Vec<Key>,
    max_capacity: NonZeroUsize,
}

impl<Key, Value, S> LifoReplacement<Key, Value, S>
where
    Key: Clone + Eq + Send + Sync,
    Value: Clone + Send + Sync,
    S: Store<Key = Key, Value = Value> + Send + Sync,
{
    /// Builds replacement metadata without deleting entries. Rejects oversized stores
    /// with an error reporting the entry count and configured capacity.
    ///
    /// On error, the owned store is dropped; its destructor's behavior still applies.
    pub async fn new(max_capacity: NonZeroUsize, store: S) -> CacheBrownsResult<Self> {
        Self::new_inner(max_capacity, store, false).await
    }

    /// Builds replacement metadata and deletes excess entries from the end of the
    /// store's key iteration order, not necessarily historical insertion order.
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
        let order: Vec<Key> = store.keys().await.collect();
        if !trim {
            super::validate_initial_capacity(order.len(), max_capacity)?;
        }
        let mut replacement = Self {
            store,
            order,
            max_capacity,
        };
        while replacement.order.len() > max_capacity.get() {
            replacement.evict().await?;
        }
        Ok(replacement)
    }

    fn forget(&mut self, key: &Key) {
        self.order.retain(|entry| entry != key);
    }

    async fn evict(&mut self) -> CacheBrownsResult<()> {
        let key = self.order.last().expect("eviction requires a resident key");
        self.store.delete(key).await?;
        self.order.pop();
        Ok(())
    }
}

impl<Key, Value, S> Store for LifoReplacement<Key, Value, S>
where
    Key: Clone + Eq + Send + Sync,
    Value: Clone + Send + Sync,
    S: Store<Key = Key, Value = Value> + Send + Sync,
{
    type Key = Key;
    type Value = Value;
    type KeyIterator = vec::IntoIter<Key>;
    type FlushResultIterator = vec::IntoIter<CacheBrownsResult<Key>>;

    async fn get<Q: Borrow<Key> + Sync>(&self, key: &Q) -> Option<Value> {
        self.store.get(key).await
    }

    async fn peek<Q: Borrow<Key> + Sync>(&self, key: &Q) -> Option<Value> {
        self.store.peek(key).await
    }

    async fn poke<Q: Borrow<Key> + Sync>(&self, key: &Q) {
        self.store.poke(key).await;
    }

    async fn put(&mut self, key: Key, value: Value) -> CacheBrownsResult<()> {
        let present = self.order.contains(&key);
        if !present && self.order.len() >= self.max_capacity.get() {
            self.evict().await?;
        }
        self.store.put(key.clone(), value).await?;
        if !present {
            self.order.push(key);
        }
        Ok(())
    }

    async fn update(&mut self, key: Key, value: Value) -> CacheBrownsResult<()> {
        self.store.update(key, value).await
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
        for key in results.iter().filter_map(|result| result.as_ref().ok()) {
            self.forget(key);
        }
        results.into_iter()
    }

    async fn keys(&self) -> Self::KeyIterator {
        self.order.clone().into_iter()
    }

    async fn contains<Q: Borrow<Key> + Sync>(&self, key: &Q) -> bool {
        self.order.contains(key.borrow())
    }
}

#[cfg(test)]
mod tests {
    use std::{io::Error, num::NonZeroUsize};

    use super::LifoReplacement;
    use crate::store::{
        Store,
        memory::MemoryStore,
        test_helpers::{MockStore, MockStoreWrapper},
    };

    fn capacity(n: usize) -> NonZeroUsize {
        NonZeroUsize::new(n).unwrap()
    }

    #[tokio::test]
    async fn new_rejects_oversized_store_without_deleting_entries() {
        let mut inner = MockStore::new();
        inner
            .expect_keys()
            .once()
            .returning(|| vec![&1, &2, &3].into_iter());
        let result = LifoReplacement::new(capacity(2), MockStoreWrapper::new(inner)).await;
        let error = result.err().expect("oversized store must be rejected");
        assert_eq!(
            error.to_string(),
            "Store contains 3 entries, exceeding capacity 2"
        );
    }

    #[test_case::test_case(0)]
    #[test_case::test_case(1)]
    #[test_case::test_case(2)]
    #[tokio::test]
    async fn new_accepts_stores_at_or_below_capacity(count: usize) {
        let mut inner = MockStore::new();
        inner.expect_keys().once().returning(move || {
            vec![&1, &2]
                .into_iter()
                .take(count)
                .collect::<Vec<_>>()
                .into_iter()
        });
        let store = LifoReplacement::new(capacity(2), MockStoreWrapper::new(inner))
            .await
            .unwrap();
        assert_eq!(store.keys().await.collect::<Vec<_>>(), vec![1, 2][..count]);
    }

    #[tokio::test]
    async fn evicts_newest_resident_without_reordering_on_reads_or_updates() {
        let mut store = LifoReplacement::new(capacity(3), MemoryStore::new())
            .await
            .unwrap();
        for key in [1, 2, 3] {
            store.put(key, key * 10).await.unwrap();
        }
        assert_eq!(store.get(&1).await, Some(10));
        assert_eq!(store.peek(&2).await, Some(20));
        store.poke(&1).await;
        store.poke(&99).await;
        assert_eq!(store.get(&99).await, None);
        store.put(1, 11).await.unwrap();
        store.update(2, 22).await.unwrap();
        store.update(99, 99).await.unwrap();
        assert_eq!(store.get(&1).await, Some(11));
        assert_eq!(store.get(&2).await, Some(22));
        assert_eq!(store.keys().await.collect::<Vec<_>>(), vec![1, 2, 3]);
        store.put(4, 40).await.unwrap();
        assert_eq!(store.get(&3).await, None);
        store.put(5, 50).await.unwrap();
        assert_eq!(store.get(&4).await, None);
        assert_eq!(store.keys().await.collect::<Vec<_>>(), vec![1, 2, 5]);
    }

    #[tokio::test]
    async fn reinsertion_take_and_flush_release_capacity() {
        let mut store = LifoReplacement::new(capacity(2), MemoryStore::new())
            .await
            .unwrap();
        store.put(1, 10).await.unwrap();
        store.put(2, 20).await.unwrap();
        assert_eq!(store.delete(&1).await.unwrap(), Some(1));
        assert_eq!(store.delete(&1).await.unwrap(), None);
        store.put(1, 11).await.unwrap();
        store.put(3, 30).await.unwrap();
        assert!(!store.contains(&1).await);
        assert_eq!(store.take(&2).await.unwrap(), Some((2, 20)));
        assert_eq!(store.take(&2).await.unwrap(), None);
        store.put(4, 40).await.unwrap();
        assert_eq!(store.keys().await.collect::<Vec<_>>(), vec![3, 4]);
        assert!(store.flush().await.all(|r| r.is_ok()));
        assert_eq!(store.keys().await.count(), 0);
        store.put(5, 50).await.unwrap();
        assert_eq!(store.get(&5).await, Some(50));
    }

    #[tokio::test]
    async fn capacity_one_retains_incoming_key() {
        let mut store = LifoReplacement::new(capacity(1), MemoryStore::new())
            .await
            .unwrap();
        for key in 0..4 {
            store.put(key, key).await.unwrap();
            assert_eq!(store.keys().await.collect::<Vec<_>>(), vec![key]);
        }
    }

    #[tokio::test]
    async fn initialization_trims_in_reverse_iteration_order() {
        let mut inner = MockStore::new();
        inner
            .expect_keys()
            .once()
            .returning(|| vec![&1, &2, &3, &4].into_iter());
        let mut sequence = mockall::Sequence::new();
        for key in [4, 3] {
            inner
                .expect_delete()
                .withf(move |k| *k == key)
                .once()
                .in_sequence(&mut sequence)
                .returning(move |_| Ok(Some(key)));
        }
        let store = LifoReplacement::new_trimming(capacity(2), MockStoreWrapper::new(inner))
            .await
            .unwrap();
        assert_eq!(store.keys().await.collect::<Vec<_>>(), vec![1, 2]);
    }

    #[tokio::test]
    async fn initialization_propagates_eviction_failure_without_retry() {
        let mut inner = MockStore::new();
        inner
            .expect_keys()
            .once()
            .returning(|| vec![&1, &2, &3].into_iter());
        let mut sequence = mockall::Sequence::new();
        inner
            .expect_delete()
            .withf(|k| *k == 3)
            .once()
            .in_sequence(&mut sequence)
            .returning(|_| Ok(Some(3)));
        inner
            .expect_delete()
            .withf(|k| *k == 2)
            .once()
            .in_sequence(&mut sequence)
            .returning(|_| Err(Box::new(Error::other("delete"))));
        assert!(
            LifoReplacement::new_trimming(capacity(1), MockStoreWrapper::new(inner))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn read_operations_forward_to_matching_inner_operations() {
        let mut inner = MockStore::new();
        inner
            .expect_keys()
            .once()
            .returning(|| vec![&1].into_iter());
        inner
            .expect_get()
            .withf(|k| *k == 1)
            .once()
            .returning(|_| Some(10));
        inner
            .expect_peek()
            .withf(|k| *k == 1)
            .once()
            .returning(|_| Some(11));
        inner
            .expect_poke()
            .withf(|k| *k == 1)
            .once()
            .return_const(());
        let store = LifoReplacement::new(capacity(1), MockStoreWrapper::new(inner))
            .await
            .unwrap();
        assert_eq!(store.get(&1).await, Some(10));
        assert_eq!(store.peek(&1).await, Some(11));
        store.poke(&1).await;
    }

    #[tokio::test]
    async fn failed_eviction_aborts_insert_and_preserves_order() {
        let mut inner = MockStore::new();
        inner
            .expect_keys()
            .once()
            .returning(|| vec![&1, &2].into_iter());
        inner
            .expect_delete()
            .withf(|k| *k == 2)
            .once()
            .returning(|_| Err(Box::new(Error::other("delete"))));
        let mut store = LifoReplacement::new(capacity(2), MockStoreWrapper::new(inner))
            .await
            .unwrap();
        assert!(store.put(3, 30).await.is_err());
        assert_eq!(store.keys().await.collect::<Vec<_>>(), vec![1, 2]);
    }

    #[tokio::test]
    async fn failed_write_after_eviction_does_not_create_phantom_key() {
        let mut inner = MockStore::new();
        inner
            .expect_keys()
            .once()
            .returning(|| vec![&1, &2].into_iter());
        inner
            .expect_delete()
            .withf(|k| *k == 2)
            .once()
            .returning(|_| Ok(Some(2)));
        inner
            .expect_put()
            .withf(|k, _| *k == 3)
            .once()
            .returning(|_, _| Err(Box::new(Error::other("put"))));
        let mut store = LifoReplacement::new(capacity(2), MockStoreWrapper::new(inner))
            .await
            .unwrap();
        assert!(store.put(3, 30).await.is_err());
        assert_eq!(store.keys().await.collect::<Vec<_>>(), vec![1]);
    }

    #[tokio::test]
    async fn failed_writes_and_removals_preserve_tracking() {
        let mut inner = MockStore::new();
        inner
            .expect_keys()
            .once()
            .returning(|| vec![&1].into_iter());
        inner
            .expect_put()
            .times(2)
            .returning(|_, _| Err(Box::new(Error::other("put"))));
        inner
            .expect_update()
            .once()
            .returning(|_, _| Err(Box::new(Error::other("update"))));
        inner
            .expect_delete()
            .once()
            .returning(|_| Err(Box::new(Error::other("delete"))));
        inner
            .expect_take()
            .once()
            .returning(|_| Err(Box::new(Error::other("take"))));
        let mut store = LifoReplacement::new(capacity(2), MockStoreWrapper::new(inner))
            .await
            .unwrap();
        assert!(store.put(2, 20).await.is_err());
        assert!(store.put(1, 11).await.is_err());
        assert!(store.update(1, 12).await.is_err());
        assert!(store.delete(&1).await.is_err());
        assert!(store.take(&1).await.is_err());
        assert_eq!(store.keys().await.collect::<Vec<_>>(), vec![1]);
    }

    #[tokio::test]
    async fn partial_flush_preserves_failed_entries_as_eviction_candidates() {
        let mut inner = MockStore::new();
        inner
            .expect_keys()
            .once()
            .returning(|| vec![&1, &2, &3].into_iter());
        inner.expect_flush().once().returning(|| {
            vec![
                Err(Box::new(Error::other("flush")) as Box<dyn std::error::Error + Send>),
                Ok(2),
                Err(Box::new(Error::other("flush")) as Box<dyn std::error::Error + Send>),
            ]
            .into_iter()
        });
        inner
            .expect_delete()
            .withf(|k| *k == 4)
            .once()
            .returning(|_| Ok(Some(4)));
        inner.expect_put().times(2).returning(|_, _| Ok(()));
        let mut store = LifoReplacement::new(capacity(3), MockStoreWrapper::new(inner))
            .await
            .unwrap();
        let results: Vec<_> = store.flush().await.collect();
        assert_eq!(results.len(), 3);
        assert!(results[0].is_err() && results[1].is_ok() && results[2].is_err());
        assert_eq!(store.keys().await.collect::<Vec<_>>(), vec![1, 3]);
        store.put(4, 40).await.unwrap();
        store.put(5, 50).await.unwrap();
        assert_eq!(store.keys().await.collect::<Vec<_>>(), vec![1, 3, 5]);
    }

    #[tokio::test]
    async fn missing_removals_clear_stale_metadata() {
        let mut inner = MockStore::new();
        inner
            .expect_keys()
            .once()
            .returning(|| vec![&1, &2].into_iter());
        inner.expect_delete().once().returning(|_| Ok(None));
        inner.expect_take().once().returning(|_| Ok(None));
        let mut store = LifoReplacement::new(capacity(2), MockStoreWrapper::new(inner))
            .await
            .unwrap();
        assert_eq!(store.delete(&1).await.unwrap(), None);
        assert_eq!(store.take(&2).await.unwrap(), None);
        assert_eq!(store.keys().await.count(), 0);
    }
}
