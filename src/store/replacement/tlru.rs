use std::{
    borrow::Borrow, collections::VecDeque, hash::Hash, num::NonZeroUsize, sync::Mutex,
    time::Instant, vec,
};

use super::ttl::TtlReplacement;
use crate::{CacheBrownsResult, store::Store};

/// Time-aware Least Recently Used replacement over an arbitrary [`Store`].
///
/// The `time_to_use` function calculates a local expiration timestamp from each key and value.
/// It can combine publisher-provided lifetimes with local policy. Deadlines are exclusive:
/// expired entries are invisible to reads, membership checks, and key enumeration. Reads do not
/// extend their lifetime. Expired data is physically removed on the next put, or by delete,
/// take, or flush; there is no background expiration task.
///
/// A put first removes expired entries. At capacity, it evicts the least recently used entry
/// among those with deadlines no later than the incoming entry's deadline. If that subset is
/// empty, it evicts the least recently used entry overall. A put whose deadline has already
/// elapsed is not admitted and removes any previous value for that key.
///
/// Successful gets, pokes, and puts mark entries as most recently used. Peek, contains, keys,
/// and update do not change usage order. Successful puts and updates recalculate the deadline;
/// update never revives an expired entry.
///
/// Expiration is provided by an inner [`TtlReplacement`]. Usage metadata is synchronized and
/// uses linear scans in the number of tracked entries. All metadata is volatile.
/// On construction, existing values receive freshly calculated deadlines and an arbitrary usage
/// order based on the underlying key iterator. [`Self::new`] rejects oversized stores before
/// removing any data; [`Self::new_trimming`] opts into evicting excess entries. Both constructors
/// remove expired entries from accepted stores. The underlying store must support concurrent
/// reads to share this replacement across threads.
///
/// ```
/// use std::{num::NonZeroUsize, time::{Duration, Instant}};
/// use cache_browns::store::{Store, memory::MemoryStore, replacement::tlru::TlruReplacement};
///
/// # async fn example() -> cache_browns::CacheBrownsResult<()> {
/// let mut cache = TlruReplacement::new(
///     NonZeroUsize::new(100).unwrap(),
///     MemoryStore::<String, String>::new(),
///     |_key, _value| Instant::now() + Duration::from_secs(60),
/// ).await?;
/// cache.put("key".into(), "value".into()).await?;
/// assert_eq!(cache.get(&"key".to_owned()).await, Some("value".to_owned()));
/// # Ok(())
/// # }
/// ```
pub struct TlruReplacement<Key, Value, S, F>
where
    S: Store<Key = Key, Value = Value>,
{
    store: TtlReplacement<Key, Value, S, F>,
    entries: Mutex<VecDeque<Key>>,
    max_capacity: NonZeroUsize,
}

impl<Key, Value, S, F> TlruReplacement<Key, Value, S, F>
where
    Key: Eq + Hash + Clone + Send + Sync,
    Value: Clone + Send + Sync,
    S: Store<Key = Key, Value = Value> + Sync,
    F: Fn(&Key, &Value) -> Instant + Send + Sync,
{
    /// Constructs a replacement, rejecting stores with more keys than `max_capacity`.
    ///
    /// Capacity is checked before calculating deadlines or deleting expired entries, so even
    /// expired entries count toward this check. Use [`Self::new_trimming`] to opt into cleanup
    /// and capacity eviction for an oversized store.
    pub async fn new(
        max_capacity: NonZeroUsize,
        store: S,
        time_to_use: F,
    ) -> CacheBrownsResult<Self> {
        let count = store.keys().await.count();
        if count > max_capacity.get() {
            return Err(Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("store contains {count} entries, exceeding TLRU capacity {max_capacity}"),
            )));
        }
        Self::new_trimming(max_capacity, store, time_to_use).await
    }

    /// Constructs a replacement, removing expired entries and evicting excess entries.
    ///
    /// Initial usage order follows the underlying store's arbitrary key order. Deletion errors
    /// are propagated; earlier successful removals are not rolled back.
    pub async fn new_trimming(
        max_capacity: NonZeroUsize,
        store: S,
        time_to_use: F,
    ) -> CacheBrownsResult<Self> {
        let mut replacement = Self {
            store: TtlReplacement::new(store, time_to_use).await?,
            entries: Mutex::new(VecDeque::new()),
            max_capacity,
        };

        for key in replacement.store.keys().await {
            replacement
                .entries
                .get_mut()
                .expect("TLRU metadata lock poisoned")
                .push_back(key);
        }

        while replacement
            .entries
            .get_mut()
            .expect("TLRU metadata lock poisoned")
            .len()
            > max_capacity.get()
        {
            let key = replacement
                .entries
                .get_mut()
                .expect("TLRU metadata lock poisoned")
                .front()
                .expect("TLRU exceeds nonzero capacity")
                .clone();
            replacement.delete(&key).await?;
        }

        Ok(replacement)
    }

    fn mark_as_most_recent(&self, key: &Key) {
        let mut entries = self.entries.lock().expect("TLRU metadata lock poisoned");
        if self.store.is_live(key)
            && let Some(index) = entries.iter().position(|entry| entry == key)
        {
            let entry = entries.remove(index).expect("TLRU entry exists");
            entries.push_back(entry);
        }
    }

    fn remove_metadata(&mut self, key: &Key) {
        self.entries
            .get_mut()
            .expect("TLRU metadata lock poisoned")
            .retain(|entry| entry != key);
    }

    async fn remove_expired(&mut self) -> CacheBrownsResult<()> {
        let result = self.store.remove_expired().await;
        self.entries
            .get_mut()
            .expect("TLRU metadata lock poisoned")
            .retain(|key| self.store.deadlines.contains_key(key));
        result
    }
}

impl<Key, Value, S, F> Store for TlruReplacement<Key, Value, S, F>
where
    Key: Eq + Hash + Clone + Send + Sync,
    Value: Clone + Send + Sync,
    S: Store<Key = Key, Value = Value> + Sync,
    F: Fn(&Key, &Value) -> Instant + Send + Sync,
{
    type Key = Key;
    type Value = Value;
    type KeyIterator = vec::IntoIter<Key>;
    type FlushResultIterator = vec::IntoIter<CacheBrownsResult<Key>>;

    async fn get<Q: Borrow<Key> + Sync>(&self, key: &Q) -> Option<Value> {
        let value = self.store.get(key).await;
        if value.is_some() {
            self.mark_as_most_recent(key.borrow());
        }
        value
    }

    async fn poke<Q: Borrow<Key> + Sync>(&self, key: &Q) {
        self.store.poke(key).await;
        self.mark_as_most_recent(key.borrow());
    }

    async fn peek<Q: Borrow<Key> + Sync>(&self, key: &Q) -> Option<Value> {
        self.store.peek(key).await
    }

    async fn put(&mut self, key: Key, value: Value) -> CacheBrownsResult<()> {
        let expires_at = (self.store.time_to_use)(&key, &value);
        self.remove_expired().await?;
        if expires_at <= Instant::now() {
            self.delete(&key).await?;
            return Ok(());
        }

        let victim = {
            let entries = self.entries.get_mut().expect("TLRU metadata lock poisoned");
            if entries.len() >= self.max_capacity.get() && !entries.contains(&key) {
                entries
                    .iter()
                    .find(|entry| {
                        self.store
                            .deadlines
                            .get(*entry)
                            .is_some_and(|d| *d <= expires_at)
                    })
                    .or_else(|| entries.front())
                    .cloned()
            } else {
                None
            }
        };
        if let Some(victim) = victim {
            self.delete(&victim).await?;
        }

        self.store
            .put_with_deadline(key.clone(), value, expires_at)
            .await?;
        self.remove_metadata(&key);
        if self.store.deadlines.contains_key(&key) {
            self.entries
                .get_mut()
                .expect("TLRU metadata lock poisoned")
                .push_back(key);
        }
        Ok(())
    }

    async fn update(&mut self, key: Key, value: Value) -> CacheBrownsResult<()> {
        self.store.update(key.clone(), value).await?;
        if !self.store.deadlines.contains_key(&key) {
            self.remove_metadata(&key);
        }
        Ok(())
    }

    async fn delete<Q: Borrow<Key> + Sync>(&mut self, key: &Q) -> CacheBrownsResult<Option<Key>> {
        let result = self.store.delete(key).await?;
        self.remove_metadata(key.borrow());
        Ok(result)
    }

    async fn take<Q: Borrow<Key> + Sync>(
        &mut self,
        key: &Q,
    ) -> CacheBrownsResult<Option<(Key, Value)>> {
        let result = self.store.take(key).await?;
        self.remove_metadata(key.borrow());
        Ok(result)
    }

    async fn flush(&mut self) -> Self::FlushResultIterator {
        let mut results = Vec::new();
        for result in self.store.flush().await {
            if let Ok(key) = &result {
                self.remove_metadata(key);
            }
            results.push(result);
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
    use std::{collections::HashMap, io, time::Duration};

    use super::*;
    use crate::store::{
        memory::MemoryStore,
        test_helpers::{MockStore, MockStoreWrapper},
    };

    fn deadline(_: &i32, seconds: &i32) -> Instant {
        Instant::now() + Duration::from_secs(*seconds as u64)
    }

    async fn tlru(
        capacity: usize,
    ) -> TlruReplacement<
        i32,
        i32,
        MemoryStore<i32, i32>,
        impl Fn(&i32, &i32) -> Instant + Send + Sync,
    > {
        TlruReplacement::new(
            NonZeroUsize::new(capacity).unwrap(),
            MemoryStore::new(),
            deadline,
        )
        .await
        .unwrap()
    }

    fn expire<S, F>(store: &mut TlruReplacement<i32, i32, S, F>, key: i32)
    where
        S: Store<Key = i32, Value = i32>,
    {
        store.store.deadlines.insert(key, Instant::now());
    }

    fn error() -> Box<dyn std::error::Error + Send> {
        Box::new(io::Error::other("store failure"))
    }

    #[tokio::test]
    async fn eviction_uses_lru_within_deadline_subset() {
        let mut store = tlru(3).await;
        store.put(1, 3600).await.unwrap();
        store.put(2, 600).await.unwrap();
        store.put(3, 600).await.unwrap();
        assert_eq!(Some(600), store.get(&2).await);

        store.put(4, 1200).await.unwrap();

        assert!(store.contains(&1).await);
        assert!(store.contains(&2).await);
        assert!(!store.contains(&3).await);
        assert!(store.contains(&4).await);
    }

    #[tokio::test]
    async fn equal_deadlines_qualify_for_the_eviction_subset() {
        let short = Instant::now() + Duration::from_secs(600);
        let long = short + Duration::from_secs(600);
        let mut store = TlruReplacement::new(
            NonZeroUsize::new(2).unwrap(),
            MemoryStore::new(),
            |_: &i32, value: &i32| if *value == 1 { long } else { short },
        )
        .await
        .unwrap();
        store.put(1, 1).await.unwrap();
        store.put(2, 2).await.unwrap();
        store.put(3, 2).await.unwrap();
        assert!(store.contains(&1).await);
        assert!(!store.contains(&2).await);
        assert!(store.contains(&3).await);
    }

    #[tokio::test]
    async fn empty_subset_falls_back_to_lru_and_poke_marks_recent() {
        let mut store = tlru(2).await;
        store.put(1, 3600).await.unwrap();
        store.put(2, 3600).await.unwrap();
        store.poke(&1).await;
        store.poke(&99).await;
        store.put(3, 600).await.unwrap();
        assert!(store.contains(&1).await);
        assert!(!store.contains(&2).await);
        assert!(store.contains(&3).await);
    }

    #[tokio::test]
    async fn platform_reads_and_updates_preserve_order() {
        let mut store = tlru(2).await;
        store.put(1, 600).await.unwrap();
        store.put(2, 600).await.unwrap();
        assert_eq!(Some(600), store.peek(&1).await);
        assert!(store.contains(&1).await);
        assert_eq!(2, store.keys().await.len());
        store.update(1, 1200).await.unwrap();
        store.put(3, 3600).await.unwrap();
        assert!(!store.contains(&1).await);
        assert!(store.contains(&2).await);
    }

    #[tokio::test]
    async fn expired_entries_are_hidden_and_reclaimed_before_live_entries() {
        let mut store = tlru(2).await;
        store.put(1, 600).await.unwrap();
        store.put(2, 600).await.unwrap();
        expire(&mut store, 2);

        assert_eq!(None, store.get(&2).await);
        assert_eq!(None, store.peek(&2).await);
        assert!(!store.contains(&2).await);
        assert_eq!(vec![1], store.keys().await.collect::<Vec<_>>());
        store.poke(&2).await;
        store.update(2, 3600).await.unwrap();
        assert_eq!(None, store.get(&2).await);
        assert_eq!(Some(600), store.store.store.peek(&2).await);

        store.put(3, 3600).await.unwrap();
        assert!(store.contains(&1).await);
        assert!(!store.store.store.contains(&2).await);
        assert!(store.contains(&3).await);
    }

    #[tokio::test]
    async fn put_refreshes_deadline_and_recency_without_evicting() {
        let mut store = tlru(2).await;
        store.put(1, 600).await.unwrap();
        store.put(2, 600).await.unwrap();
        store.put(1, 1200).await.unwrap();
        assert_eq!(Some(1200), store.peek(&1).await);
        assert_eq!(2, store.keys().await.len());
        store.put(3, 3600).await.unwrap();
        assert!(store.contains(&1).await);
        assert!(!store.contains(&2).await);

        expire(&mut store, 1);
        store.put(1, 3600).await.unwrap();
        assert_eq!(Some(3600), store.get(&1).await);
    }

    #[tokio::test]
    async fn elapsed_deadlines_are_not_admitted_and_replace_old_values() {
        let mut store = tlru(2).await;
        store.put(1, 600).await.unwrap();
        store.put(2, 0).await.unwrap();
        assert!(!store.store.store.contains(&2).await);
        store.put(1, 0).await.unwrap();
        assert!(!store.store.store.contains(&1).await);
        store.put(3, 600).await.unwrap();
        store.update(3, 0).await.unwrap();
        assert!(!store.store.store.contains(&3).await);
        store.update(4, 600).await.unwrap();
        assert_eq!(0, store.keys().await.len());
    }

    #[tokio::test]
    async fn initialization_expires_and_trims_preexisting_data() {
        let underlying = MemoryStore::from(HashMap::from([(1, 600), (2, 0), (3, 600), (4, 600)]));
        let store =
            TlruReplacement::new_trimming(NonZeroUsize::new(2).unwrap(), underlying, deadline)
                .await
                .unwrap();
        assert_eq!(2, store.keys().await.len());
        assert_eq!(2, store.store.store.keys().await.len());
        assert!(!store.store.store.contains(&2).await);
        for key in store.keys().await {
            assert_eq!(Some(600), store.get(&key).await);
        }
    }

    #[tokio::test]
    async fn new_rejects_oversized_store_before_expiration_or_eviction() {
        let mut mock = MockStore::new();
        mock.expect_keys()
            .times(1)
            .returning(|| vec![&1, &2].into_iter());
        mock.expect_peek().never();
        mock.expect_delete().never();
        let result = TlruReplacement::new(
            NonZeroUsize::new(1).unwrap(),
            MockStoreWrapper::new(mock),
            |_: &i32, _: &i32| -> Instant {
                panic!("deadlines must not be calculated for a rejected store")
            },
        )
        .await;

        let error = result.err().expect("oversized store must be rejected");
        assert_eq!(
            io::ErrorKind::InvalidInput,
            error.downcast_ref::<io::Error>().unwrap().kind()
        );
    }

    #[tokio::test]
    async fn new_accepts_exact_capacity_and_removes_expired_entries() {
        let underlying = MemoryStore::from(HashMap::from([(1, 600), (2, 0)]));
        let store = TlruReplacement::new(NonZeroUsize::new(2).unwrap(), underlying, deadline)
            .await
            .unwrap();

        assert_eq!(vec![1], store.keys().await.collect::<Vec<_>>());
        assert_eq!(vec![1], store.store.store.keys().await.collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn trimming_propagates_capacity_eviction_failure() {
        let mut mock = MockStore::new();
        mock.expect_keys().returning(|| vec![&1, &2].into_iter());
        mock.expect_peek().returning(|_| Some(600));
        mock.expect_delete().times(1).returning(|_| Err(error()));
        let result = TlruReplacement::new_trimming(
            NonZeroUsize::new(1).unwrap(),
            MockStoreWrapper::new(mock),
            deadline,
        )
        .await;

        assert_eq!(
            "store failure",
            result
                .err()
                .expect("eviction error must propagate")
                .to_string()
        );
    }

    #[tokio::test]
    async fn delete_take_and_flush_keep_tracking_consistent() {
        let mut store = tlru(3).await;
        store.put(1, 600).await.unwrap();
        store.put(2, 600).await.unwrap();
        store.put(3, 600).await.unwrap();
        assert_eq!(Some(1), store.delete(&1).await.unwrap());
        assert_eq!(None, store.delete(&1).await.unwrap());
        assert_eq!(Some((2, 600)), store.take(&2).await.unwrap());
        assert_eq!(None, store.take(&2).await.unwrap());
        expire(&mut store, 3);
        assert_eq!(None, store.take(&3).await.unwrap());
        assert!(!store.store.store.contains(&3).await);
        store.put(4, 600).await.unwrap();
        assert_eq!(4, store.flush().await.next().unwrap().unwrap());
        assert_eq!(0, store.keys().await.len());
        assert_eq!(0, store.store.store.keys().await.len());
        store.put(5, 600).await.unwrap();
        assert_eq!(Some(600), store.get(&5).await);
    }

    #[tokio::test]
    async fn failed_put_does_not_add_metadata_or_refresh_existing_entry() {
        let mut mock = MockStore::new();
        mock.expect_keys().returning(|| vec![&1].into_iter());
        mock.expect_peek().returning(|_| Some(600));
        mock.expect_put().returning(|_, _| Err(error()));
        let mut store = TlruReplacement::new(
            NonZeroUsize::new(2).unwrap(),
            MockStoreWrapper::new(mock),
            deadline,
        )
        .await
        .unwrap();
        let original_deadline = store.store.deadlines[&1];

        assert!(store.put(2, 600).await.is_err());
        assert!(store.put(1, 3600).await.is_err());
        assert_eq!(vec![1], store.keys().await.collect::<Vec<_>>());
        assert_eq!(original_deadline, store.store.deadlines[&1]);
    }

    #[tokio::test]
    async fn failed_eviction_prevents_insertion_and_preserves_tracking() {
        let mut mock = MockStore::new();
        mock.expect_keys().returning(|| vec![&1].into_iter());
        mock.expect_peek().returning(|_| Some(600));
        mock.expect_delete()
            .withf(|key| *key == 1)
            .returning(|_| Err(error()));
        mock.expect_put().never();
        let mut store = TlruReplacement::new(
            NonZeroUsize::new(1).unwrap(),
            MockStoreWrapper::new(mock),
            deadline,
        )
        .await
        .unwrap();

        assert!(store.put(2, 1200).await.is_err());
        assert_eq!(vec![1], store.keys().await.collect::<Vec<_>>());
        expire(&mut store, 1);
        assert!(store.put(2, 1200).await.is_err());
        assert_eq!(1, store.entries.get_mut().unwrap().len());
    }

    #[tokio::test]
    async fn failed_mutations_and_partial_flush_preserve_retryable_metadata() {
        let mut mock = MockStore::new();
        mock.expect_keys().returning(|| vec![&1, &2].into_iter());
        mock.expect_peek().returning(|_| Some(600));
        mock.expect_update().returning(|_, _| Err(error()));
        mock.expect_delete().returning(|_| Err(error()));
        mock.expect_take().returning(|_| Err(error()));
        mock.expect_flush()
            .returning(|| vec![Ok(1), Err(error())].into_iter());
        let mut store = TlruReplacement::new(
            NonZeroUsize::new(2).unwrap(),
            MockStoreWrapper::new(mock),
            deadline,
        )
        .await
        .unwrap();
        let original_deadline = store.store.deadlines[&1];

        assert!(store.update(1, 3600).await.is_err());
        assert!(store.delete(&1).await.is_err());
        assert!(store.take(&1).await.is_err());
        assert_eq!(original_deadline, store.store.deadlines[&1]);
        assert_eq!(2, store.keys().await.len());
        let mut results = store.flush().await;
        assert_eq!(1, results.next().unwrap().unwrap());
        assert!(results.next().unwrap().is_err());
        assert_eq!(vec![2], store.keys().await.collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn shared_reads_are_send_and_sync() {
        let mut store = tlru(2).await;
        store.put(1, 600).await.unwrap();
        let store = std::sync::Arc::new(store);
        let reader = store.clone();
        let task = tokio::spawn(async move {
            for _ in 0..100 {
                assert_eq!(Some(600), reader.get(&1).await);
            }
        });
        for _ in 0..100 {
            store.poke(&1).await;
        }
        task.await.unwrap();
    }
}
