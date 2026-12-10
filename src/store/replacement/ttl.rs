use std::{borrow::Borrow, collections::HashMap, hash::Hash, time::Instant, vec};

use crate::{CacheBrownsResult, store::Store};

/// Time-to-live replacement over an arbitrary [`Store`].
///
/// The `time_to_use` function calculates a local expiration timestamp from each key and value.
/// For a fixed TTL, return `Instant::now() + ttl`. It can also combine a publisher's lifetime
/// with local policy. Deadlines are exclusive. Reads do not extend lifetimes; successful puts
/// and updates recalculate them. Update never revives an expired entry.
///
/// Expired entries are hidden from get, peek, contains, keys, and take. They are physically
/// removed on the next put, or by delete, take, or flush; there is no background task. Writing
/// an already elapsed deadline removes any previous value instead of admitting the new one.
/// Delete and flush report physical removals, including expired entries.
///
/// Metadata is volatile. Construction recalculates deadlines for pre-existing values and removes
/// expired entries. This replacement does not impose a capacity limit; compose it with a
/// capacity-based policy such as [`super::tlru::TlruReplacement`] when needed.
///
/// ```
/// use std::time::{Duration, Instant};
/// use cache_browns::store::{Store, memory::MemoryStore, replacement::ttl::TtlReplacement};
///
/// # async fn example() -> cache_browns::CacheBrownsResult<()> {
/// let mut cache = TtlReplacement::new(
///     MemoryStore::<String, String>::new(),
///     |_key, _value| Instant::now() + Duration::from_secs(60),
/// ).await?;
/// cache.put("key".into(), "value".into()).await?;
/// assert_eq!(cache.get(&"key".to_owned()).await, Some("value".to_owned()));
/// # Ok(())
/// # }
/// ```
pub struct TtlReplacement<Key, Value, S, F>
where
    S: Store<Key = Key, Value = Value>,
{
    pub(super) store: S,
    pub(super) deadlines: HashMap<Key, Instant>,
    pub(super) time_to_use: F,
}

impl<Key, Value, S, F> TtlReplacement<Key, Value, S, F>
where
    Key: Eq + Hash + Clone + Send + Sync,
    Value: Clone + Send + Sync,
    S: Store<Key = Key, Value = Value> + Sync,
    F: Fn(&Key, &Value) -> Instant + Send + Sync,
{
    pub async fn new(store: S, time_to_use: F) -> CacheBrownsResult<Self> {
        let mut replacement = Self {
            store,
            deadlines: HashMap::new(),
            time_to_use,
        };
        for key in replacement.store.keys().await {
            if let Some(value) = replacement.store.peek(&key).await {
                let expires_at = (replacement.time_to_use)(&key, &value);
                replacement.deadlines.insert(key, expires_at);
            }
        }
        replacement.remove_expired().await?;
        Ok(replacement)
    }

    pub(super) fn is_live(&self, key: &Key) -> bool {
        self.deadlines
            .get(key)
            .is_some_and(|deadline| *deadline > Instant::now())
    }

    pub(super) async fn remove_expired(&mut self) -> CacheBrownsResult<()> {
        let now = Instant::now();
        let expired: Vec<Key> = self
            .deadlines
            .iter()
            .filter(|(_, deadline)| **deadline <= now)
            .map(|(key, _)| key.clone())
            .collect();
        for key in expired {
            self.delete(&key).await?;
        }
        Ok(())
    }

    pub(super) async fn put_with_deadline(
        &mut self,
        key: Key,
        value: Value,
        expires_at: Instant,
    ) -> CacheBrownsResult<()> {
        if expires_at <= Instant::now() {
            self.delete(&key).await?;
            return Ok(());
        }
        self.store.put(key.clone(), value).await?;
        self.deadlines.insert(key, expires_at);
        Ok(())
    }
}

impl<Key, Value, S, F> Store for TtlReplacement<Key, Value, S, F>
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
        if !self.is_live(key.borrow()) {
            return None;
        }
        let value = self.store.get(key).await;
        self.is_live(key.borrow()).then_some(value).flatten()
    }

    async fn poke<Q: Borrow<Key> + Sync>(&self, key: &Q) {
        if self.is_live(key.borrow()) {
            self.store.poke(key).await;
        }
    }

    async fn peek<Q: Borrow<Key> + Sync>(&self, key: &Q) -> Option<Value> {
        if !self.is_live(key.borrow()) {
            return None;
        }
        let value = self.store.peek(key).await;
        self.is_live(key.borrow()).then_some(value).flatten()
    }

    async fn put(&mut self, key: Key, value: Value) -> CacheBrownsResult<()> {
        let expires_at = (self.time_to_use)(&key, &value);
        self.remove_expired().await?;
        self.put_with_deadline(key, value, expires_at).await
    }

    async fn update(&mut self, key: Key, value: Value) -> CacheBrownsResult<()> {
        if !self.is_live(&key) {
            return Ok(());
        }
        let expires_at = (self.time_to_use)(&key, &value);
        if expires_at <= Instant::now() {
            self.delete(&key).await?;
            return Ok(());
        }
        self.store.update(key.clone(), value).await?;
        self.deadlines.insert(key, expires_at);
        Ok(())
    }

    async fn delete<Q: Borrow<Key> + Sync>(&mut self, key: &Q) -> CacheBrownsResult<Option<Key>> {
        let result = self.store.delete(key).await?;
        self.deadlines.remove(key.borrow());
        Ok(result)
    }

    async fn take<Q: Borrow<Key> + Sync>(
        &mut self,
        key: &Q,
    ) -> CacheBrownsResult<Option<(Key, Value)>> {
        let was_live = self.is_live(key.borrow());
        let result = self.store.take(key).await?;
        let still_live = self.is_live(key.borrow());
        self.deadlines.remove(key.borrow());
        Ok(if was_live && still_live { result } else { None })
    }

    async fn flush(&mut self) -> Self::FlushResultIterator {
        let mut results = Vec::new();
        for result in self.store.flush().await {
            if let Ok(key) = &result {
                self.deadlines.remove(key);
            }
            results.push(result);
        }
        results.into_iter()
    }

    async fn keys(&self) -> Self::KeyIterator {
        let now = Instant::now();
        self.deadlines
            .iter()
            .filter(|(_, deadline)| **deadline > now)
            .map(|(key, _)| key.clone())
            .collect::<Vec<_>>()
            .into_iter()
    }

    async fn contains<Q: Borrow<Key> + Sync>(&self, key: &Q) -> bool {
        self.is_live(key.borrow()) && self.store.contains(key).await && self.is_live(key.borrow())
    }
}

#[cfg(test)]
mod tests {
    use std::{io, sync::Arc, time::Duration};

    use test_case::test_case;

    use super::*;
    use crate::store::{
        memory::MemoryStore,
        test_helpers::{MockStore, MockStoreWrapper},
    };

    fn error() -> Box<dyn std::error::Error + Send> {
        Box::new(io::Error::other("store failure"))
    }

    #[tokio::test]
    async fn per_entry_deadlines_hide_expired_data_and_put_reclaims_it() {
        let short = Instant::now() + Duration::from_secs(60);
        let long = short + Duration::from_secs(60);
        let mut store =
            TtlReplacement::new(
                MemoryStore::new(),
                |_: &i32, value: &i32| {
                    if *value == 1 { short } else { long }
                },
            )
            .await
            .unwrap();
        store.put(1, 1).await.unwrap();
        store.put(2, 2).await.unwrap();
        assert_eq!(Some(1), store.get(&1).await);
        assert_eq!(Some(1), store.peek(&1).await);
        assert_eq!(short, store.deadlines[&1]);
        assert_eq!(long, store.deadlines[&2]);

        store.deadlines.insert(1, Instant::now());
        assert_eq!(None, store.get(&1).await);
        assert_eq!(None, store.peek(&1).await);
        assert!(!store.contains(&1).await);
        assert_eq!(vec![2], store.keys().await.collect::<Vec<_>>());
        store.update(1, 2).await.unwrap();
        assert_eq!(None, store.get(&1).await);
        store.put(3, 2).await.unwrap();
        assert!(!store.store.contains(&1).await);
        assert_eq!(2, store.keys().await.len());
    }

    #[tokio::test]
    async fn successful_writes_refresh_deadlines_and_elapsed_writes_remove_data() {
        let now = Instant::now();
        let mut store = TtlReplacement::new(MemoryStore::new(), |_: &i32, seconds: &u64| {
            now + Duration::from_secs(*seconds)
        })
        .await
        .unwrap();
        store.put(1, 60).await.unwrap();
        store.update(1, 120).await.unwrap();
        assert_eq!(Some(120), store.get(&1).await);
        assert_eq!(now + Duration::from_secs(120), store.deadlines[&1]);
        store.deadlines.insert(1, now);
        store.put(1, 180).await.unwrap();
        assert_eq!(Some(180), store.get(&1).await);
        store.put(1, 0).await.unwrap();
        store.put(2, 0).await.unwrap();
        store.put(3, 60).await.unwrap();
        store.update(3, 0).await.unwrap();
        store.update(4, 60).await.unwrap();
        assert_eq!(0, store.keys().await.len());
        assert_eq!(0, store.store.keys().await.len());
    }

    #[tokio::test]
    async fn construction_rebuilds_deadlines_and_propagates_expiration_failure() {
        let now = Instant::now();
        let underlying = MemoryStore::from(HashMap::from([(1, false), (2, true)]));
        let store = TtlReplacement::new(underlying, |_: &i32, live: &bool| {
            if *live {
                now + Duration::from_secs(60)
            } else {
                now
            }
        })
        .await
        .unwrap();
        assert_eq!(vec![2], store.keys().await.collect::<Vec<_>>());
        assert_eq!(vec![2], store.store.keys().await.collect::<Vec<_>>());

        let mut mock = MockStore::new();
        mock.expect_keys().returning(|| vec![&1].into_iter());
        mock.expect_peek().returning(|_| Some(1));
        mock.expect_delete().times(1).returning(|_| Err(error()));
        assert!(
            TtlReplacement::new(MockStoreWrapper::new(mock), |_, _| now)
                .await
                .is_err()
        );
    }

    #[test_case("get")]
    #[test_case("peek")]
    #[test_case("contains")]
    #[test_case("take")]
    #[tokio::test]
    async fn data_expiring_during_underlying_read_is_not_returned(operation: &str) {
        let deadline = Instant::now() + Duration::from_millis(10);
        let wait_until_expired = move || {
            std::thread::sleep(deadline.saturating_duration_since(Instant::now()));
        };
        let mut mock = MockStore::new();
        mock.expect_get().returning(move |_| {
            wait_until_expired();
            Some(1)
        });
        mock.expect_peek().returning(move |_| {
            wait_until_expired();
            Some(1)
        });
        mock.expect_contains().returning(move |_| {
            wait_until_expired();
            true
        });
        mock.expect_take().returning(move |_| {
            wait_until_expired();
            Ok(Some((1, 1)))
        });
        // Build metadata directly to ensure the deadline is still live at the start of the read.
        let mut store = TtlReplacement {
            store: MockStoreWrapper::new(mock),
            deadlines: HashMap::from([(1, deadline)]),
            time_to_use: move |_: &i32, _: &i32| deadline,
        };
        match operation {
            "get" => assert_eq!(None, store.get(&1).await),
            "peek" => assert_eq!(None, store.peek(&1).await),
            "contains" => assert!(!store.contains(&1).await),
            "take" => assert_eq!(None, store.take(&1).await.unwrap()),
            _ => unreachable!(),
        }
    }

    #[tokio::test]
    async fn ttl_composes_with_tlru_without_recalculating_incoming_deadline() {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = calls.clone();
        let mut store = super::super::tlru::TlruReplacement::new(
            std::num::NonZeroUsize::new(1).unwrap(),
            MemoryStore::new(),
            move |_: &i32, _: &i32| {
                count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                Instant::now() + Duration::from_secs(60)
            },
        )
        .await
        .unwrap();
        store.put(1, 1).await.unwrap();
        store.put(2, 2).await.unwrap();
        assert_eq!(2, calls.load(std::sync::atomic::Ordering::Relaxed));
        assert!(!store.contains(&1).await);
        assert_eq!(Some(2), store.get(&2).await);
    }
}
