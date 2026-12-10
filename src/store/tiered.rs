use std::{
    borrow::Borrow,
    collections::{HashSet, hash_set},
    hash::Hash,
};

use itertools::Itertools;
use tokio::sync::RwLock;

use crate::{CacheBrownsResult, store::Store};
// Tiered works with ripple propagation
// So, if you want an LRU 2 tier (for scenario where you really just
// want memory cache that can persist between boots) you would do:
// Lru<Tiered<Mem,Disk
//
// Whereas if you want a true "tiered cache" like in a CPU, where the
// memory cache is smaller than the disk cache you would do:
// Tiered<Lru<Mem>,Disk

/// Determines if and how side effects should propagate through the [`Store`] tiers.
#[derive(Clone)]
pub enum RippleMode {
    /// Side effects propagate all the way to the bottom by invoking [`Store::poke`] repeatedly on
    /// all layers that weren't required to satisfy the request for data. This is used when you want
    /// the tiers to consider eviction based on the usage pattern of the whole tiered cache rather
    /// than
    ///
    /// For example, if we have a two tier cache of `Lru<Mem>; Lru<Disk>` and a [`Store::get`] call
    /// was satisfied by the Mem store, but we still want the usage order to be impacted in both
    /// tiers. If you have different tiers of different sizes, you may want the eviction policies
    /// + state to match.
    Unified,
    /// If a higher tier services the request, no side effects will propagate to the unused layers.
    /// This is used when you want each tier to consider data eviction independently based on its
    /// specific usage pattern rather than the usage pattern of the tiered store as a whole.
    ShortCircuit,
}

/// Implements a NINE Multi-level Cache (Neither Inclusive Nor Exclusive). See
/// [Wikipedia - Cache Inclusion Policy](https://en.wikipedia.org/wiki/Cache_inclusion_policy)
/// for a general introduction to this topic.
///
/// While the classification is accurate, the examples are not 1:1 as they discuss CPU caches. With
/// the [`TieredStore`] any store can be added as a tier and `Pure Store` implementations do not
/// have the notion of promote or demote operations.
///
/// Operations are applied to the lowest tier first, then propagate up the stack so long as each
/// tier continues to succeed. This is because [`Store`] operations are fallible, so we must guard
/// against potential rollbacks.
///
/// Imagine we have tiers `T1` and `T2`, both with eviction policies. If a record is updated in
/// `T1` but the update fails in `T2` we have a stale value. This isn't a problem in CPU caches
/// because writes are infallible, but we could have a situation where the eviction policy of `T1`
/// leads the value to be evicted. Now, the next read of the value will be exposed to the prior
/// state still held in `T2` effectively "rolling back" the data.
///
/// Tiers form one logical store: key enumeration includes every tier and deduplicates keys using
/// [`Eq`] and [`Hash`]. Enumeration order is unspecified.
pub struct TieredStore<Tier, Next> {
    inner: RwLock<Tier>,
    next: RwLock<Next>,
    ripple_mode: RippleMode,
}

impl<K, V, Tier, Next> TieredStore<Tier, Next>
where
    K: Clone,
    V: Clone,
    Tier: Store<Key = K, Value = V>,
    Next: Store<Key = K, Value = V>,
{
    async fn inner_put(
        next: &mut Next,
        inner: &mut Tier,
        key: K,
        value: V,
    ) -> CacheBrownsResult<()> {
        next.put(key.clone(), value.clone()).await?;
        inner.put(key, value).await
    }
}

impl<Tier> TieredStore<(), Tier>
where
    Tier: Store,
{
    pub fn new(ripple_mode: RippleMode, tier: Tier) -> Self {
        Self {
            inner: RwLock::new(()),
            next: RwLock::new(tier),
            ripple_mode,
        }
    }

    pub fn tier<Next>(self, next: Next) -> TieredStore<(), TieredStore<Tier, Next>>
    where
        Next: Store,
    {
        TieredStore {
            inner: self.inner,
            next: RwLock::new(TieredStore {
                inner: self.next,
                next: RwLock::new(next),
                ripple_mode: self.ripple_mode.clone(),
            }),
            ripple_mode: self.ripple_mode,
        }
    }
}

impl<K, Tier, Next> Store for TieredStore<Tier, Next>
where
    K: Clone + Eq + Hash + Send + Sync,
    Tier: Store<Key = K, Value = Next::Value> + Sync,
    Next: Store<Key = K> + Sync,
{
    type Key = Tier::Key;
    type Value = Tier::Value;
    type KeyIterator = hash_set::IntoIter<Self::Key>;
    type FlushResultIterator = std::vec::IntoIter<CacheBrownsResult<Self::Key>>;

    async fn get<Q: Borrow<Self::Key> + Sync>(&self, key: &Q) -> Option<Self::Value> {
        crate::legacy_lookup(self.try_get(key).await, "tiered.get")
    }

    async fn try_get<Q: Borrow<Self::Key> + Sync>(
        &self,
        key: &Q,
    ) -> CacheBrownsResult<Option<Self::Value>> {
        let (current_tier_value, read_error) = match self.inner.read().await.try_get(key).await {
            Ok(value) => (value, None),
            Err(error) => {
                crate::report_error("tiered.read", error.as_ref());
                (None, Some(error))
            }
        };

        // Walk down tiers until value is found.
        Ok(match current_tier_value {
            Some(value) => {
                // Tiers closer to top of stack are faster, so we want to exit early, but we need to
                // apply the appropriate ripple mode effects first.
                match self.ripple_mode {
                    RippleMode::Unified => {
                        self.next.read().await.poke(key).await;
                        Some(value)
                    }
                    RippleMode::ShortCircuit => Some(value),
                }
            }
            None => {
                let lower_tier_value = self.next.read().await.try_get(key).await?;
                match lower_tier_value {
                    None => {
                        if let Some(error) = read_error {
                            return Err(error);
                        }
                        None
                    }
                    Some(value) => {
                        // Best effort, there is no correctness issue we're just attempting to use
                        // the higher cache tier (i.e. self) for future reads.
                        if let Err(error) = self
                            .inner
                            .write()
                            .await
                            .put(key.borrow().clone(), value.clone())
                            .await
                        {
                            crate::report_error("tiered.promote", error.as_ref());
                        }
                        Some(value)
                    }
                }
            }
        })
    }

    async fn poke<Q: Borrow<Self::Key> + Sync>(&self, key: &Q) {
        self.next.read().await.poke(key).await;
        self.inner.read().await.poke(key).await;
    }

    async fn peek<Q: Borrow<Self::Key> + Sync>(&self, key: &Q) -> Option<Self::Value> {
        crate::legacy_lookup(self.try_peek(key).await, "tiered.peek")
    }

    async fn try_peek<Q: Borrow<Self::Key> + Sync>(
        &self,
        key: &Q,
    ) -> CacheBrownsResult<Option<Self::Value>> {
        // We want to exit on the cheapest value, as it will match all the way down.
        // No side effects exist to consider, so no propagation is needed.
        match self.inner.read().await.try_peek(key).await {
            Ok(Some(value)) => Ok(Some(value)),
            Ok(None) => self.next.read().await.try_peek(key).await,
            Err(error) => {
                crate::report_error("tiered.peek", error.as_ref());
                match self.next.read().await.try_peek(key).await? {
                    Some(value) => Ok(Some(value)),
                    None => Err(error),
                }
            }
        }
    }

    async fn put(&mut self, key: Self::Key, value: Self::Value) -> CacheBrownsResult<()> {
        Self::inner_put(
            &mut *self.next.write().await,
            &mut *self.inner.write().await,
            key,
            value,
        )
        .await
    }

    async fn update(&mut self, key: Self::Key, value: Self::Value) -> CacheBrownsResult<()> {
        self.next
            .write()
            .await
            .update(key.clone(), value.clone())
            .await?;
        self.inner.write().await.update(key, value).await
    }

    async fn delete<Q: Borrow<Self::Key> + Sync>(
        &mut self,
        key: &Q,
    ) -> CacheBrownsResult<Option<Self::Key>> {
        let lower_key = self.next.write().await.delete(key).await?;
        Ok(self.inner.write().await.delete(key).await?.or(lower_key))
    }

    async fn take<Q: Borrow<Self::Key> + Sync>(
        &mut self,
        key: &Q,
    ) -> CacheBrownsResult<Option<(Self::Key, Self::Value)>> {
        // Delete needs to succeed or fail at base to avoid rollbacks
        match self.next.write().await.take(key).await? {
            // No failure, but not present. May be present here, so try take.
            None => self.inner.write().await.take(key).await,
            // Attempt to cascade up the stack, we already have value so use cheaper delete
            Some(lower_value) => {
                match self.inner.write().await.delete(key).await {
                    Ok(_) => Ok(Some(lower_value)),
                    // We have a value, but we need to ensure higher tiers don't attempt deletes to
                    // prevent rollbacks
                    // TODO: Consider having the option always returned so it could still propagate the value?
                    Err(e) => Err(e),
                }
            }
        }
    }

    async fn flush(&mut self) -> Self::FlushResultIterator {
        let low_tiers = self.next.write().await.flush().await;
        let flushed_here = self.inner.write().await.flush().await;
        low_tiers.chain(flushed_here).collect_vec().into_iter()
    }

    async fn keys(&self) -> Self::KeyIterator {
        let mut keys: HashSet<Self::Key> = {
            let inner = self.inner.read().await;
            inner.keys().await.collect()
        };
        {
            let next = self.next.read().await;
            keys.extend(next.keys().await);
        }
        keys.into_iter()
    }

    async fn contains<Q: Borrow<Self::Key> + Sync>(&self, key: &Q) -> bool {
        // Tiers form one logical store; a key may exist only in an upper tier.
        self.inner.read().await.contains(key).await || self.next.read().await.contains(key).await
    }
}

impl<Tier> Store for TieredStore<(), Tier>
where
    Tier: Store + Sync,
{
    type Key = Tier::Key;
    type Value = Tier::Value;
    type KeyIterator = Tier::KeyIterator;
    type FlushResultIterator = std::vec::IntoIter<CacheBrownsResult<Self::Key>>;

    async fn get<Q: Borrow<Self::Key> + Sync>(&self, key: &Q) -> Option<Self::Value> {
        crate::legacy_lookup(self.try_get(key).await, "tiered.get")
    }

    async fn try_get<Q: Borrow<Self::Key> + Sync>(
        &self,
        key: &Q,
    ) -> CacheBrownsResult<Option<Self::Value>> {
        self.next.read().await.try_get(key).await
    }

    async fn poke<Q: Borrow<Self::Key> + Sync>(&self, key: &Q) {
        (*self.next.read().await).poke(key).await
    }

    async fn peek<Q: Borrow<Self::Key> + Sync>(&self, key: &Q) -> Option<Self::Value> {
        crate::legacy_lookup(self.try_peek(key).await, "tiered.peek")
    }

    async fn try_peek<Q: Borrow<Self::Key> + Sync>(
        &self,
        key: &Q,
    ) -> CacheBrownsResult<Option<Self::Value>> {
        self.next.read().await.try_peek(key).await
    }

    async fn put(&mut self, key: Self::Key, value: Self::Value) -> CacheBrownsResult<()> {
        self.next.write().await.put(key, value).await
    }

    async fn update(&mut self, key: Self::Key, value: Self::Value) -> CacheBrownsResult<()> {
        self.next.write().await.update(key, value).await
    }

    async fn delete<Q: Borrow<Self::Key> + Sync>(
        &mut self,
        key: &Q,
    ) -> CacheBrownsResult<Option<Self::Key>> {
        self.next.write().await.delete(key).await
    }

    async fn take<Q: Borrow<Self::Key> + Sync>(
        &mut self,
        key: &Q,
    ) -> CacheBrownsResult<Option<(Self::Key, Self::Value)>> {
        self.next.write().await.take(key).await
    }

    async fn flush(&mut self) -> Self::FlushResultIterator {
        self.next
            .write()
            .await
            .flush()
            .await
            .collect_vec()
            .into_iter()
    }

    async fn keys(&self) -> Self::KeyIterator {
        let next = self.next.read().await;
        next.keys().await
    }

    async fn contains<Q: Borrow<Self::Key> + Sync>(&self, key: &Q) -> bool {
        self.next.read().await.contains(key).await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use mockall::{Sequence, predicate::eq};

    use crate::store::{
        Store,
        memory::MemoryStore,
        test_helpers::{MockStore, MockStoreWrapper},
        tiered::{RippleMode, TieredStore},
    };

    #[tokio::test]
    async fn happy_path() {
        let mut store =
            TieredStore::new(RippleMode::ShortCircuit, MemoryStore::new()).tier(MemoryStore::new());

        assert!(store.put(0, 0).await.is_ok());
        assert_eq!(0, store.get(&0).await.unwrap())
    }

    #[tokio::test]
    async fn unified_cache_side_effects_propagate() {
        let mut upper = MockStore::new();
        upper.expect_get().once().with(eq(1)).return_const(Some(10));
        let mut lower = MockStore::new();
        lower.expect_poke().once().with(eq(1)).return_const(());

        assert_eq!(
            mock_tiers(RippleMode::Unified, upper, lower).get(&1).await,
            Some(10)
        );
    }

    #[tokio::test]
    async fn short_circuit_cache_side_effects_do_not_propagate() {
        let mut upper = MockStore::new();
        upper.expect_get().once().with(eq(1)).return_const(Some(10));
        let lower = MockStore::new();

        assert_eq!(
            mock_tiers(RippleMode::ShortCircuit, upper, lower)
                .get(&1)
                .await,
            Some(10)
        );
    }

    #[tokio::test]
    async fn get_from_lower_tier() {
        let upper = MemoryStore::new();
        let lower = MemoryStore::from(HashMap::from([(1, 10)]));
        let store = TieredStore::new(RippleMode::ShortCircuit, upper).tier(lower);

        assert_eq!(store.get(&1).await, Some(10));
        assert_eq!(
            store.next.read().await.inner.read().await.peek(&1).await,
            Some(10)
        );
        assert_eq!(store.get(&2).await, None);
    }

    #[tokio::test]
    async fn get_from_lower_tier_repeats_due_to_upper_tier_insert_failure() {
        let mut upper = MockStore::new();
        upper.expect_get().times(2).with(eq(1)).return_const(None);
        upper
            .expect_put()
            .times(2)
            .with(eq(1), eq(10))
            .returning(|_, _| Err(failure()));
        let mut lower = MockStore::new();
        lower
            .expect_get()
            .times(2)
            .with(eq(1))
            .return_const(Some(10));
        let store = mock_tiers(RippleMode::ShortCircuit, upper, lower);

        assert_eq!(store.get(&1).await, Some(10));
        assert_eq!(store.get(&1).await, Some(10));
    }

    #[tokio::test]
    async fn poke_always_propagates() {
        for mode in [RippleMode::Unified, RippleMode::ShortCircuit] {
            let mut upper = MockStore::new();
            upper.expect_poke().once().with(eq(1)).return_const(());
            let mut middle = MockStore::new();
            middle.expect_poke().once().with(eq(1)).return_const(());
            let mut lower = MockStore::new();
            lower.expect_poke().once().with(eq(1)).return_const(());
            mock_tiers(mode, upper, middle)
                .tier(MockStoreWrapper::new(lower))
                .poke(&1)
                .await;
        }
    }

    #[tokio::test]
    async fn flush_with_mixed_failures() {
        let mut sequence = Sequence::new();
        let mut lower = MockStore::new();
        lower
            .expect_flush()
            .once()
            .in_sequence(&mut sequence)
            .returning(|| vec![Err(failure()), Ok(2)].into_iter());
        let mut upper = MockStore::new();
        upper
            .expect_flush()
            .once()
            .in_sequence(&mut sequence)
            .returning(|| vec![Ok(1), Err(failure())].into_iter());
        let mut store = mock_tiers(RippleMode::ShortCircuit, upper, lower);

        let results: Vec<_> = store.flush().await.collect();
        assert_eq!(results.len(), 4);
        assert_eq!(results.iter().filter(|r| r.is_err()).count(), 2);
        assert_eq!(
            results
                .into_iter()
                .filter_map(Result::ok)
                .collect::<Vec<_>>(),
            vec![2, 1]
        );
    }

    #[tokio::test]
    async fn flush_happy_path() {
        let mut store = TieredStore::new(
            RippleMode::ShortCircuit,
            MemoryStore::from(HashMap::from([(1, 10), (2, 20)])),
        )
        .tier(MemoryStore::from(HashMap::from([(2, 20), (3, 30)])));

        let mut keys: Vec<_> = store.flush().await.map(Result::unwrap).collect();
        keys.sort();
        assert_eq!(keys, vec![1, 2, 2, 3]);
        assert_eq!(store.keys().await.count(), 0);
        for key in 1..=3 {
            assert_eq!(store.peek(&key).await, None);
        }
        assert_eq!(store.flush().await.count(), 0);
    }

    #[tokio::test]
    async fn update_cascades() {
        let mut store = TieredStore::new(
            RippleMode::ShortCircuit,
            MemoryStore::from(HashMap::from([(1, 10)])),
        )
        .tier(MemoryStore::from(HashMap::from([(1, 10), (2, 20)])));

        store.update(1, 11).await.unwrap();
        store.update(2, 22).await.unwrap();
        store.update(3, 33).await.unwrap();

        let tiers = store.next.read().await;
        let upper = tiers.inner.read().await;
        let lower = tiers.next.read().await;
        assert_eq!(upper.peek(&1).await, Some(11));
        assert_eq!(lower.peek(&1).await, Some(11));
        assert_eq!(upper.peek(&2).await, None);
        assert_eq!(lower.peek(&2).await, Some(22));
        assert!(!upper.contains(&3).await);
        assert!(!lower.contains(&3).await);
    }

    #[tokio::test]
    async fn update_lower_tier_fails() {
        let upper = MockStore::new();
        let mut lower = MockStore::new();
        lower
            .expect_update()
            .once()
            .with(eq(1), eq(11))
            .returning(|_, _| Err(failure()));
        let mut store = mock_tiers(RippleMode::ShortCircuit, upper, lower);

        assert_eq!(
            store.update(1, 11).await.unwrap_err().to_string(),
            "store failure"
        );
    }

    #[tokio::test]
    async fn update_upper_tier_fails_then_evicts_no_rollbacks_occur() {
        let mut upper = MockStore::new();
        upper
            .expect_update()
            .once()
            .with(eq(1), eq(11))
            .returning(|_, _| Err(failure()));
        upper.expect_get().once().with(eq(1)).return_const(None);
        upper
            .expect_put()
            .once()
            .with(eq(1), eq(11))
            .returning(|_, _| Ok(()));
        let mut store = TieredStore::new(RippleMode::ShortCircuit, MockStoreWrapper::new(upper))
            .tier(MemoryStore::from(HashMap::from([(1, 10)])));

        assert!(store.update(1, 11).await.is_err());
        assert_eq!(
            store.next.read().await.next.read().await.peek(&1).await,
            Some(11)
        );
        // The upper tier has evicted its old value by the time of this read.
        assert_eq!(store.get(&1).await, Some(11));
    }

    #[tokio::test]
    async fn take_propagates_delete() {
        let mut sequence = Sequence::new();
        let mut lower = MockStore::new();
        lower
            .expect_take()
            .once()
            .with(eq(1))
            .in_sequence(&mut sequence)
            .returning(|_| Ok(Some((1, 10))));
        let mut upper = MockStore::new();
        upper
            .expect_delete()
            .once()
            .with(eq(1))
            .in_sequence(&mut sequence)
            .returning(|_| Ok(Some(1)));
        let mut store = mock_tiers(RippleMode::ShortCircuit, upper, lower);

        assert_eq!(store.take(&1).await.unwrap(), Some((1, 10)));
    }

    #[tokio::test]
    async fn keys_merges_all_layers() {
        let store = TieredStore::new(
            RippleMode::ShortCircuit,
            MemoryStore::from(HashMap::from([(1, 10)])),
        )
        .tier(MemoryStore::from(HashMap::from([(1, 10), (2, 20)])))
        .tier(MemoryStore::from(HashMap::from([(3, 30)])));

        let mut keys: Vec<_> = store.keys().await.collect();
        keys.sort();
        assert_eq!(keys, vec![1, 2, 3]);
    }

    #[tokio::test]
    async fn keys_deduplicates_without_per_key_store_lookups() {
        let mut upper = MockStore::new();
        upper
            .expect_keys()
            .once()
            .returning(|| vec![&1, &2].into_iter());
        let mut lower = MockStore::new();
        lower
            .expect_keys()
            .once()
            .returning(|| vec![&2, &3].into_iter());
        let store = mock_tiers(RippleMode::ShortCircuit, upper, lower);

        let mut keys: Vec<_> = store.keys().await.collect();
        keys.sort();
        assert_eq!(keys, vec![1, 2, 3]);
    }

    #[tokio::test]
    async fn contains_cascades() {
        let mut upper = MockStore::new();
        upper.expect_contains().times(2).return_const(false);
        let mut lower = MockStore::new();
        lower
            .expect_contains()
            .once()
            .with(eq(1))
            .return_const(true);
        lower
            .expect_contains()
            .once()
            .with(eq(2))
            .return_const(false);
        let store = mock_tiers(RippleMode::ShortCircuit, upper, lower);

        assert!(store.contains(&1).await);
        assert!(!store.contains(&2).await);
    }

    #[tokio::test]
    async fn contains_early_exit() {
        let mut upper = MockStore::new();
        upper
            .expect_contains()
            .once()
            .with(eq(1))
            .return_const(true);
        let store = mock_tiers(RippleMode::ShortCircuit, upper, MockStore::new());

        assert!(store.contains(&1).await);
    }

    #[tokio::test]
    async fn peek_short_circuits_without_usage_side_effects() {
        let mut upper = MockStore::new();
        upper
            .expect_peek()
            .once()
            .with(eq(1))
            .return_const(Some(10));
        let store = mock_tiers(RippleMode::Unified, upper, MockStore::new());

        assert_eq!(store.peek(&1).await, Some(10));
    }

    #[tokio::test]
    async fn peek_falls_back_to_lower_tier() {
        let mut upper = MockStore::new();
        upper.expect_peek().times(2).return_const(None);
        let mut lower = MockStore::new();
        lower
            .expect_peek()
            .once()
            .with(eq(1))
            .return_const(Some(10));
        lower.expect_peek().once().with(eq(2)).return_const(None);
        let store = mock_tiers(RippleMode::Unified, upper, lower);

        assert_eq!(store.peek(&1).await, Some(10));
        assert_eq!(store.peek(&2).await, None);
    }

    #[tokio::test]
    async fn put_writes_lowest_tier_first() {
        let mut sequence = Sequence::new();
        let mut lower = MockStore::new();
        lower
            .expect_put()
            .once()
            .with(eq(1), eq(10))
            .in_sequence(&mut sequence)
            .returning(|_, _| Ok(()));
        let mut middle = MockStore::new();
        middle
            .expect_put()
            .once()
            .with(eq(1), eq(10))
            .in_sequence(&mut sequence)
            .returning(|_, _| Ok(()));
        let mut upper = MockStore::new();
        upper
            .expect_put()
            .once()
            .with(eq(1), eq(10))
            .in_sequence(&mut sequence)
            .returning(|_, _| Ok(()));
        let mut store =
            mock_tiers(RippleMode::ShortCircuit, upper, middle).tier(MockStoreWrapper::new(lower));

        store.put(1, 10).await.unwrap();
    }

    #[tokio::test]
    async fn put_stops_at_failing_lower_tier() {
        let mut lower = MockStore::new();
        lower
            .expect_put()
            .once()
            .with(eq(1), eq(10))
            .returning(|_, _| Err(failure()));
        let mut store = mock_tiers(RippleMode::ShortCircuit, MockStore::new(), lower);

        assert_eq!(
            store.put(1, 10).await.unwrap_err().to_string(),
            "store failure"
        );
    }

    #[tokio::test]
    async fn delete_reports_key_present_only_in_lower_tier() {
        let mut store = TieredStore::new(RippleMode::ShortCircuit, MemoryStore::new())
            .tier(MemoryStore::from(HashMap::from([(1, 10)])));

        assert_eq!(store.delete(&1).await.unwrap(), Some(1));
        assert_eq!(store.delete(&1).await.unwrap(), None);
        assert!(!store.contains(&1).await);
    }

    #[tokio::test]
    async fn delete_stops_at_failing_lower_tier() {
        let mut lower = MockStore::new();
        lower
            .expect_delete()
            .once()
            .with(eq(1))
            .returning(|_| Err(failure()));
        let mut store = mock_tiers(RippleMode::ShortCircuit, MockStore::new(), lower);

        assert_eq!(
            store.delete(&1).await.unwrap_err().to_string(),
            "store failure"
        );
    }

    #[tokio::test]
    async fn take_falls_back_when_lower_tier_missing() {
        let mut store = TieredStore::new(
            RippleMode::ShortCircuit,
            MemoryStore::from(HashMap::from([(1, 10)])),
        )
        .tier(MemoryStore::new());

        assert_eq!(store.take(&1).await.unwrap(), Some((1, 10)));
        assert_eq!(store.take(&1).await.unwrap(), None);
        assert!(!store.contains(&1).await);
    }

    #[tokio::test]
    async fn take_stops_at_failing_lower_tier() {
        let mut lower = MockStore::new();
        lower
            .expect_take()
            .once()
            .with(eq(1))
            .returning(|_| Err(failure()));
        let mut store = mock_tiers(RippleMode::ShortCircuit, MockStore::new(), lower);

        assert_eq!(
            store.take(&1).await.unwrap_err().to_string(),
            "store failure"
        );
    }

    #[tokio::test]
    async fn take_stops_at_failing_middle_tier() {
        let mut sequence = Sequence::new();
        let mut lower = MockStore::new();
        lower
            .expect_take()
            .once()
            .with(eq(1))
            .in_sequence(&mut sequence)
            .returning(|_| Ok(Some((1, 10))));
        let mut middle = MockStore::new();
        middle
            .expect_delete()
            .once()
            .with(eq(1))
            .in_sequence(&mut sequence)
            .returning(|_| Err(failure()));
        let mut store = mock_tiers(RippleMode::ShortCircuit, MockStore::new(), middle)
            .tier(MockStoreWrapper::new(lower));

        assert_eq!(
            store.take(&1).await.unwrap_err().to_string(),
            "store failure"
        );
    }

    fn failure() -> Box<dyn std::error::Error + Send + Sync> {
        Box::new(std::io::Error::other("store failure"))
    }

    fn mock_tiers(
        mode: RippleMode,
        upper: MockStore,
        lower: MockStore,
    ) -> TieredStore<(), TieredStore<MockStoreWrapper, MockStoreWrapper>> {
        TieredStore::new(mode, MockStoreWrapper::new(upper)).tier(MockStoreWrapper::new(lower))
    }
}
