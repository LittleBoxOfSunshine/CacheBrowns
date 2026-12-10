use std::{borrow::Borrow, collections::VecDeque, num::NonZeroUsize, vec};

use crate::{CacheBrownsResult, store::Store};

/// Shared implementation of insertion-ordered replacement policies.
pub struct InsertionOrder<Key, Value, S, const NEWEST: bool>
where
    S: Store<Key = Key, Value = Value>,
{
    store: S,
    order: VecDeque<Key>,
    max_capacity: NonZeroUsize,
}

impl<Key, Value, S, const NEWEST: bool> InsertionOrder<Key, Value, S, NEWEST>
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

    /// Builds replacement metadata and deletes excess entries in eviction order:
    /// from the start of the store's key iteration order for FIFO, or the end for LIFO.
    /// This is not necessarily historical insertion order.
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
        let order: VecDeque<Key> = store.keys().await.collect();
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
        let victim = if NEWEST {
            self.order.back()
        } else {
            self.order.front()
        }
        .expect("eviction requires a resident key");
        self.store.delete(victim).await?;
        if NEWEST {
            self.order.pop_back();
        } else {
            self.order.pop_front();
        }
        Ok(())
    }
}

impl<Key, Value, S, const NEWEST: bool> Store for InsertionOrder<Key, Value, S, NEWEST>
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

    async fn try_get<Q: Borrow<Key> + Sync>(&self, key: &Q) -> CacheBrownsResult<Option<Value>> {
        self.store.try_get(key).await
    }

    async fn peek<Q: Borrow<Key> + Sync>(&self, key: &Q) -> Option<Value> {
        self.store.peek(key).await
    }

    async fn try_peek<Q: Borrow<Key> + Sync>(&self, key: &Q) -> CacheBrownsResult<Option<Value>> {
        self.store.try_peek(key).await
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
            self.order.push_back(key);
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
        self.order.iter().cloned().collect::<Vec<_>>().into_iter()
    }

    async fn contains<Q: Borrow<Key> + Sync>(&self, key: &Q) -> bool {
        self.order.contains(key.borrow())
    }
}
