use std::{borrow::Borrow, collections::HashMap, hash::Hash, time::Instant, vec};

use crate::{CacheBrownsResult, store::Store};

// Unlike fixed-duration TTL, TLRU needs individually calculated absolute deadlines, including
// their relative ordering for victim selection and reconstruction from persistent values.
pub(super) struct DeadlineStore<Key, Value, S, F>
where
    S: Store<Key = Key, Value = Value>,
{
    pub(super) store: S,
    pub(super) deadlines: HashMap<Key, Instant>,
    pub(super) time_to_use: F,
}

impl<Key, Value, S, F> DeadlineStore<Key, Value, S, F>
where
    Key: Eq + Hash + Clone + Send + Sync,
    Value: Clone + Send + Sync,
    S: Store<Key = Key, Value = Value> + Sync,
    F: Fn(&Key, &Value) -> Instant + Send + Sync,
{
    pub(super) async fn new(store: S, time_to_use: F) -> CacheBrownsResult<Self> {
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

impl<Key, Value, S, F> Store for DeadlineStore<Key, Value, S, F>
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
