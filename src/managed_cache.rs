use std::{
    borrow::Borrow,
    future::Future,
    hash::Hash,
    num::NonZeroUsize,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use thiserror::Error;

use crate::{
    CacheBrownsResult,
    hydration::{CacheLookupSuccess, Hydrator, pull::PullHydrator},
    managed_cache::CacheLookupFailure::NotFound,
    source_of_record::SourceOfRecord,
    store::{memory::MemoryStore, replacement::lru::LruReplacement},
};

#[derive(Error, Debug)]
pub enum CacheLookupFailure {
    /// No valid value could be fetched.
    #[error("No valid value could be fetched")]
    NotFound,
    /// Data was fetched, but the result is invalid.
    #[error("Data was fetched, but the result is invalid")]
    NotValid,
    /// A source lookup failed rather than authoritatively returning no value.
    #[error("Retrieval failed: {0}")]
    Retrieval(#[source] Box<dyn std::error::Error + Send + Sync>),
}

#[derive(Clone)]
pub enum InvalidCacheEntryBehavior {
    /// Invalid data is never returned, instead a failure is issued. Use when data can't be out of sync.
    ReturnNotValid,
    /// Returned invalid values anyway as a best-effort. Use when data can be delayed.
    ReturnStale,
}

pub struct ManagedCache<H> {
    hydrator: Arc<H>,
    when_invalid: InvalidCacheEntryBehavior,
}

impl<H> Clone for ManagedCache<H> {
    fn clone(&self) -> Self {
        Self {
            hydrator: self.hydrator.clone(),
            when_invalid: self.when_invalid.clone(),
        }
    }
}

impl<Key, Value, H> ManagedCache<H>
where
    Value: Clone,
    H: Hydrator<Key = Key, Value = Value>,
{
    pub fn new(hydrator: H, when_invalid: InvalidCacheEntryBehavior) -> Self {
        let hydrator = Arc::new(hydrator);
        Self {
            hydrator,
            when_invalid,
        }
    }

    pub async fn get<Q: Borrow<Key> + Sync>(
        &mut self,
        key: &Q,
    ) -> Result<CacheLookupSuccess<Value>, CacheLookupFailure> {
        match self
            .hydrator
            .try_get(key)
            .await
            .map_err(CacheLookupFailure::Retrieval)?
        {
            None => Err(NotFound),
            Some(lookup_result) => {
                if let CacheLookupSuccess::Stale(_) = &lookup_result {
                    if let InvalidCacheEntryBehavior::ReturnStale = &self.when_invalid {
                        return Ok(lookup_result);
                    }

                    Err(CacheLookupFailure::NotValid)
                } else {
                    Ok(lookup_result)
                }
            }
        }
    }

    /// Delete all records from the underlying store. Valid reasons to do this include:
    ///
    /// 1. Application logic includes events that mean all records are nonsensical. Example, a hypervisor with per VM data that has been reset and no longer has VMs.
    /// 2. Reduce utilization (though this calls your choice of replacement strategy into question)
    /// 3. Clear out non-recoverable corrupted data. This should only happen in advanced scenarios such as live patching while the underlying [`super::store::Store`] is non-volatile with schema breaking changes.
    ///
    /// In general, reasons 2 & 3 are regarded as code smells. They are supported as workarounds for
    /// issues in code that you do not control, or can not easily update in a service workload. An
    /// example would be your custom [`super::store::Store`] has a defect that needs to be patched, and in the
    /// meantime you deploy recovery actions that hook into this method.
    ///
    /// IF YOU ARE USING THIS TO TRY TO LOOPHOLE A CACHE INVALIDATION, YOU ARE GOING TO BREAK THINGS
    pub async fn flush(&self) -> H::FlushResultIterator {
        self.hydrator.flush().await
    }

    /// Indicates that a given key is no longer relevant and can be purged. For example, a client
    /// session ends or a VM is deallocated. Intended to prevent leaks when no replacement algorithm
    /// is used, or as an optimization to free the resource earlier than it otherwise would be.
    ///
    /// IF YOU ARE USING THIS TO TRY TO LOOPHOLE A CACHE INVALIDATION, YOU ARE GOING TO BREAK THINGS
    ///
    /// If you are using an unbounded cache (no Replacement strategy) you must consider how to handle
    /// errors, retries, and repeated errors. A failure to do so can result in a memory leak.
    pub async fn stop_tracking<Q: Borrow<Key> + Sync>(&self, key: &Q) -> CacheBrownsResult<()> {
        self.hydrator.stop_tracking(key).await
    }
}

impl<Key, Value, Sor> ManagedCache<PullHydrator<MemoryStore<Key, Value>, Sor>>
where
    Key: Clone + Eq + Hash + Send + Sync,
    Value: Clone + Send + Sync,
    Sor: SourceOfRecord<Key = Key, Value = Value>,
{
    /// Creates an unbounded, in-memory read-through cache.
    ///
    /// Missing and invalid entries are fetched on demand from `data_source`. Choose
    /// `when_invalid` explicitly to control whether stale values may be returned when
    /// refreshing fails. Use [`Self::stop_tracking`] to release keys that are no longer
    /// relevant, or [`ManagedCache::lru_memory`] to bound the number of cached entries.
    pub fn memory(data_source: Sor, when_invalid: InvalidCacheEntryBehavior) -> Self {
        Self::new(
            PullHydrator::new(MemoryStore::new(), data_source),
            when_invalid,
        )
    }
}

impl<Key, Value, Sor>
    ManagedCache<PullHydrator<LruReplacement<Key, Value, MemoryStore<Key, Value>>, Sor>>
where
    Key: Clone + Eq + Hash + Send + Sync,
    Value: Clone + Send + Sync,
    Sor: SourceOfRecord<Key = Key, Value = Value>,
{
    /// Creates an in-memory read-through cache bounded by least-recently-used eviction.
    ///
    /// `max_capacity` limits the number of entries, not their size in bytes. Validity
    /// remains the responsibility of `data_source`; eviction does not determine freshness.
    pub async fn lru_memory(
        max_capacity: NonZeroUsize,
        data_source: Sor,
        when_invalid: InvalidCacheEntryBehavior,
    ) -> CacheBrownsResult<Self> {
        let store = LruReplacement::new(max_capacity, MemoryStore::new()).await?;
        Ok(Self::new(
            PullHydrator::new(store, data_source),
            when_invalid,
        ))
    }
}

impl<Key, Value, H> tower_service::Service<Key> for ManagedCache<H>
where
    Key: Clone + Send + Sync + 'static,
    Value: Clone,
    H: Hydrator<Key = Key, Value = Value> + Sync + 'static,
{
    type Response = CacheLookupSuccess<Value>;
    type Error = CacheLookupFailure;

    type Future =
        Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send + 'static>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        // TODO: There's likely a good opportunity to integrate this to pass through to the source of record, where this concept will typically exist.
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: Key) -> Self::Future {
        let mut cache = (*self).clone();

        Box::pin(async move { cache.get(&req).await })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    use super::*;

    struct Source {
        online: Arc<AtomicBool>,
        valid: Arc<AtomicBool>,
    }

    impl SourceOfRecord for Source {
        type Key = i32;
        type Value = i32;

        async fn retrieve<Q: Borrow<i32> + Sync>(&self, key: &Q) -> Option<i32> {
            self.online
                .load(Ordering::SeqCst)
                .then(|| *key.borrow() * 10)
        }

        async fn is_valid(&self, _key: &i32, _value: &i32) -> bool {
            self.valid.load(Ordering::SeqCst)
        }
    }

    fn source() -> Source {
        Source {
            online: Arc::new(AtomicBool::new(true)),
            valid: Arc::new(AtomicBool::new(true)),
        }
    }

    #[tokio::test]
    async fn memory_fetches_hits_and_honors_stale_policy() {
        for policy in [
            InvalidCacheEntryBehavior::ReturnNotValid,
            InvalidCacheEntryBehavior::ReturnStale,
        ] {
            let source = source();
            let online = source.online.clone();
            let valid = source.valid.clone();
            let mut cache = ManagedCache::memory(source, policy.clone());

            assert_eq!(cache.get(&1).await.unwrap(), CacheLookupSuccess::Miss(10));
            online.store(false, Ordering::SeqCst);
            assert_eq!(cache.get(&1).await.unwrap(), CacheLookupSuccess::Hit(10));
            assert!(matches!(
                cache.get(&2).await,
                Err(CacheLookupFailure::NotFound)
            ));

            valid.store(false, Ordering::SeqCst);
            match policy {
                InvalidCacheEntryBehavior::ReturnNotValid => {
                    assert!(matches!(
                        cache.get(&1).await,
                        Err(CacheLookupFailure::NotValid)
                    ));
                }
                InvalidCacheEntryBehavior::ReturnStale => {
                    assert_eq!(cache.get(&1).await.unwrap(), CacheLookupSuccess::Stale(10));
                }
            }
        }
    }

    #[tokio::test]
    async fn lru_memory_evicts_least_recently_read_entry() {
        let mut cache = ManagedCache::lru_memory(
            NonZeroUsize::new(2).unwrap(),
            source(),
            InvalidCacheEntryBehavior::ReturnNotValid,
        )
        .await
        .unwrap();

        assert_eq!(cache.get(&1).await.unwrap(), CacheLookupSuccess::Miss(10));
        assert_eq!(cache.get(&2).await.unwrap(), CacheLookupSuccess::Miss(20));
        assert_eq!(cache.get(&1).await.unwrap(), CacheLookupSuccess::Hit(10));
        assert_eq!(cache.get(&3).await.unwrap(), CacheLookupSuccess::Miss(30));
        assert_eq!(cache.get(&1).await.unwrap(), CacheLookupSuccess::Hit(10));
        assert_eq!(cache.get(&2).await.unwrap(), CacheLookupSuccess::Miss(20));
    }

    #[tokio::test]
    async fn memory_supports_service_and_explicit_cleanup() {
        let mut cache = ManagedCache::memory(source(), InvalidCacheEntryBehavior::ReturnNotValid);

        assert_eq!(
            tower_service::Service::call(&mut cache, 1).await.unwrap(),
            CacheLookupSuccess::Miss(10),
        );
        cache.stop_tracking(&1).await.unwrap();
        assert_eq!(cache.get(&1).await.unwrap(), CacheLookupSuccess::Miss(10));
        let removed = cache
            .flush()
            .await
            .collect::<CacheBrownsResult<Vec<_>>>()
            .unwrap();
        assert_eq!(removed, vec![1]);
        assert_eq!(cache.get(&1).await.unwrap(), CacheLookupSuccess::Miss(10));
    }
}
