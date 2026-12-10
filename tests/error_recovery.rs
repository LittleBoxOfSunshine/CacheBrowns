use std::{
    borrow::Borrow,
    fs,
    fs::File,
    io::{BufReader, BufWriter, Write},
    num::NonZeroUsize,
    sync::{
        Arc, Mutex, Once,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use cache_browns::{
    CacheBrownsResult,
    hydration::{CacheLookupSuccess, Hydrator, polling::PollingHydrator, pull::PullHydrator},
    managed_cache::{CacheLookupFailure, InvalidCacheEntryBehavior, ManagedCache},
    source_of_record::{
        SourceOfRecord,
        concurrent::{ConcurrencyLimitedSourceOfRecord, JoinedSource},
        ttl::TtlSourceOfRecord,
    },
    store::{
        Store,
        discrete_files::{
            BincodeDiscreteFileSerializerDeserializer, DiscreteFileSerializerDeserializer,
            DiscreteFileStoreVolatile, JsonDiscreteFileSerializerDeserializer,
        },
        memory::MemoryStore,
        replacement::{
            fifo::FifoReplacement, lifo::LifoReplacement, lru::LruReplacement, mru::MruReplacement,
            ttl::TtlReplacement,
        },
        tiered::{RippleMode, TieredStore},
    },
};
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, mpsc, oneshot};

#[derive(Clone)]
struct EventWriter(Arc<Mutex<Vec<u8>>>);

impl Write for EventWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

thread_local! {
    static CAPTURED_EVENTS: Arc<Mutex<Vec<u8>>> = Arc::default();
}

fn capture_errors() -> Arc<Mutex<Vec<u8>>> {
    static INIT: Once = Once::new();
    // Keep callsite interest stable across parallel tests, with output isolated per test thread.
    INIT.call_once(|| {
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_max_level(tracing::Level::WARN)
            .with_writer(|| CAPTURED_EVENTS.with(|events| EventWriter(events.clone())))
            .finish();
        tracing::subscriber::set_global_default(subscriber).unwrap();
    });
    CAPTURED_EVENTS.with(|events| {
        events.lock().unwrap().clear();
        events.clone()
    })
}

#[tokio::test]
async fn managed_lookups_distinguish_source_errors_from_missing_values() {
    async fn check<H: Hydrator<Key = i32, Value = Value>>(
        mut cache: ManagedCache<H>,
        source: CanonicalSource,
    ) {
        source.fails.store(true, Ordering::SeqCst);
        let Err(CacheLookupFailure::Retrieval(error)) = cache.get(&1).await else {
            panic!("source failure must not become NotFound");
        };
        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::PermissionDenied,
        );
        source.fails.store(false, Ordering::SeqCst);
        source.set(None);
        assert!(matches!(
            cache.get(&1).await,
            Err(CacheLookupFailure::NotFound)
        ));
        source.set(Some(12));
        assert_eq!(
            cache.get(&1).await.unwrap(),
            CacheLookupSuccess::Miss(Value(12))
        );
        assert_eq!(
            cache.get(&1).await.unwrap(),
            CacheLookupSuccess::Hit(Value(12))
        );
    }

    let source = CanonicalSource::new(10);
    check(
        ManagedCache::new(
            PullHydrator::new(MemoryStore::new(), source.clone()),
            InvalidCacheEntryBehavior::ReturnNotValid,
        ),
        source,
    )
    .await;
    let source = CanonicalSource::new(10);
    check(
        ManagedCache::new(
            PollingHydrator::new(source.clone(), MemoryStore::new(), Duration::MAX),
            InvalidCacheEntryBehavior::ReturnNotValid,
        ),
        source,
    )
    .await;
}

#[tokio::test]
async fn source_errors_do_not_bypass_the_stale_value_policy() {
    let events = capture_errors();
    let mut store = FaultStore::default();
    store.put(1, Value(10)).await.unwrap();
    let source = CanonicalSource::new(11);
    source.fails.store(true, Ordering::SeqCst);
    let mut strict = ManagedCache::new(
        PullHydrator::new(store.clone(), source.clone()),
        InvalidCacheEntryBehavior::ReturnNotValid,
    );
    let mut best_effort = ManagedCache::new(
        PullHydrator::new(store, source),
        InvalidCacheEntryBehavior::ReturnStale,
    );
    assert!(matches!(
        strict.get(&1).await,
        Err(CacheLookupFailure::NotValid)
    ));
    assert_eq!(
        best_effort.get(&1).await.unwrap(),
        CacheLookupSuccess::Stale(Value(10)),
    );
    let events = String::from_utf8(events.lock().unwrap().clone()).unwrap();
    assert!(events.contains("pull.refresh_source"), "{events}");
    assert!(events.contains("source authorization failed"), "{events}");
}

#[tokio::test]
async fn joined_and_limited_sources_share_failures_without_erasing_the_cause() {
    struct FailingSource(Arc<AtomicUsize>);

    impl SourceOfRecord for FailingSource {
        type Key = i32;
        type Value = Value;

        async fn retrieve<Q: Borrow<i32> + Sync>(&self, _key: &Q) -> Option<Value> {
            None
        }

        async fn try_retrieve<Q: Borrow<i32> + Sync>(
            &self,
            _key: &Q,
        ) -> CacheBrownsResult<Option<Value>> {
            self.0.fetch_add(1, Ordering::SeqCst);
            tokio::task::yield_now().await;
            Err(Box::new(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "shared source failure",
            )))
        }

        async fn is_valid(&self, _key: &i32, _value: &Value) -> bool {
            false
        }
    }

    let calls = Arc::new(AtomicUsize::new(0));
    let source = JoinedSource::new(ConcurrencyLimitedSourceOfRecord::new(
        FailingSource(calls.clone()),
        NonZeroUsize::new(1).unwrap(),
    ));
    let (first, second) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(source.try_retrieve(&1), source.try_retrieve(&1))
    })
    .await
    .unwrap();
    for result in [first, second] {
        let error = result.unwrap_err();
        let cause = error
            .source()
            .unwrap()
            .downcast_ref::<std::io::Error>()
            .unwrap();
        assert_eq!(cause.kind(), std::io::ErrorKind::PermissionDenied);
        assert_eq!(cause.to_string(), "shared source failure");
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(source.try_retrieve(&1).await.is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn nonfatal_persistence_promotion_and_cleanup_failures_emit_diagnostics() {
    let events = capture_errors();
    let upper = FaultStore::default();
    upper.fail_put.store(true, Ordering::SeqCst);
    let mut pull = ManagedCache::new(
        PullHydrator::new(upper.clone(), CanonicalSource::new(10)),
        InvalidCacheEntryBehavior::ReturnNotValid,
    );
    assert_eq!(
        pull.get(&1).await.unwrap(),
        CacheLookupSuccess::Miss(Value(10))
    );

    let mut lower = MemoryStore::new();
    lower.put(1, Value(10)).await.unwrap();
    let tiers = TieredStore::new(RippleMode::ShortCircuit, upper.clone()).tier(lower);
    assert_eq!(tiers.try_get(&1).await.unwrap(), Some(Value(10)));

    let polling = PollingHydrator::new(CanonicalSource::new(10), upper, Duration::MAX);
    assert_eq!(
        polling.try_get(&1).await.unwrap(),
        Some(CacheLookupSuccess::Miss(Value(10))),
    );

    let inner = FaultStore::default();
    *inner.fail_delete.lock().unwrap() = Some(1);
    let mut ttl = TtlReplacement::new(Duration::ZERO, inner.clone())
        .await
        .unwrap();
    ttl.put(1, Value(10)).await.unwrap();
    ttl.put(2, Value(20)).await.unwrap();
    assert!(ttl.try_get(&1).await.unwrap().is_none());
    *inner.fail_delete.lock().unwrap() = None;
    assert!(
        ttl.purge_expired()
            .await
            .into_iter()
            .all(|result| result.is_ok())
    );

    let events = String::from_utf8(events.lock().unwrap().clone()).unwrap();
    for operation in [
        "pull.persist_miss",
        "tiered.promote",
        "polling.persist_miss",
        "ttl.purge_expired",
    ] {
        assert!(events.contains(operation), "missing {operation}: {events}");
    }
    assert!(events.contains("injected storage failure"), "{events}");
}

#[cfg(windows)]
#[tokio::test]
async fn destructor_cleanup_failures_are_reported_without_panicking() {
    use std::{fs::OpenOptions, os::windows::fs::OpenOptionsExt};

    let events = capture_errors();
    let directory = tempdir::TempDir::new("reported-drop-failure").unwrap();
    let mut store = DiscreteFileStoreVolatile::<
        i32,
        Value,
        JsonDiscreteFileSerializerDeserializer<Value>,
    >::new(directory.path())
    .unwrap();
    store.put(1, Value(10)).await.unwrap();
    let path = fs::read_dir(directory.path())
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let held = OpenOptions::new()
        .read(true)
        .share_mode(0)
        .open(path)
        .unwrap();
    drop(store);
    assert!(directory.path().exists());
    let events = String::from_utf8(events.lock().unwrap().clone()).unwrap();
    assert!(events.contains("discrete_files.drop"), "{events}");
    drop(held);
}

#[tokio::test]
async fn ttl_source_preserves_retrieval_and_revalidation_failures() {
    let inner = CanonicalSource::new(10);
    let source = TtlSourceOfRecord::new(Duration::from_secs(60), inner.clone());
    let hint = source.try_retrieve(&1).await.unwrap().unwrap();
    inner.fails.store(true, Ordering::SeqCst);
    for result in [
        source.try_retrieve(&1).await,
        source.try_retrieve_with_hint(&1, &hint).await,
    ] {
        let error = result.unwrap_err();
        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::PermissionDenied
        );
    }
    inner.fails.store(false, Ordering::SeqCst);
    assert_eq!(
        source.try_retrieve(&1).await.unwrap().unwrap().into_inner(),
        Value(10)
    );
}

#[tokio::test]
async fn fallible_reads_keep_their_cause_through_replacement_and_tier_layers() {
    let inner = FaultStore::default();
    let mut ttl = TtlReplacement::new(Duration::from_secs(60), inner.clone())
        .await
        .unwrap();
    ttl.put(1, Value(10)).await.unwrap();
    let lru = LruReplacement::new(NonZeroUsize::new(2).unwrap(), ttl)
        .await
        .unwrap();
    let fifo = FifoReplacement::new(NonZeroUsize::new(2).unwrap(), lru)
        .await
        .unwrap();
    let lifo = LifoReplacement::new(NonZeroUsize::new(2).unwrap(), fifo)
        .await
        .unwrap();
    let mru = MruReplacement::new(NonZeroUsize::new(2).unwrap(), lifo)
        .await
        .unwrap();
    let tiers = TieredStore::new(RippleMode::ShortCircuit, mru).tier(MemoryStore::new());
    inner.fail_read.store(true, Ordering::SeqCst);
    for result in [tiers.try_get(&1).await, tiers.try_peek(&1).await] {
        let error = result.unwrap_err();
        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().to_string(),
            "injected storage failure",
        );
    }
    inner.fail_read.store(false, Ordering::SeqCst);
    assert_eq!(tiers.try_get(&1).await.unwrap(), Some(Value(10)));
}

#[tokio::test]
async fn upper_read_failure_can_still_use_a_healthy_lower_tier() {
    let events = capture_errors();
    let upper = FaultStore::default();
    upper.fail_read.store(true, Ordering::SeqCst);
    let mut lower = MemoryStore::new();
    lower.put(1, Value(10)).await.unwrap();
    let tiers = TieredStore::new(RippleMode::ShortCircuit, upper).tier(lower);

    assert_eq!(tiers.try_peek(&1).await.unwrap(), Some(Value(10)));
    assert_eq!(tiers.try_get(&1).await.unwrap(), Some(Value(10)));
    let events = String::from_utf8(events.lock().unwrap().clone()).unwrap();
    assert!(events.contains("tiered.read"), "{events}");
    assert!(events.contains("tiered.peek"), "{events}");
}

#[derive(Clone, Default, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Value(i32);

impl From<CacheLookupSuccess<Value>> for Value {
    fn from(value: CacheLookupSuccess<Value>) -> Self {
        value.into_inner()
    }
}

#[derive(Clone, Default)]
struct FaultStore {
    inner: Arc<tokio::sync::Mutex<MemoryStore<i32, Value>>>,
    fail_put: Arc<AtomicBool>,
    fail_read: Arc<AtomicBool>,
    fail_update: Arc<AtomicBool>,
    fail_delete: Arc<Mutex<Option<i32>>>,
    updates: Arc<AtomicUsize>,
    updated: Arc<Notify>,
}

fn failure<T>() -> CacheBrownsResult<T> {
    Err(Box::new(std::io::Error::other("injected storage failure")))
}

impl Store for FaultStore {
    type Key = i32;
    type Value = Value;
    type KeyIterator = std::vec::IntoIter<i32>;
    type FlushResultIterator = std::vec::IntoIter<CacheBrownsResult<i32>>;

    async fn get<Q: Borrow<i32> + Sync>(&self, key: &Q) -> Option<Value> {
        self.inner.lock().await.get(key).await
    }

    async fn try_get<Q: Borrow<i32> + Sync>(&self, key: &Q) -> CacheBrownsResult<Option<Value>> {
        if self.fail_read.load(Ordering::SeqCst) {
            return failure();
        }
        Ok(self.get(key).await)
    }

    async fn poke<Q: Borrow<i32> + Sync>(&self, key: &Q) {
        self.inner.lock().await.poke(key).await;
    }

    async fn peek<Q: Borrow<i32> + Sync>(&self, key: &Q) -> Option<Value> {
        self.inner.lock().await.peek(key).await
    }

    async fn try_peek<Q: Borrow<i32> + Sync>(&self, key: &Q) -> CacheBrownsResult<Option<Value>> {
        if self.fail_read.load(Ordering::SeqCst) {
            return failure();
        }
        Ok(self.peek(key).await)
    }

    async fn put(&mut self, key: i32, value: Value) -> CacheBrownsResult<()> {
        if self.fail_put.load(Ordering::SeqCst) {
            return failure();
        }
        self.inner.lock().await.put(key, value).await
    }

    async fn update(&mut self, key: i32, value: Value) -> CacheBrownsResult<()> {
        self.updates.fetch_add(1, Ordering::SeqCst);
        let result = if self.fail_update.load(Ordering::SeqCst) {
            failure()
        } else {
            self.inner.lock().await.update(key, value).await
        };
        self.updated.notify_one();
        result
    }

    async fn delete<Q: Borrow<i32> + Sync>(&mut self, key: &Q) -> CacheBrownsResult<Option<i32>> {
        if *self.fail_delete.lock().unwrap() == Some(*key.borrow()) {
            return failure();
        }
        self.inner.lock().await.delete(key).await
    }

    async fn take<Q: Borrow<i32> + Sync>(
        &mut self,
        key: &Q,
    ) -> CacheBrownsResult<Option<(i32, Value)>> {
        if *self.fail_delete.lock().unwrap() == Some(*key.borrow()) {
            return failure();
        }
        self.inner.lock().await.take(key).await
    }

    async fn flush(&mut self) -> Self::FlushResultIterator {
        let keys = self.keys().await;
        let mut results = Vec::new();
        for key in keys {
            results.push(self.delete(&key).await.map(|removed| removed.unwrap()));
        }
        results.into_iter()
    }

    async fn keys(&self) -> Self::KeyIterator {
        self.inner.lock().await.keys().await
    }

    async fn contains<Q: Borrow<i32> + Sync>(&self, key: &Q) -> bool {
        self.inner.lock().await.contains(key).await
    }
}

#[derive(Clone)]
struct CanonicalSource {
    current: Arc<Mutex<Option<Value>>>,
    fetches: Arc<AtomicUsize>,
    fails: Arc<AtomicBool>,
}

impl CanonicalSource {
    fn new(value: i32) -> Self {
        Self {
            current: Arc::new(Mutex::new(Some(Value(value)))),
            fetches: Arc::new(AtomicUsize::new(0)),
            fails: Arc::new(AtomicBool::new(false)),
        }
    }

    fn set(&self, value: Option<i32>) {
        *self.current.lock().unwrap() = value.map(Value);
    }
}

impl SourceOfRecord for CanonicalSource {
    type Key = i32;
    type Value = Value;

    async fn retrieve<Q: Borrow<i32> + Sync>(&self, _key: &Q) -> Option<Value> {
        self.fetches.fetch_add(1, Ordering::SeqCst);
        self.current.lock().unwrap().clone()
    }

    async fn try_retrieve<Q: Borrow<i32> + Sync>(
        &self,
        key: &Q,
    ) -> CacheBrownsResult<Option<Value>> {
        if self.fails.load(Ordering::SeqCst) {
            return Err(Box::new(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "source authorization failed",
            )));
        }
        Ok(self.retrieve(key).await)
    }

    async fn try_retrieve_with_hint<Q: Borrow<i32> + Sync, V: Borrow<Value> + Sync>(
        &self,
        key: &Q,
        _hint: &V,
    ) -> CacheBrownsResult<Option<Value>> {
        self.try_retrieve(key).await
    }

    async fn is_valid(&self, _key: &i32, value: &Value) -> bool {
        self.current.lock().unwrap().as_ref() == Some(value)
    }
}

#[tokio::test]
async fn pull_miss_returns_canonical_data_despite_repeated_failed_admission() {
    let store = FaultStore::default();
    store.fail_put.store(true, Ordering::SeqCst);
    let source = CanonicalSource::new(10);
    let mut cache = ManagedCache::new(
        PullHydrator::new(store.clone(), source.clone()),
        InvalidCacheEntryBehavior::ReturnNotValid,
    );

    for _ in 0..2 {
        assert_eq!(
            cache.get(&1).await.unwrap(),
            CacheLookupSuccess::Miss(Value(10))
        );
    }
    assert_eq!(store.peek(&1).await, None);
    source.set(Some(11));
    assert_eq!(
        cache.get(&1).await.unwrap(),
        CacheLookupSuccess::Miss(Value(11))
    );

    store.fail_put.store(false, Ordering::SeqCst);
    assert_eq!(
        cache.get(&1).await.unwrap(),
        CacheLookupSuccess::Miss(Value(11))
    );
    let fetches = source.fetches.load(Ordering::SeqCst);
    assert_eq!(
        cache.get(&1).await.unwrap(),
        CacheLookupSuccess::Hit(Value(11))
    );
    assert_eq!(source.fetches.load(Ordering::SeqCst), fetches);
}

#[tokio::test]
async fn failed_pull_refresh_cannot_leak_stale_data_through_strict_policy() {
    let mut store = FaultStore::default();
    store.put(1, Value(10)).await.unwrap();
    store.fail_put.store(true, Ordering::SeqCst);
    let source = CanonicalSource::new(11);
    let mut strict = ManagedCache::new(
        PullHydrator::new(store.clone(), source.clone()),
        InvalidCacheEntryBehavior::ReturnNotValid,
    );
    let mut best_effort = ManagedCache::new(
        PullHydrator::new(store.clone(), source.clone()),
        InvalidCacheEntryBehavior::ReturnStale,
    );

    assert_eq!(
        strict.get(&1).await.unwrap(),
        CacheLookupSuccess::Refresh(Value(11))
    );
    assert_eq!(store.peek(&1).await, Some(Value(10)));
    source.set(None);
    assert!(matches!(
        strict.get(&1).await,
        Err(CacheLookupFailure::NotValid)
    ));
    assert_eq!(
        best_effort.get(&1).await.unwrap(),
        CacheLookupSuccess::Stale(Value(10))
    );

    source.set(Some(12));
    store.fail_put.store(false, Ordering::SeqCst);
    assert_eq!(
        strict.get(&1).await.unwrap(),
        CacheLookupSuccess::Refresh(Value(12))
    );
    assert_eq!(
        strict.get(&1).await.unwrap(),
        CacheLookupSuccess::Hit(Value(12))
    );
}

#[tokio::test]
async fn failed_delete_and_partial_flush_report_failure_without_bypassing_validation() {
    let mut store = FaultStore::default();
    store.put(1, Value(10)).await.unwrap();
    store.put(2, Value(10)).await.unwrap();
    *store.fail_delete.lock().unwrap() = Some(1);
    let source = CanonicalSource::new(10);
    let mut cache = ManagedCache::new(
        PullHydrator::new(store.clone(), source.clone()),
        InvalidCacheEntryBehavior::ReturnNotValid,
    );

    assert!(cache.stop_tracking(&1).await.is_err());
    assert_eq!(
        cache.get(&1).await.unwrap(),
        CacheLookupSuccess::Hit(Value(10))
    );
    let results: Vec<_> = cache.flush().await.collect();
    assert_eq!(results.iter().filter(|result| result.is_err()).count(), 1);
    assert!(
        results
            .iter()
            .any(|result| result.as_ref().is_ok_and(|key| *key == 2))
    );
    assert!(!store.contains(&2).await);

    source.set(None);
    assert!(matches!(
        cache.get(&1).await,
        Err(CacheLookupFailure::NotValid)
    ));
    assert!(matches!(
        cache.get(&2).await,
        Err(CacheLookupFailure::NotFound)
    ));
    source.set(Some(11));
    assert_eq!(
        cache.get(&1).await.unwrap(),
        CacheLookupSuccess::Refresh(Value(11))
    );

    *store.fail_delete.lock().unwrap() = None;
    cache.stop_tracking(&1).await.unwrap();
    assert_eq!(
        cache.get(&1).await.unwrap(),
        CacheLookupSuccess::Miss(Value(11))
    );
}

#[tokio::test]
async fn failed_tier_promotion_still_serves_lower_tier_and_recovers() {
    let upper = FaultStore::default();
    upper.fail_put.store(true, Ordering::SeqCst);
    let mut lower = FaultStore::default();
    lower.put(1, Value(10)).await.unwrap();
    let tiers = TieredStore::new(RippleMode::ShortCircuit, upper.clone()).tier(lower.clone());
    let mut cache = ManagedCache::new(
        PullHydrator::new(tiers, CanonicalSource::new(10)),
        InvalidCacheEntryBehavior::ReturnNotValid,
    );

    for _ in 0..2 {
        assert_eq!(
            cache.get(&1).await.unwrap(),
            CacheLookupSuccess::Hit(Value(10))
        );
        assert_eq!(upper.peek(&1).await, None);
    }
    upper.fail_put.store(false, Ordering::SeqCst);
    assert_eq!(
        cache.get(&1).await.unwrap(),
        CacheLookupSuccess::Hit(Value(10))
    );
    lower.delete(&1).await.unwrap();
    assert_eq!(
        cache.get(&1).await.unwrap(),
        CacheLookupSuccess::Hit(Value(10))
    );
}

#[tokio::test]
async fn failed_lower_tier_admission_does_not_create_an_upper_tier_copy() {
    let upper = FaultStore::default();
    let lower = FaultStore::default();
    lower.fail_put.store(true, Ordering::SeqCst);
    let tiers = TieredStore::new(RippleMode::Unified, upper.clone()).tier(lower.clone());
    let mut cache = ManagedCache::new(
        PullHydrator::new(tiers, CanonicalSource::new(10)),
        InvalidCacheEntryBehavior::ReturnNotValid,
    );

    assert_eq!(
        cache.get(&1).await.unwrap(),
        CacheLookupSuccess::Miss(Value(10))
    );
    assert_eq!(upper.peek(&1).await, None);
    assert_eq!(lower.peek(&1).await, None);
    lower.fail_put.store(false, Ordering::SeqCst);
    assert_eq!(
        cache.get(&1).await.unwrap(),
        CacheLookupSuccess::Miss(Value(10))
    );
    assert_eq!(upper.peek(&1).await, Some(Value(10)));
    assert_eq!(lower.peek(&1).await, Some(Value(10)));
}

#[tokio::test]
async fn partially_applied_tier_refresh_does_not_expose_a_rollback_after_eviction() {
    let mut upper = FaultStore::default();
    let mut lower = FaultStore::default();
    upper.put(1, Value(10)).await.unwrap();
    lower.put(1, Value(10)).await.unwrap();
    upper.fail_put.store(true, Ordering::SeqCst);
    let source = CanonicalSource::new(11);
    let tiers = TieredStore::new(RippleMode::Unified, upper.clone()).tier(lower.clone());
    let mut cache = ManagedCache::new(
        PullHydrator::new(tiers, source.clone()),
        InvalidCacheEntryBehavior::ReturnNotValid,
    );

    assert_eq!(
        cache.get(&1).await.unwrap(),
        CacheLookupSuccess::Refresh(Value(11))
    );
    assert_eq!(upper.peek(&1).await, Some(Value(10)));
    assert_eq!(lower.peek(&1).await, Some(Value(11)));
    source.set(None);
    assert!(matches!(
        cache.get(&1).await,
        Err(CacheLookupFailure::NotValid)
    ));
    source.set(Some(11));
    upper.delete(&1).await.unwrap();
    assert_eq!(
        cache.get(&1).await.unwrap(),
        CacheLookupSuccess::Hit(Value(11))
    );
}

#[tokio::test]
async fn failed_lru_eviction_does_not_prevent_serving_uncached_canonical_data() {
    let mut store = FaultStore::default();
    store.put(1, Value(10)).await.unwrap();
    *store.fail_delete.lock().unwrap() = Some(1);
    let lru = LruReplacement::new(NonZeroUsize::new(1).unwrap(), store.clone())
        .await
        .unwrap();
    let mut cache = ManagedCache::new(
        PullHydrator::new(lru, CanonicalSource::new(20)),
        InvalidCacheEntryBehavior::ReturnNotValid,
    );

    for _ in 0..2 {
        assert_eq!(
            cache.get(&2).await.unwrap(),
            CacheLookupSuccess::Miss(Value(20))
        );
        assert_eq!(store.peek(&1).await, Some(Value(10)));
        assert_eq!(store.peek(&2).await, None);
    }
    *store.fail_delete.lock().unwrap() = None;
    assert_eq!(
        cache.get(&2).await.unwrap(),
        CacheLookupSuccess::Miss(Value(20))
    );
    assert_eq!(
        cache.get(&2).await.unwrap(),
        CacheLookupSuccess::Hit(Value(20))
    );
    assert_eq!(store.peek(&1).await, None);
}

struct Refresh {
    hint: Value,
    reply: oneshot::Sender<Option<Value>>,
}

struct ControlledSource {
    canonical: CanonicalSource,
    refreshes: mpsc::UnboundedSender<Refresh>,
}

impl SourceOfRecord for ControlledSource {
    type Key = i32;
    type Value = Value;

    async fn retrieve<Q: Borrow<i32> + Sync>(&self, key: &Q) -> Option<Value> {
        self.canonical.retrieve(key).await
    }

    async fn retrieve_with_hint<Q: Borrow<i32> + Sync, V: Borrow<Value> + Sync>(
        &self,
        _key: &Q,
        value: &V,
    ) -> Option<Value> {
        let (reply, result) = oneshot::channel();
        self.refreshes
            .send(Refresh {
                hint: value.borrow().clone(),
                reply,
            })
            .unwrap();
        result.await.unwrap()
    }

    async fn is_valid(&self, key: &i32, value: &Value) -> bool {
        self.canonical.is_valid(key, value).await
    }
}

#[tokio::test]
async fn failed_poll_update_is_retried_without_exposing_stale_data_as_valid() {
    let events = capture_errors();
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut store = FaultStore::default();
        store.put(1, Value(10)).await.unwrap();
        store.fail_update.store(true, Ordering::SeqCst);
        let (refreshes, mut requests) = mpsc::unbounded_channel();
        let mut cache = ManagedCache::new(
            PollingHydrator::new(
                ControlledSource {
                    canonical: CanonicalSource::new(11),
                    refreshes,
                },
                store.clone(),
                Duration::ZERO,
            ),
            InvalidCacheEntryBehavior::ReturnNotValid,
        );

        let first = requests.recv().await.unwrap();
        assert_eq!(first.hint, Value(10));
        first.reply.send(Some(Value(11))).unwrap();
        let retry = requests.recv().await.unwrap();
        assert_eq!(retry.hint, Value(10));
        assert_eq!(store.updates.load(Ordering::SeqCst), 1);
        assert!(matches!(
            cache.get(&1).await,
            Err(CacheLookupFailure::NotValid)
        ));

        store.fail_update.store(false, Ordering::SeqCst);
        retry.reply.send(Some(Value(11))).unwrap();
        let next = requests.recv().await.unwrap();
        assert_eq!(next.hint, Value(11));
        assert_eq!(
            cache.get(&1).await.unwrap(),
            CacheLookupSuccess::Hit(Value(11))
        );
        drop(cache);
        next.reply.send(None).unwrap();
        assert!(requests.recv().await.is_none());
    })
    .await
    .expect("polling recovery did not complete");
    let events = String::from_utf8(events.lock().unwrap().clone()).unwrap();
    assert!(events.contains("polling.update"), "{events}");
    assert!(events.contains("injected storage failure"), "{events}");
}

#[tokio::test]
async fn failed_polling_miss_admission_returns_fresh_data_then_recovers() {
    let store = FaultStore::default();
    store.fail_put.store(true, Ordering::SeqCst);
    let mut cache = ManagedCache::new(
        PollingHydrator::new(CanonicalSource::new(10), store.clone(), Duration::MAX),
        InvalidCacheEntryBehavior::ReturnNotValid,
    );

    for _ in 0..2 {
        assert_eq!(
            cache.get(&1).await.unwrap(),
            CacheLookupSuccess::Miss(Value(10))
        );
    }
    assert_eq!(store.peek(&1).await, None);
    store.fail_put.store(false, Ordering::SeqCst);
    assert_eq!(
        cache.get(&1).await.unwrap(),
        CacheLookupSuccess::Miss(Value(10))
    );
    assert_eq!(
        cache.get(&1).await.unwrap(),
        CacheLookupSuccess::Hit(Value(10))
    );
}

#[tokio::test]
async fn deleted_key_is_not_readmitted_by_an_in_flight_poll_update() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut store = FaultStore::default();
        store.put(1, Value(10)).await.unwrap();
        let (refreshes, mut requests) = mpsc::unbounded_channel();
        let mut cache = ManagedCache::new(
            PollingHydrator::new(
                ControlledSource {
                    canonical: CanonicalSource::new(11),
                    refreshes,
                },
                store.clone(),
                Duration::ZERO,
            ),
            InvalidCacheEntryBehavior::ReturnNotValid,
        );

        let refresh = requests.recv().await.unwrap();
        cache.stop_tracking(&1).await.unwrap();
        refresh.reply.send(Some(Value(11))).unwrap();
        store.updated.notified().await;
        assert_eq!(store.peek(&1).await, None);
        assert_eq!(
            cache.get(&1).await.unwrap(),
            CacheLookupSuccess::Miss(Value(11))
        );

        drop(cache);
        while let Some(refresh) = requests.recv().await {
            refresh.reply.send(None).unwrap();
        }
    })
    .await
    .expect("delete during polling did not complete");
}

#[tokio::test]
async fn missing_and_corrupt_json_records_are_rehydrated() {
    file_read_failures::<JsonDiscreteFileSerializerDeserializer<Value>>().await;
}

#[tokio::test]
async fn missing_and_corrupt_bincode_records_are_rehydrated() {
    file_read_failures::<BincodeDiscreteFileSerializerDeserializer<Value>>().await;
}

async fn file_read_failures<Serde>()
where
    Serde: DiscreteFileSerializerDeserializer<Value> + Send + Sync,
{
    let directory = tempdir::TempDir::new_in(".", "cache-recovery").unwrap();
    let mut store = DiscreteFileStoreVolatile::<i32, Value, Serde>::new(directory.path()).unwrap();
    store.put(1, Value(10)).await.unwrap();
    let path = fs::read_dir(directory.path())
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    fs::write(&path, []).unwrap();
    let source = CanonicalSource::new(11);
    let mut cache = ManagedCache::new(
        PullHydrator::new(store, source.clone()),
        InvalidCacheEntryBehavior::ReturnNotValid,
    );

    assert_eq!(
        cache.get(&1).await.unwrap(),
        CacheLookupSuccess::Miss(Value(11))
    );
    assert_eq!(
        cache.get(&1).await.unwrap(),
        CacheLookupSuccess::Hit(Value(11))
    );
    fs::remove_file(&path).unwrap();
    source.set(None);
    assert!(matches!(
        cache.get(&1).await,
        Err(CacheLookupFailure::NotFound)
    ));
    source.set(Some(12));
    assert_eq!(
        cache.get(&1).await.unwrap(),
        CacheLookupSuccess::Miss(Value(12))
    );
    assert_eq!(
        cache.get(&1).await.unwrap(),
        CacheLookupSuccess::Hit(Value(12))
    );
    drop(cache);
}

struct PartialWriteSerializer;

impl DiscreteFileSerializerDeserializer<Value> for PartialWriteSerializer {
    fn serialize(mut writer: BufWriter<File>, value: &Value) -> CacheBrownsResult<()> {
        if *value == Value(10) {
            writer.write_all(b"{").unwrap();
            writer.flush().unwrap();
            return failure();
        }
        JsonDiscreteFileSerializerDeserializer::serialize(writer, value)
    }

    fn deserialize(reader: BufReader<File>) -> Option<Value> {
        JsonDiscreteFileSerializerDeserializer::deserialize(reader)
    }
}

#[tokio::test]
async fn partial_file_write_failure_is_a_miss_not_corrupt_application_data() {
    let directory = tempdir::TempDir::new_in(".", "cache-partial-write").unwrap();
    let store =
        DiscreteFileStoreVolatile::<i32, Value, PartialWriteSerializer>::new(directory.path())
            .unwrap();
    let source = CanonicalSource::new(10);
    let mut cache = ManagedCache::new(
        PullHydrator::new(store, source.clone()),
        InvalidCacheEntryBehavior::ReturnNotValid,
    );

    for _ in 0..2 {
        assert_eq!(
            cache.get(&1).await.unwrap(),
            CacheLookupSuccess::Miss(Value(10))
        );
    }
    source.set(Some(11));
    assert_eq!(
        cache.get(&1).await.unwrap(),
        CacheLookupSuccess::Miss(Value(11))
    );
    assert_eq!(
        cache.get(&1).await.unwrap(),
        CacheLookupSuccess::Hit(Value(11))
    );
    drop(cache);
}

#[cfg(windows)]
#[tokio::test]
async fn failed_volatile_drop_cleanup_is_retried_on_next_construction() {
    use std::{fs::OpenOptions, os::windows::fs::OpenOptionsExt};

    let directory = tempdir::TempDir::new_in(".", "cache-cleanup-retry").unwrap();
    let mut store = DiscreteFileStoreVolatile::<
        i32,
        Value,
        JsonDiscreteFileSerializerDeserializer<Value>,
    >::new(directory.path())
    .unwrap();
    store.put(1, Value(10)).await.unwrap();
    let path = fs::read_dir(directory.path())
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    // Deny deletion with an owned file handle, without changing filesystem permissions.
    let held = OpenOptions::new()
        .read(true)
        .share_mode(0)
        .open(&path)
        .unwrap();
    drop(store);
    assert!(path.exists());
    assert!(
        DiscreteFileStoreVolatile::<i32, Value, JsonDiscreteFileSerializerDeserializer<Value>>::new(
            directory.path(),
        )
        .is_err()
    );
    drop(held);

    let store = DiscreteFileStoreVolatile::<
        i32,
        Value,
        JsonDiscreteFileSerializerDeserializer<Value>,
    >::new(directory.path())
    .unwrap();
    assert_eq!(store.keys().await.count(), 0);
    assert!(!path.exists());
    let mut cache = ManagedCache::new(
        PullHydrator::new(store, CanonicalSource::new(11)),
        InvalidCacheEntryBehavior::ReturnNotValid,
    );
    assert_eq!(
        cache.get(&1).await.unwrap(),
        CacheLookupSuccess::Miss(Value(11))
    );
    assert_eq!(
        cache.get(&1).await.unwrap(),
        CacheLookupSuccess::Hit(Value(11))
    );
    drop(cache);
}
