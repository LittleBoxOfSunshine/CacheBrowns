use std::{
    borrow::Borrow,
    time::{Duration, Instant},
};

use crate::{CacheBrownsResult, hydration::CacheLookupSuccess, source_of_record::SourceOfRecord};

/// Adds a freshness limit to a source in addition to its existing `is_valid` logic.
///
/// Validity requires both an age strictly below `ttl` and approval from the wrapped source.
/// Successful retrievals, including hinted revalidation, refresh the lifetime; reads and failed
/// retrievals do not. A TTL is never reset on a record.
///
/// This means the entry is still potentially available as a stale fallback in the store. If you are
/// looking for a generic implementation of TTL with regard to replacement (i.e. eviction from a cache)
/// rather than with regard to *staleness*, use
/// [`TtlReplacement`][crate::store::replacement::ttl::TtlReplacement].
///
/// Timestamps use monotonic [`Instant`] values, so records are process-local, not serializable.
pub struct TtlSourceOfRecord<Sor, C = fn() -> Instant> {
    inner: Sor,
    ttl: Duration,
    clock: C,
}

impl<Sor> TtlSourceOfRecord<Sor> {
    pub fn new(ttl: Duration, inner: Sor) -> Self {
        Self {
            inner,
            ttl,
            clock: Instant::now,
        }
    }
}

impl<Sor, C: Fn() -> Instant> TtlSourceOfRecord<Sor, C> {
    fn wrap_in_ttl_record<V>(&self, inner: V) -> TtlRecord<V> {
        TtlRecord {
            inner,
            retrieved_at: (self.clock)(),
        }
    }
}

impl<Sor, C> SourceOfRecord for TtlSourceOfRecord<Sor, C>
where
    Sor: SourceOfRecord,
    C: Fn() -> Instant + Send + Sync,
{
    type Key = Sor::Key;
    type Value = TtlRecord<Sor::Value>;

    async fn retrieve<Q: Borrow<Self::Key> + Sync>(&self, key: &Q) -> Option<Self::Value> {
        crate::legacy_lookup(self.try_retrieve(key).await, "ttl_source.retrieve")
    }

    async fn try_retrieve<Q: Borrow<Self::Key> + Sync>(
        &self,
        key: &Q,
    ) -> CacheBrownsResult<Option<Self::Value>> {
        self.inner
            .try_retrieve(key)
            .await
            .map(|value| value.map(|value| self.wrap_in_ttl_record(value)))
    }

    async fn retrieve_with_hint<Q: Borrow<Self::Key> + Sync, V: Borrow<Self::Value> + Sync>(
        &self,
        key: &Q,
        current_value: &V,
    ) -> Option<Self::Value> {
        crate::legacy_lookup(
            self.try_retrieve_with_hint(key, current_value).await,
            "ttl_source.revalidate",
        )
    }

    async fn try_retrieve_with_hint<Q: Borrow<Self::Key> + Sync, V: Borrow<Self::Value> + Sync>(
        &self,
        key: &Q,
        current_value: &V,
    ) -> CacheBrownsResult<Option<Self::Value>> {
        self.inner
            .try_retrieve_with_hint(key, &current_value.borrow().inner)
            .await
            .map(|value| value.map(|value| self.wrap_in_ttl_record(value)))
    }

    async fn is_valid(&self, key: &Self::Key, value: &Self::Value) -> bool {
        (self.clock)().saturating_duration_since(value.retrieved_at) < self.ttl
            && self.inner.is_valid(key, &value.inner).await
    }
}

/// A value with its last successful retrieval time. Cloning preserves its original age.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TtlRecord<V> {
    inner: V,
    retrieved_at: Instant,
}

impl<V> TtlRecord<V> {
    pub fn inner(&self) -> &V {
        &self.inner
    }

    pub fn into_inner(self) -> V {
        self.inner
    }
}

impl<V: Clone> From<CacheLookupSuccess<Self>> for TtlRecord<V> {
    fn from(result: CacheLookupSuccess<Self>) -> Self {
        result.into_inner()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicU64, Ordering::SeqCst},
    };

    use mockall::predicate::eq;
    use test_case::test_case;

    use super::*;
    use crate::{
        hydration::pull::PullHydrator,
        managed_cache::{CacheLookupFailure, InvalidCacheEntryBehavior, ManagedCache},
        source_of_record::test_helpers::{MockSor, MockSorWrapper},
        store::memory::MemoryStore,
    };

    const TTL: Duration = Duration::from_millis(100);

    fn source(
        ttl: Duration,
        mock: MockSor,
    ) -> (
        TtlSourceOfRecord<MockSorWrapper, impl Fn() -> Instant + Send + Sync>,
        Arc<AtomicU64>,
    ) {
        let elapsed_ms = Arc::new(AtomicU64::new(0));
        let elapsed = elapsed_ms.clone();
        let start = Instant::now();
        (
            TtlSourceOfRecord {
                inner: MockSorWrapper::new(mock),
                ttl,
                clock: move || start + Duration::from_millis(elapsed.load(SeqCst)),
            },
            elapsed_ms,
        )
    }

    #[tokio::test]
    async fn expiry_short_circuits_inner_validation_and_reads_do_not_renew_age() {
        let mut mock = MockSor::new();
        mock.expect_retrieve()
            .with(eq(1))
            .once()
            .return_const(Some(10));
        mock.expect_is_valid()
            .with(eq(1), eq(10))
            .times(2)
            .return_const(true);
        let (source, elapsed) = source(TTL, mock);
        let record = source.retrieve(&1).await.unwrap();

        assert!(source.is_valid(&1, &record).await);
        elapsed.store(99, SeqCst);
        let cloned = record.clone();
        assert!(source.is_valid(&1, &cloned).await);
        elapsed.store(100, SeqCst);
        assert!(!source.is_valid(&1, &cloned).await);
        assert_eq!(&10, record.inner());
    }

    #[tokio::test]
    async fn inner_source_can_reject_a_value_before_ttl_expires() {
        let mut mock = MockSor::new();
        mock.expect_retrieve().once().return_const(Some(10));
        mock.expect_is_valid()
            .with(eq(1), eq(10))
            .once()
            .return_const(false);
        let (source, _) = source(TTL, mock);
        let record = source.retrieve(&1).await.unwrap();

        assert!(!source.is_valid(&1, &record).await);
    }

    #[tokio::test]
    async fn zero_ttl_is_always_stale_without_delegating_validation() {
        let mut mock = MockSor::new();
        mock.expect_retrieve().once().return_const(Some(10));
        let (source, _) = source(Duration::ZERO, mock);
        let record = source.retrieve(&1).await.unwrap();

        assert!(!source.is_valid(&1, &record).await);
    }

    #[tokio::test]
    async fn hinted_success_renews_age_but_failure_does_not() {
        let mut mock = MockSor::new();
        mock.expect_retrieve().once().return_const(Some(10));
        mock.expect_retrieve_with_hint()
            .with(eq(1), eq(10))
            .once()
            .return_const(Some(10));
        mock.expect_retrieve_with_hint()
            .with(eq(1), eq(10))
            .once()
            .return_const(None);
        mock.expect_is_valid().once().return_const(true);
        let (source, elapsed) = source(TTL, mock);
        let original = source.retrieve(&1).await.unwrap();

        elapsed.store(100, SeqCst);
        let refreshed = source.retrieve_with_hint(&1, &original).await.unwrap();
        elapsed.store(199, SeqCst);
        assert!(source.is_valid(&1, &refreshed).await);
        assert!(source.retrieve_with_hint(&1, &refreshed).await.is_none());
        elapsed.store(200, SeqCst);
        assert!(!source.is_valid(&1, &refreshed).await);
        assert!(!source.is_valid(&1, &original).await);
    }

    #[tokio::test]
    async fn failed_retrieval_returns_no_record() {
        let mut mock = MockSor::new();
        mock.expect_retrieve().with(eq(1)).once().return_const(None);
        let source = TtlSourceOfRecord::new(TTL, MockSorWrapper::new(mock));

        assert!(source.retrieve(&1).await.is_none());
    }

    #[test_case(InvalidCacheEntryBehavior::ReturnStale, true; "serve_stale")]
    #[test_case(InvalidCacheEntryBehavior::ReturnNotValid, false; "reject_stale")]
    #[tokio::test]
    async fn expired_values_remain_available_for_stale_policy_and_recovery(
        behavior: InvalidCacheEntryBehavior,
        serve_stale: bool,
    ) {
        let mut mock = MockSor::new();
        mock.expect_retrieve().once().return_const(Some(10));
        mock.expect_retrieve_with_hint()
            .with(eq(1), eq(10))
            .once()
            .return_const(None);
        mock.expect_retrieve_with_hint()
            .with(eq(1), eq(10))
            .once()
            .return_const(Some(20));
        mock.expect_is_valid()
            .with(eq(1), eq(20))
            .once()
            .return_const(true);
        let (source, elapsed) = source(TTL, mock);
        let mut cache = ManagedCache::new(PullHydrator::new(MemoryStore::new(), source), behavior);

        assert!(matches!(
            cache.get(&1).await,
            Ok(CacheLookupSuccess::Miss(record)) if record.inner() == &10
        ));
        elapsed.store(100, SeqCst);
        let result = cache.get(&1).await;
        if serve_stale {
            assert!(matches!(
                result,
                Ok(CacheLookupSuccess::Stale(record)) if record.inner() == &10
            ));
        } else {
            assert!(matches!(result, Err(CacheLookupFailure::NotValid)));
        }
        assert!(matches!(
            cache.get(&1).await,
            Ok(CacheLookupSuccess::Refresh(record)) if record.inner() == &20
        ));
        assert!(matches!(
            cache.get(&1).await,
            Ok(CacheLookupSuccess::Hit(record)) if record.inner() == &20
        ));
    }
}
