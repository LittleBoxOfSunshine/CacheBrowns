//! Composition tests use real cache components, substituting only the upstream service.
//! Multithreaded cases gate upstream completion until every spawned request has been polled.

use std::{
    borrow::Borrow,
    collections::VecDeque,
    future::{Future, poll_fn},
    num::NonZeroUsize,
    pin::pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};

use cache_browns::{
    hydration::{CacheLookupSuccess, Hydrator, pull::PullHydrator},
    managed_cache::{CacheLookupFailure, InvalidCacheEntryBehavior, ManagedCache},
    source_of_record::{
        SourceOfRecord,
        concurrent::{CoalescingSourceOfRecord, ConcurrencyLimitedSourceOfRecord},
        http::{FetchResponse, HttpDataSourceOfRecord, HttpFetcher},
    },
    store::{
        Store,
        memory::MemoryStore,
        replacement::{lru::LruReplacement, ttl::TtlReplacement},
        tiered::{RippleMode, TieredStore},
    },
};
use http::{Request, Response};
use test_case::test_case;
use tokio::{
    sync::Semaphore,
    task::{JoinSet, yield_now},
    time::timeout,
};
use tower_service::Service;

#[derive(Clone, Debug, PartialEq, Eq)]
struct Value(u32);

impl From<CacheLookupSuccess<Value>> for Value {
    fn from(result: CacheLookupSuccess<Value>) -> Self {
        result.into_inner()
    }
}

#[derive(Clone, Default)]
struct Upstream {
    calls: Arc<AtomicUsize>,
    running: Arc<AtomicUsize>,
    max_running: Arc<AtomicUsize>,
    version: Arc<AtomicUsize>,
    offline: Arc<AtomicBool>,
}

impl SourceOfRecord for Upstream {
    type Key = u32;
    type Value = Value;

    async fn retrieve<Q: Borrow<u32> + Sync>(&self, key: &Q) -> Option<Value> {
        self.calls.fetch_add(1, SeqCst);
        let running = self.running.fetch_add(1, SeqCst) + 1;
        self.max_running.fetch_max(running, SeqCst);
        for _ in 0..3 {
            yield_now().await;
        }
        self.running.fetch_sub(1, SeqCst);
        (!self.offline.load(SeqCst))
            .then(|| Value(*key.borrow() + self.version.load(SeqCst) as u32))
    }

    async fn is_valid(&self, key: &u32, value: &Value) -> bool {
        value.0 == *key + self.version.load(SeqCst) as u32
    }
}

fn capacity(size: usize) -> NonZeroUsize {
    NonZeroUsize::new(size).unwrap()
}

#[derive(Clone)]
struct GatedUpstream {
    state: Upstream,
    release: Arc<Semaphore>,
}

impl GatedUpstream {
    fn new() -> Self {
        Self {
            state: Upstream::default(),
            release: Arc::new(Semaphore::new(0)),
        }
    }
}

impl SourceOfRecord for GatedUpstream {
    type Key = u32;
    type Value = Value;

    async fn retrieve<Q: Borrow<u32> + Sync>(&self, key: &Q) -> Option<Value> {
        self.state.calls.fetch_add(1, SeqCst);
        let running = self.state.running.fetch_add(1, SeqCst) + 1;
        self.state.max_running.fetch_max(running, SeqCst);
        self.release.acquire().await.unwrap().forget();
        self.state.running.fetch_sub(1, SeqCst);
        Some(Value(*key.borrow()))
    }

    async fn is_valid(&self, key: &u32, value: &Value) -> bool {
        self.state.is_valid(key, value).await
    }
}

async fn signal_after_first_poll<F: Future>(request: F, started: Arc<Semaphore>) -> F::Output {
    let mut request = pin!(request);
    let mut signalled = false;
    poll_fn(|cx| {
        let result = request.as_mut().poll(cx);
        if !signalled {
            assert!(result.is_pending(), "upstream must still be gated");
            started.add_permits(1);
            signalled = true;
        }
        result
    })
    .await
}

#[test_case(false; "joined_misses")]
#[test_case(true; "joined_stale_refreshes")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multithreaded_clones_share_overlapping_retrievals(refresh: bool) {
    timeout(Duration::from_secs(10), async {
        let upstream = GatedUpstream::new();
        let mut store = MemoryStore::new();
        if refresh {
            store.put(1, Value(0)).await.unwrap();
        }
        let mut cache = ManagedCache::new(
            PullHydrator::new(store, CoalescingSourceOfRecord::new(upstream.clone())),
            InvalidCacheEntryBehavior::ReturnNotValid,
        );
        let started = Arc::new(Semaphore::new(0));
        let mut requests = JoinSet::new();
        for _ in 0..16 {
            let mut clone = cache.clone();
            let started = started.clone();
            requests.spawn(async move { signal_after_first_poll(clone.call(1), started).await });
        }

        started.acquire_many(16).await.unwrap().forget();
        assert_eq!(1, upstream.state.calls.load(SeqCst));
        // Let duplicate source calls finish too, so a regression fails rather than deadlocks.
        upstream.release.add_permits(16);
        while let Some(result) = requests.join_next().await {
            assert_eq!(
                if refresh {
                    CacheLookupSuccess::Refresh(Value(1))
                } else {
                    CacheLookupSuccess::Miss(Value(1))
                },
                result.unwrap().unwrap()
            );
        }
        assert_eq!(1, upstream.state.calls.load(SeqCst));
        assert_eq!(1, upstream.state.max_running.load(SeqCst));
        assert_eq!(
            CacheLookupSuccess::Hit(Value(1)),
            cache.get(&1).await.unwrap()
        );
        assert_eq!(1, upstream.state.calls.load(SeqCst));
    })
    .await
    .expect("overlapping cache requests must complete");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multithreaded_tiered_cache_limits_sources_and_shares_mutations() {
    timeout(Duration::from_secs(10), async {
        let upstream = GatedUpstream::new();
        let source = CoalescingSourceOfRecord::new(ConcurrencyLimitedSourceOfRecord::new(
            upstream.clone(),
            capacity(3),
        ));
        let store = TieredStore::new(
            RippleMode::Unified,
            LruReplacement::new(capacity(2), MemoryStore::new())
                .await
                .unwrap(),
        )
        .tier(MemoryStore::new());
        let mut cache = ManagedCache::new(
            PullHydrator::new(store, source),
            InvalidCacheEntryBehavior::ReturnNotValid,
        );
        let started = Arc::new(Semaphore::new(0));
        let mut requests = JoinSet::new();
        for key in 1..=16 {
            let mut clone = cache.clone();
            let started = started.clone();
            requests.spawn(async move {
                let result = signal_after_first_poll(clone.call(key), started).await;
                assert_eq!(CacheLookupSuccess::Miss(Value(key)), result.unwrap());
            });
        }

        started.acquire_many(16).await.unwrap().forget();
        assert_eq!(3, upstream.state.calls.load(SeqCst));
        assert_eq!(3, upstream.state.running.load(SeqCst));
        upstream.release.add_permits(16);
        while let Some(result) = requests.join_next().await {
            result.unwrap();
        }
        assert_eq!(16, upstream.state.calls.load(SeqCst));
        assert_eq!(3, upstream.state.max_running.load(SeqCst));
        assert_eq!(0, upstream.state.running.load(SeqCst));

        for key in 1..=16 {
            let mut clone = cache.clone();
            requests.spawn(async move {
                assert_eq!(
                    CacheLookupSuccess::Hit(Value(key)),
                    clone.call(key).await.unwrap()
                );
                if key % 2 == 0 {
                    clone.stop_tracking(&key).await.unwrap();
                }
            });
        }
        while let Some(result) = requests.join_next().await {
            result.unwrap();
        }
        assert_eq!(16, upstream.state.calls.load(SeqCst));
        let mut flushed: Vec<_> = cache.clone().flush().await.map(Result::unwrap).collect();
        flushed.sort_unstable();
        flushed.dedup();
        assert_eq!((1..=16).step_by(2).collect::<Vec<_>>(), flushed);
        assert_eq!(0, cache.flush().await.count());

        upstream.release.add_permits(2);
        for key in [1, 2] {
            assert_eq!(
                CacheLookupSuccess::Miss(Value(key)),
                cache.get(&key).await.unwrap()
            );
        }
        assert_eq!(18, upstream.state.calls.load(SeqCst));
    })
    .await
    .expect("concurrent tiered cache operations must complete");
}

#[tokio::test]
async fn cloned_cache_services_join_misses_and_limit_distinct_keys() {
    let upstream = Upstream::default();
    let source = CoalescingSourceOfRecord::new(ConcurrencyLimitedSourceOfRecord::new(
        upstream.clone(),
        capacity(1),
    ));
    let store = TieredStore::new(
        RippleMode::Unified,
        LruReplacement::new(capacity(1), MemoryStore::new())
            .await
            .unwrap(),
    )
    .tier(
        TtlReplacement::new(Duration::from_secs(3600), MemoryStore::new())
            .await
            .unwrap(),
    );
    let mut cache = ManagedCache::new(
        PullHydrator::new(store, source),
        InvalidCacheEntryBehavior::ReturnNotValid,
    );
    let mut clone = cache.clone();

    let (a, b, c) = tokio::join!(cache.call(1), clone.call(1), clone.call(2));

    assert_eq!(CacheLookupSuccess::Miss(Value(1)), a.unwrap());
    assert_eq!(CacheLookupSuccess::Miss(Value(1)), b.unwrap());
    assert_eq!(CacheLookupSuccess::Miss(Value(2)), c.unwrap());
    assert_eq!(2, upstream.calls.load(SeqCst));
    assert_eq!(1, upstream.max_running.load(SeqCst));

    // Both keys remain reachable even though the fast tier only holds one.
    for key in [1, 2, 1] {
        assert_eq!(
            CacheLookupSuccess::Hit(Value(key)),
            cache.get(&key).await.unwrap()
        );
    }
    assert_eq!(2, upstream.calls.load(SeqCst));

    clone.stop_tracking(&1).await.unwrap();
    assert_eq!(
        CacheLookupSuccess::Miss(Value(1)),
        cache.get(&1).await.unwrap()
    );
    let mut flushed: Vec<_> = cache.flush().await.map(Result::unwrap).collect();
    flushed.sort_unstable();
    flushed.dedup();
    assert_eq!(vec![1, 2], flushed);
    assert_eq!(
        CacheLookupSuccess::Miss(Value(2)),
        clone.get(&2).await.unwrap()
    );
    assert_eq!(4, upstream.calls.load(SeqCst));
}

#[test_case(RippleMode::Unified, true; "unified_touches_lower_lru")]
#[test_case(RippleMode::ShortCircuit, false; "short_circuit_preserves_lower_order")]
#[tokio::test]
async fn ripple_policy_controls_which_lower_tier_entry_survives(
    mode: RippleMode,
    first_survives: bool,
) {
    let mut upper = LruReplacement::new(capacity(1), MemoryStore::new())
        .await
        .unwrap();
    let mut lower = LruReplacement::new(capacity(2), MemoryStore::new())
        .await
        .unwrap();
    lower.put(1, Value(1)).await.unwrap();
    lower.put(2, Value(2)).await.unwrap();
    upper.put(1, Value(1)).await.unwrap();
    let store = TieredStore::new(mode, upper).tier(lower);
    let upstream = Upstream::default();
    let hydrator = PullHydrator::new(store, upstream.clone());

    assert_eq!(
        Some(CacheLookupSuccess::Hit(Value(1))),
        hydrator.get(&1).await
    );
    assert_eq!(
        Some(CacheLookupSuccess::Miss(Value(3))),
        hydrator.get(&3).await
    );
    assert_eq!(
        Some(if first_survives {
            CacheLookupSuccess::Hit(Value(1))
        } else {
            CacheLookupSuccess::Miss(Value(1))
        }),
        hydrator.get(&1).await
    );
    assert_eq!(
        if first_survives { 1 } else { 2 },
        upstream.calls.load(SeqCst)
    );
}

#[test_case(InvalidCacheEntryBehavior::ReturnStale, true; "serve_stale")]
#[test_case(InvalidCacheEntryBehavior::ReturnNotValid, false; "reject_stale")]
#[tokio::test]
async fn stale_policy_survives_tier_promotion_and_recovers_after_outage(
    behavior: InvalidCacheEntryBehavior,
    serve_stale: bool,
) {
    let upstream = Upstream::default();
    let store = TieredStore::new(
        RippleMode::ShortCircuit,
        LruReplacement::new(capacity(1), MemoryStore::new())
            .await
            .unwrap(),
    )
    .tier(MemoryStore::new());
    let mut cache = ManagedCache::new(
        PullHydrator::new(store, CoalescingSourceOfRecord::new(upstream.clone())),
        behavior,
    );
    assert_eq!(
        CacheLookupSuccess::Miss(Value(1)),
        cache.get(&1).await.unwrap()
    );
    cache.get(&2).await.unwrap(); // Evict key 1 from the fast tier.
    upstream.version.store(100, SeqCst);
    upstream.offline.store(true, SeqCst);

    let result = cache.get(&1).await;
    if serve_stale {
        assert_eq!(CacheLookupSuccess::Stale(Value(1)), result.unwrap());
    } else {
        assert!(matches!(result, Err(CacheLookupFailure::NotValid)));
    }
    assert!(matches!(
        cache.get(&9).await,
        Err(CacheLookupFailure::NotFound)
    ));

    upstream.offline.store(false, SeqCst);
    assert_eq!(
        CacheLookupSuccess::Refresh(Value(101)),
        cache.get(&1).await.unwrap()
    );
    assert_eq!(
        CacheLookupSuccess::Hit(Value(101)),
        cache.get(&1).await.unwrap()
    );
    assert_eq!(5, upstream.calls.load(SeqCst));
}

#[tokio::test]
async fn ttl_placement_controls_whether_lower_tiers_can_rescue_expired_entries() {
    let upstream = Upstream::default();
    // Zero TTL is deterministic: the top tier always expires immediately.
    let upper = TtlReplacement::new(Duration::ZERO, MemoryStore::new())
        .await
        .unwrap();
    let store = TieredStore::new(RippleMode::ShortCircuit, upper).tier(MemoryStore::new());
    let hydrator = PullHydrator::new(store, upstream.clone());
    assert_eq!(
        Some(CacheLookupSuccess::Miss(Value(1))),
        hydrator.get(&1).await
    );
    assert_eq!(
        Some(CacheLookupSuccess::Hit(Value(1))),
        hydrator.get(&1).await
    );
    assert_eq!(1, upstream.calls.load(SeqCst));

    // TTL outside the tiered store bounds the age of the entire logical cache.
    let store = TieredStore::new(RippleMode::Unified, MemoryStore::new()).tier(MemoryStore::new());
    let store = TtlReplacement::new(Duration::ZERO, store).await.unwrap();
    let hydrator = PullHydrator::new(store, upstream.clone());
    assert_eq!(
        Some(CacheLookupSuccess::Miss(Value(1))),
        hydrator.get(&1).await
    );
    upstream.offline.store(true, SeqCst);
    assert_eq!(None, hydrator.get(&1).await);
    assert_eq!(3, upstream.calls.load(SeqCst));
}

type HttpReply = (Response<()>, Option<String>);

#[derive(Clone, Default)]
struct HttpUpstream {
    replies: Arc<Mutex<VecDeque<HttpReply>>>,
    requests: Arc<Mutex<Vec<Request<()>>>>,
}

impl HttpUpstream {
    fn respond(&self, status: u16, cache_control: &str, body: Option<&str>) {
        self.replies.lock().unwrap().push_back((
            Response::builder()
                .status(status)
                .header("cache-control", cache_control)
                .header("etag", "\"v1\"")
                .body(())
                .unwrap(),
            body.map(str::to_owned),
        ));
    }
}

impl HttpFetcher for HttpUpstream {
    type Key = u32;
    type Value = String;
    type RequestBody = ();
    type ResponseBody = ();

    async fn create_request(&self, key: &u32) -> Option<Request<()>> {
        Some(
            Request::builder()
                .uri(format!("https://example.test/{key}"))
                .body(())
                .unwrap(),
        )
    }

    async fn fetch(&self, request: Request<()>) -> Option<FetchResponse<(), String>> {
        self.requests.lock().unwrap().push(request);
        let (response, body) = self
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected HTTP call");
        match body {
            Some(value) => Some(FetchResponse::Modified { response, value }),
            None => Some(FetchResponse::NotModified { response }),
        }
    }
}

#[tokio::test]
async fn http_revalidation_through_tiers_preserves_stale_body_and_renews_on_304() {
    let upstream = HttpUpstream::default();
    upstream.respond(200, "max-age=0", Some("original"));
    upstream.respond(200, "max-age=3600", Some("other key"));
    upstream.respond(503, "max-age=3600", Some("error page"));
    upstream.respond(304, "max-age=3600", None);
    let store = TieredStore::new(
        RippleMode::Unified,
        LruReplacement::new(capacity(1), MemoryStore::new())
            .await
            .unwrap(),
    )
    .tier(MemoryStore::new());
    let source = CoalescingSourceOfRecord::new(HttpDataSourceOfRecord::new(upstream.clone()));
    let hydrator = PullHydrator::new(store, source);

    assert!(matches!(
        hydrator.get(&1).await,
        Some(CacheLookupSuccess::Miss(_))
    ));
    hydrator.get(&2).await.unwrap(); // Force the stale HTTP record into the lower tier only.
    let Some(CacheLookupSuccess::Stale(record)) = hydrator.get(&1).await else {
        panic!("a server error must preserve the stale record");
    };
    assert_eq!("original", record.inner());
    let Some(CacheLookupSuccess::Refresh(record)) = hydrator.get(&1).await else {
        panic!("304 must refresh the existing record");
    };
    assert_eq!("original", record.inner());
    assert!(matches!(
        hydrator.get(&1).await,
        Some(CacheLookupSuccess::Hit(_))
    ));
    let requests = upstream.requests.lock().unwrap();
    assert_eq!(4, requests.len());
    assert!(!requests[0].headers().contains_key("if-none-match"));
    assert!(!requests[1].headers().contains_key("if-none-match"));
    for request in &requests[2..] {
        assert_eq!("\"v1\"", request.headers()["if-none-match"]);
        assert_eq!("/1", request.uri().path());
    }
    assert!(upstream.replies.lock().unwrap().is_empty());
}
