//! A bulk-only catalog presented as ordinary per-product cache lookups.
//!
//! Run with `cargo run --example snapshot_projection`.
//!
//! The backend exposes only a whole-catalog fetch. A unit-key managed cache retains one immutable
//! snapshot; ProjectedCache selects products without retaining a second copy or freshness policy.
//! Both pull and polling use the same source, projection, and concurrency wrappers.
//!
//! This simulated backend exposes a cheap incarnation check, as if an external revision
//! notification had arrived. Real sources without that facility can use TtlSourceOfRecord instead.

use std::{
    borrow::Borrow,
    collections::HashMap,
    num::NonZeroUsize,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};

use cache_browns::{
    hydration::{CacheLookupSuccess, polling::PollingHydrator},
    managed_cache::{
        CacheLookupFailure, InvalidCacheEntryBehavior, ManagedCache, projection::ProjectedCache,
    },
    source_of_record::{
        SourceOfRecord,
        concurrent::{CoalescingSourceOfRecord, ConcurrencyLimitedSourceOfRecord},
    },
    store::memory::MemoryStore,
};
use tokio::sync::RwLock;

#[derive(Clone, Debug, Eq, PartialEq)]
struct Product {
    name: String,
    price_cents: u32,
}

impl Product {
    fn new(name: &str, price_cents: u32) -> Self {
        Self {
            name: name.into(),
            price_cents,
        }
    }
}

struct Catalog {
    incarnation: u64,
    products: HashMap<u32, Product>,
}

struct BackendState {
    catalog: Arc<Catalog>,
    online: bool,
}

#[derive(Clone)]
struct Backend {
    state: Arc<RwLock<BackendState>>,
    fetches: Arc<AtomicUsize>,
}

impl Backend {
    fn new() -> Self {
        Self {
            state: Arc::new(RwLock::new(BackendState {
                catalog: Arc::new(Catalog {
                    incarnation: 1,
                    products: HashMap::from([
                        (1, Product::new("Coffee", 400)),
                        (2, Product::new("Tea", 300)),
                    ]),
                }),
                online: true,
            })),
            fetches: Arc::new(AtomicUsize::new(0)),
        }
    }

    async fn publish(&self, products: HashMap<u32, Product>) {
        let mut state = self.state.write().await;
        state.catalog = Arc::new(Catalog {
            incarnation: state.catalog.incarnation + 1,
            products,
        });
    }

    async fn set_online(&self, online: bool) {
        self.state.write().await.online = online;
    }

    async fn fetch_catalog(&self) -> Option<Arc<Catalog>> {
        self.fetches.fetch_add(1, SeqCst);
        // Stand in for network I/O so concurrent callers can join the same source flight.
        tokio::task::yield_now().await;
        let state = self.state.read().await;
        if !state.online {
            eprintln!("Simulated catalog endpoint is offline; bulk fetch failed.");
            return None;
        }
        Some(state.catalog.clone())
    }
}

struct CatalogSource(Backend);

impl SourceOfRecord for CatalogSource {
    type Key = ();
    type Value = Arc<Catalog>;

    async fn retrieve<Q: Borrow<()> + Sync>(&self, _: &Q) -> Option<Self::Value> {
        self.0.fetch_catalog().await
    }

    async fn is_valid(&self, _: &(), cached: &Self::Value) -> bool {
        cached.incarnation == self.0.state.read().await.catalog.incarnation
    }
}

fn snapshot_source(backend: Backend) -> impl SourceOfRecord<Key = (), Value = Arc<Catalog>> {
    // Every product lookup maps to (), so sharing happens at whole-catalog scope.
    CoalescingSourceOfRecord::new(ConcurrencyLimitedSourceOfRecord::new(
        CatalogSource(backend),
        NonZeroUsize::new(1).unwrap(),
    ))
}

fn select_product(catalog: &Arc<Catalog>, id: &u32) -> Option<Product> {
    catalog.products.get(id).cloned()
}

async fn pull_example() {
    println!("Pull: cache one snapshot, project many products.");
    let backend = Backend::new();
    let old_snapshot = backend.state.read().await.catalog.clone();
    let snapshots = ManagedCache::memory(
        snapshot_source(backend.clone()),
        InvalidCacheEntryBehavior::ReturnStale,
    );
    let mut products = ProjectedCache::new(snapshots, select_product);
    let mut other_reader = products.clone();

    let (coffee, tea) = tokio::join!(products.get(&1), other_reader.get(&2));
    assert_eq!(
        coffee.unwrap(),
        CacheLookupSuccess::Miss(Product::new("Coffee", 400))
    );
    assert_eq!(
        tea.unwrap(),
        CacheLookupSuccess::Miss(Product::new("Tea", 300))
    );
    assert_eq!(backend.fetches.load(SeqCst), 1);
    println!("  Different product keys shared one whole-catalog fetch.");

    assert!(matches!(
        products.get(&99).await,
        Err(CacheLookupFailure::NotFound)
    ));
    assert_eq!(backend.fetches.load(SeqCst), 1);
    assert!(matches!(
        products.get(&2).await,
        Ok(CacheLookupSuccess::Hit(_))
    ));
    println!("  Fresh hits and authoritative missing keys require no new fetch.");

    backend
        .publish(HashMap::from([
            (1, Product::new("Coffee", 450)),
            (3, Product::new("Cocoa", 350)),
        ]))
        .await;
    assert_eq!(
        products.get(&1).await.unwrap(),
        CacheLookupSuccess::Refresh(Product::new("Coffee", 450))
    );
    assert!(matches!(
        other_reader.get(&2).await,
        Err(CacheLookupFailure::NotFound)
    ));
    assert_eq!(
        other_reader.get(&3).await.unwrap(),
        CacheLookupSuccess::Hit(Product::new("Cocoa", 350))
    );
    assert_eq!(backend.fetches.load(SeqCst), 2);
    assert_eq!(old_snapshot.products.get(&1).unwrap().price_cents, 400);
    assert!(old_snapshot.products.contains_key(&2));
    println!("  One replacement changed prices, added Cocoa, and removed Tea for every reader.");
    println!("  Readers retaining the old Arc still see a coherent old table.");

    backend.set_online(false).await;
    backend
        .publish(HashMap::from([(1, Product::new("Coffee", 500))]))
        .await;
    assert_eq!(
        products.get(&1).await.unwrap(),
        CacheLookupSuccess::Stale(Product::new("Coffee", 450))
    );
    assert!(matches!(
        products.get(&4).await,
        Err(CacheLookupFailure::NotValid)
    ));
    println!("  A failed refresh preserves stale data, but cannot prove a missing key is absent.");
    // ReturnNotValid would reject the stale product too; the view inherits the inner cache policy.

    backend.set_online(true).await;
    assert_eq!(
        products.get(&1).await.unwrap(),
        CacheLookupSuccess::Refresh(Product::new("Coffee", 500))
    );
    let before_cleanup = backend.fetches.load(SeqCst);
    let released: Vec<_> = products
        .flush_snapshot()
        .await
        .collect::<Result<_, _>>()
        .expect("snapshot cleanup failed");
    assert_eq!(released, vec![()]);
    assert_eq!(
        other_reader.get(&1).await.unwrap(),
        CacheLookupSuccess::Miss(Product::new("Coffee", 500))
    );
    assert_eq!(backend.fetches.load(SeqCst), before_cleanup + 1);
    println!("  Recovery refreshes normally; explicit cleanup releases the shared snapshot.");
}

async fn polling_example() {
    println!("Polling: the same view over a background-refreshed snapshot.");
    let backend = Backend::new();
    let snapshots = ManagedCache::new(
        PollingHydrator::new(
            snapshot_source(backend.clone()),
            MemoryStore::new(),
            Duration::from_millis(20),
        ),
        InvalidCacheEntryBehavior::ReturnStale,
    );
    let mut products = ProjectedCache::new(snapshots, select_product);

    // Even an absent product bootstraps the unit-key snapshot and starts tracking it for polling.
    assert!(matches!(
        products.get(&99).await,
        Err(CacheLookupFailure::NotFound)
    ));
    backend
        .publish(HashMap::from([(3, Product::new("Cocoa", 375))]))
        .await;

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match products.get(&3).await {
                Ok(CacheLookupSuccess::Hit(product)) => {
                    assert_eq!(product, Product::new("Cocoa", 375));
                    break;
                }
                Err(CacheLookupFailure::NotValid) => {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                result => panic!("unexpected polling result: {result:?}"),
            }
        }
    })
    .await
    .expect("background polling did not publish the replacement snapshot");
    assert!(matches!(
        products.get(&1).await,
        Err(CacheLookupFailure::NotFound)
    ));
    println!("  Background polling published the new table, including its deletions.");
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    pull_example().await;
    polling_example().await;
}
