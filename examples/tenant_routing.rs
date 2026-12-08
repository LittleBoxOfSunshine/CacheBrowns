// SPDX-License-Identifier: MIT OR Apache-2.0

//! Read-through tenant routing with a locally known configuration generation.
//! Run with `cargo run --example tenant_routing`. No network or clock is used.

use std::{borrow::Borrow, sync::Arc};

use cache_browns::{
    hydration::{CacheLookupSuccess, pull::PullHydrator},
    managed_cache::{CacheLookupFailure, InvalidCacheEntryBehavior, ManagedCache},
    source_of_record::SourceOfRecord,
    store::memory::MemoryStore,
};
use tokio::sync::RwLock;

#[derive(Clone, Debug, Eq, PartialEq)]
struct RoutingConfig {
    generation: u64,
    region: String,
}

// Required by the current ManagedCache value bound.
impl From<CacheLookupSuccess<RoutingConfig>> for RoutingConfig {
    fn from(result: CacheLookupSuccess<Self>) -> Self {
        result.into_inner()
    }
}

struct ControlPlane {
    config: RoutingConfig,
    available: bool,
    retrievals: usize,
}

struct TenantRoutingSource {
    control_plane: Arc<RwLock<ControlPlane>>,
}

impl SourceOfRecord for TenantRoutingSource {
    type Key = String;
    type Value = RoutingConfig;

    async fn retrieve<Q: Borrow<Self::Key> + Sync>(&self, key: &Q) -> Option<Self::Value> {
        let mut state = self.control_plane.write().await;
        state.retrievals += 1;
        if state.available && key.borrow() == "tenant-acme" {
            Some(state.config.clone())
        } else {
            None
        }
    }

    async fn is_valid(&self, _key: &Self::Key, value: &Self::Value) -> bool {
        // In a service, this generation could come from a local watch/subscription.
        // Validation must not require downloading the configuration on every hit.
        value.generation == self.control_plane.read().await.config.generation
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    tokio::runtime::Builder::new_current_thread()
        .build()?
        .block_on(run())
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let original = RoutingConfig {
        generation: 1,
        region: "west".into(),
    };
    let control_plane = Arc::new(RwLock::new(ControlPlane {
        config: original.clone(),
        available: true,
        retrievals: 0,
    }));
    let source = TenantRoutingSource {
        control_plane: Arc::clone(&control_plane),
    };
    let mut cache = ManagedCache::new(
        PullHydrator::new(MemoryStore::new(), source),
        InvalidCacheEntryBehavior::ReturnNotValid,
    );
    let tenant = String::from("tenant-acme");

    assert_eq!(
        cache.get(&tenant).await?,
        CacheLookupSuccess::Miss(original.clone())
    );
    assert_eq!(cache.get(&tenant).await?, CacheLookupSuccess::Hit(original));
    assert_eq!(control_plane.read().await.retrievals, 1);
    println!("Cold read: Miss; repeated read: Hit (one source retrieval)");

    let updated = RoutingConfig {
        generation: 2,
        region: "east".into(),
    };
    control_plane.write().await.config = updated.clone();
    assert_eq!(
        cache.get(&tenant).await?,
        CacheLookupSuccess::Refresh(updated)
    );
    println!("Generation changed: Refresh (routing now east)");

    // Simulate learning a newer generation while its data endpoint is unavailable.
    // Update the source, not the managed cache's underlying store.
    let recovered = RoutingConfig {
        generation: 3,
        region: "central".into(),
    };
    {
        let mut state = control_plane.write().await;
        state.config = recovered.clone();
        state.available = false;
    }
    assert!(matches!(
        cache.get(&tenant).await,
        Err(CacheLookupFailure::NotValid)
    ));
    println!("Refresh unavailable: NotValid (stale routing is not served)");

    control_plane.write().await.available = true;
    assert_eq!(
        cache.get(&tenant).await?,
        CacheLookupSuccess::Refresh(recovered)
    );
    assert!(matches!(
        cache.get(&String::from("unknown-tenant")).await,
        Err(CacheLookupFailure::NotFound)
    ));
    assert_eq!(control_plane.read().await.retrievals, 5);
    println!("Source recovered: Refresh; unknown tenant: NotFound");
    Ok(())
}
