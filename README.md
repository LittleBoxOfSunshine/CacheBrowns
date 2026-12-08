<!-- SPDX-License-Identifier: MIT OR Apache-2.0 -->

# CacheBrowns

This crate provides a declarative, programmable managed cache for native applications as well as pre-implemented strategies
for common cache designs.

It emphasizes *correctness* above all else. We're not trying to set performance records, we're eliminating entire
classes of cache invalidation bugs. This doesn't mean it's slow though. In fact, the loosely coupled design enables you
to substitute in faster storage layers by wrapping popular cache stores.

The second priority is flexibility. For maximum interoperability of components, any constraint that isn't necessary for
correctness is not a part of `Trait` contracts and certain optimizations (such as return by reference) are not mandatory
for implementors. 

Finally, speed is still important. Traits accept borrowed keys where practical to
avoid unnecessary key copies. Current read APIs return owned, cloneable values;
applications with large values can consider reference-counted data. Performance
depends on the chosen store, source, and validation strategy.

Spiritually the concepts leveraged here are similar to "one-way data flow" and managed memory. It was inspired by a need
to address cache invalidation bugs at scale for the millions of nodes in the eventually-consistent, distributed systems
powering Azure IMDS and Azure Boost.

## Project status

CacheBrowns is experimental. The manifest currently identifies it as version
`0.0.1`; APIs and behavior may change. Install from the repository and generate
API documentation locally using the commands below. Evaluate the implementations
and failure semantics for your workload before adopting them.

The current implementation includes pull and polling hydration, in-memory and
discrete-file stores, an LRU replacement wrapper, and tiered stores. The
HTTP source adapter is a prototype requiring a user-supplied fetcher. The
`concurrent` and `pub_sub` source modules and the `ttl` replacement module are
placeholders, not available concurrency-control, subscription, or TTL
implementations. The design goals below are not a guarantee that every strategy
has been implemented.

## Usage

Use a Rust toolchain supporting edition 2024. From a checkout:

```sh
cargo run --example tenant_routing
cargo test
cargo doc --no-deps --open
```

The generated API documentation is available locally at
`target/doc/cache_browns/index.html`. For an application consuming the repository,
add these dependencies to its `Cargo.toml` (pin a reviewed revision for
reproducible builds):

```toml
[dependencies]
cache_browns = { git = "https://github.com/LittleBoxOfSunshine/CacheBrowns", branch = "main" }
tokio = { version = "1", features = ["rt"] }
```

### Compose a read-through cache

A `SourceOfRecord` supplies retrieval and validity rules. A `Store` holds cached
values. A `Hydrator` combines the two, and `ManagedCache` applies the policy for
invalid entries. Applications read through the managed cache rather than writing
to its store.

This minimal source represents a fixed catalog snapshot. Its entries remain valid
for the lifetime of the cache; a mutable catalog must instead implement an
appropriate generation, expiration, or other domain-specific validity check.

```rust
use std::borrow::Borrow;

use cache_browns::{
    hydration::{CacheLookupSuccess, pull::PullHydrator},
    managed_cache::{CacheLookupFailure, InvalidCacheEntryBehavior, ManagedCache},
    source_of_record::SourceOfRecord,
    store::memory::MemoryStore,
};

#[derive(Clone, Debug, PartialEq)]
struct Product {
    price_cents: u64,
}

// Required by the current ManagedCache value bound.
impl From<CacheLookupSuccess<Product>> for Product {
    fn from(result: CacheLookupSuccess<Self>) -> Self {
        result.into_inner()
    }
}

struct CatalogSnapshot;

impl SourceOfRecord for CatalogSnapshot {
    type Key = u64;
    type Value = Product;

    async fn retrieve<Q: Borrow<u64> + Sync>(&self, key: &Q) -> Option<Product> {
        (*key.borrow() == 42).then_some(Product { price_cents: 1299 })
    }

    async fn is_valid(&self, _key: &u64, _value: &Product) -> bool {
        true // This snapshot is immutable.
    }
}

async fn demo() -> Result<(), CacheLookupFailure> {
    let mut cache = ManagedCache::new(
        PullHydrator::new(MemoryStore::new(), CatalogSnapshot),
        InvalidCacheEntryBehavior::ReturnNotValid,
    );

    assert!(matches!(cache.get(&42).await?, CacheLookupSuccess::Miss(_)));
    let result = cache.get(&42).await?;
    assert!(matches!(result, CacheLookupSuccess::Hit(_)));
    assert_eq!(result.into_inner().price_cents, 1299);
    assert!(matches!(cache.get(&99).await, Err(CacheLookupFailure::NotFound)));
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    tokio::runtime::Builder::new_current_thread()
        .build()?
        .block_on(demo())?;
    Ok(())
}
```

`ManagedCache::get` takes `&mut self` and a reference to a key (or a type borrowing
that key). Cloning the managed cache shares its hydrator rather than copying the
store. The current managed-cache API requires the value's
`From<CacheLookupSuccess<Value>>` implementation shown above.

Successful reads retain their provenance:

- `Miss(value)`: fetched because the store had no entry.
- `Hit(value)`: the stored entry passed validation.
- `Refresh(value)`: a stored entry was invalid and a replacement was fetched.
- `Stale(value)`: a stored entry was invalid and refresh did not produce a value;
  returned only with `InvalidCacheEntryBehavior::ReturnStale`.

With `ReturnNotValid`, stale results become `CacheLookupFailure::NotValid`.
If neither the store nor retrieval produces a value, the result is
`CacheLookupFailure::NotFound`. `SourceOfRecord::retrieve` returns `Option`, so this
API does not distinguish an absent record from an unavailable source. The source
must ensure retrieved values are suitable for use; pull hydration validates
existing cached entries, not newly retrieved values.

### Runnable example

Run `cargo run --example tenant_routing` from this checkout. The
[tenant routing example](examples/tenant_routing.rs) composes `ManagedCache`,
`PullHydrator`, a `MemoryStore`, and a custom `SourceOfRecord`. It simulates a
service's configuration control plane entirely in memory: a cold read, a cache hit,
a generation-based refresh, a failed refresh with stale data rejected, recovery,
and an unknown tenant. Assertions verify the lookup outcomes and source retrieval
count. It uses no network, credentials, timers, or additional dependencies.

In an actual service, the configuration generation would arrive through a local
watch or subscription; the source adapter would fetch configuration from the
control plane only when needed. This example does not implement that transport.

### Choosing components

- Start with [`PullHydrator`](src/hydration/pull.rs) for on-demand retrieval and
  refresh. It does not coalesce simultaneous requests to the source; implement
  that protection in your source if needed.
- [`PollingHydrator`](src/hydration/polling.rs) refreshes tracked entries in the
  background. It requires a running Tokio runtime and a polling interval; polling
  is not a promise of instantaneous freshness.
- [`MemoryStore`](src/store/memory.rs) is an unbounded in-memory store. Compose
  [`LruReplacement`](src/store/replacement/lru.rs) to bound retention. Eviction
  policy is separate from the source's validity rule.
- [`DiscreteFileStoreVolatile` and `DiscreteFileStoreNonVolatile`](src/store/discrete_files.rs)
  store serialized entries in a dedicated directory. Non-volatile reopening is
  best-effort, reports unreadable paths, and requires considering schema changes;
  it does not replace the source of record or provide a durable database.
- [`TieredStore`](src/store/tiered.rs) composes stores into one logical store.
  Choose whether read side effects should propagate to unused tiers.

`stop_tracking` and `flush` are lifecycle/recovery operations, not a substitute
for source validity rules. Check their failure results. Hydrators currently
suppress store write errors: successful retrieval can still serve a read even
when the store cannot retain it. See the [Store contract](src/store.rs) for the
failure model.

## Background

The following is a condensed discussion of the design motivation and terminology.
For implementation details, use the generated API documentation and linked source
modules above.

### Cache Taxonomy

- Replacement: Algorithm that guides how (or if) entries are evicted when the capacity limit is reached.
- Hydration: The method by which data is retrieved and then stored
- Store: The underlying location + format of cached data
- Source of Record (SoR): The location the real data resides, used to hydrate the cache
- Cache Usage Patterns:
    - Cache-aside: Application managed cache. Application has connections to both the cache and the SoR. If entries are
      missing from the cache, it pulls the value from the SoR directly, then hydrates the cache with the returned value
    - Cache-as-SoR (managed caches): In these patterns the application operates on the cache directly, making it
      transparent
        - Read-through: Hit cache directly, if value is missing it is hydrated from SoR then returned
        - Write-through: Write to cache, make a synchronous write to SoR before returning control flow
        - Write-behind: Write to cache, queue a non-blocking write to the SoR

### Custom and Shared Caches

For the sake of this discussion we'll think of caches as either `custom` and `shared`. Shared implementations would
be examples like caching built into a client such as for HTTP or a database. Custom caches exist because there is no
shared implementation for the application, or as a layer of customization on top of a shared implementation.

## Problem Statement

There are only 2 hard problems in computer science: naming thing, cache invalidation, and off-by-one errors. Most applications
rely upon some sort of external data store that locally stores the data to accelerate lookups. They are the source of much
consternation and cost:

1. Bugs. Cache invalidation is hard, and it's rare for an off the cuff implementation to be correct.
1. Large scale duplication of effort (including redundant testing) as each service builds their own LRU and/or polling
   implementation, often times even multiple cache implementations per project.
1. Poor test coverage. Unit tests usually don't exist, and general test coverage usually isn't good enough (there's a
   lot of ways for the cache to be invalidated, are you covering *all* of them? Have you covered parallel use?)
1. Typically low code quality. The cache implementation is often tightly coupled to application specific details and or
   test coverage is black box end to end scenario testing.

### Root Cause

Cache validation is inherently hard, but unforced errors often make it worse:

- **Unwarranted Optimization** - Scale matters. If an implementation detail is *slightly* slower but safer, do you really want to make that trade off? Remember, caching is meant to avoid operations that are orders of magnitude more expensive. You generally have headroom.
- **Encapsulation / Single Responsibility Principle** - The store and the replacement algorithm shouldn't be coupled, neither should application specific concepts.
- **Manual Management (i.e. cache writes)** - *Writing* to the cache is where cache invalidation issues appear. A bad read is itself a failure to have written first. Much in the way that you rarely need `unsafe` for performance, you rarely need direct write access to a cache.

## Requirements

We can address these issues by providing a generic *read-through* cache that fully encapsulates the underlying store, writes,
evictions, and staleness checks. We contend that the *cache-aside* pattern is generally an anti-pattern that stems from poorly factored caches,
not from a legitimate application specific need. Even in the case where writes or record invalidations are needed they do
not need to be handled by the application code, they can be injected as strategies.

1. **Fully-Managed:** The cache should expose only read operations, never write. If application code ever considers when to
   insert, update, or evict from the cache, then it can never be decoupled. This allows for invariants to be broken which in turn is where bugs are introduced.
1. **Programmable:** In order for a cache to be fully-managed, cache writes must be fully generic. Retrieval logic and
   validation logic must be injectable, and in this sense the subset of a typical cache helper that truly is custom and
   application-specific can be programmed into the broader implementation.
1. **Declarative:** Common strategies should be made available, so that a consumer can simply declare what type of cache
   they need by chaining together the appropriate strategies. The interface can be made easier by naming common
   combinations.
1. **Trackable:** It must be possible to easily see what happened and why when servicing a read request for performance
   tracking and debugging purposes. This does preclude certain types of minor optimizations, but is well worth it given
   that caching is bugprone and the performance data emitted can inform other system design tradeoffs that would net
   bigger gains than the added costs.

## Contributing

This project welcomes contributions and suggestions. By making contributions, you agree that they will be made available
under both licenses of this project.

Before submitting a change, run:

```sh
cargo fmt --all -- --check
cargo check --all-targets
cargo test
cargo test --doc
cargo doc --no-deps
```

Examples should run without external services or credentials. Please include
focused tests for changed behavior and document source freshness assumptions.
See the [issue tracker](https://github.com/LittleBoxOfSunshine/CacheBrowns/issues)
for current work.

## Acknowledgments

This project is a fork of an open source Microsoft Hackathon project. It sat around as a PoC for a while in C++ before
it was eventually ported to Rust as a proposed design for work supporting Azure Boost. That experimental work is
targeting highly specialized environments with trait implementations that aren't appropriate for general use. Seeing
that the idea could be adopted successfully in that environment reinforced its merits. I want to see it though. Since I
don't have time for that at work I decided to do it outside of work.

But that's on my personal time, so it's in my personal repo :)

I have received feedback over the years as this sat on the back burner from some of my colleagues at Microsoft, and I am
happy to list them out here when they confirm they're comfortable being identified publicly that way.

## License

This project is licensed under either of

- [Apache License, Version 2.0](https://www.apache.org/licenses/LICENSE-2.0) ([`LICENSE-APACHE`](LICENSE-APACHE))
- [MIT license](https://opensource.org/licenses/MIT) ([`LICENSE-MIT`](LICENSE-MIT))

at your option.

The [SPDX](https://spdx.dev) license identifier for this project is `MIT OR Apache-2.0`.
