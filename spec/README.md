<!-- SPDX-License-Identifier: MIT OR Apache-2.0 -->

# Cache coherency model

## What this establishes (and what it does not)

The architectural claim is **conditional safety**, not "cache bugs cannot occur":

> If every layer preserves source provenance, validation is sound, values cannot
> be mutated through aliases, and shared operations satisfy the synchronization
> contract below, callers receive only source-derived values. A normal success
> has evidence of validity at its source observation; an explicitly stale
> success requires the caller's opt-in. Failed storage and cleanup do not bypass
> those rules, including when reads and background refreshes interleave.

No public insert API substantially reduces the trusted writer set. It does not
prove that this set is well behaved. In particular, `Clone + Send + Sync` does
not imply immutable snapshots: a value such as `Arc<Mutex<T>>` may allow callers
to mutate the same object retained by the store. A custom hydrator, source,
store, or retained shared backend handle can also violate the assumptions.

This is a hand-written abstraction, **not a refinement proof of the Rust
implementation**, a memory-safety proof, or a proof for arbitrary model sizes.
TLC exhaustively checks the finite instances below; passing instances are
evidence, not a general inductive theorem. There are no fairness assumptions or
liveness claims. Source failures, write failures, and cleanup failures may
continue forever; freshness need not eventually be restored.

## Contracts and implementation mapping

| Model concept | Repository basis |
| --- | --- |
| Caller starts reads and chooses stale policy; cannot insert | [README requirements](../README.md#requirements), [ManagedCache](../src/managed_cache.rs) |
| Explicit cleanup is allowed, but is not an invalidation barrier | `ManagedCache::flush`, `ManagedCache::stop_tracking` rustdoc in [managed_cache.rs](../src/managed_cache.rs) |
| `Read`, `Validate`, `Fetch`, `Commit`, `Reply` are separate steps | Lock and await boundaries in [PullHydrator](../src/hydration/pull.rs) |
| Polling hits validate without on-demand refresh; polling miss fetches | [PollingHydrator::get](../src/hydration/polling.rs) |
| Polling peeks without usage effects, fetches outside the lock, updates only existing entries | [PollingHydrator::poll](../src/hydration/polling.rs), `Store::peek` / `Store::update` in [store.rs](../src/store.rs) |
| Hit/Miss/Refresh/Stale and failure classification | [hydration.rs](../src/hydration.rs), `ManagedCache::get` in [managed_cache.rs](../src/managed_cache.rs) |
| Retrieval is authoritative; validity belongs to the source | [SourceOfRecord](../src/source_of_record.rs) |
| Replacement changes residency, not source validity | `ManagedCache::lru_memory` in [managed_cache.rs](../src/managed_cache.rs), [TTL source rustdoc](../src/source_of_record/ttl.rs) |
| Reads touch usage; peek does not; update does not create entries | [Store trait rustdoc](../src/store.rs), [LRU implementation](../src/store/replacement/lru.rs) |
| Bottom-first mutations can partially succeed; tiers need not contain the same keys | [TieredStore rustdoc and implementation](../src/store/tiered.rs) |

### Semantic obligations not enforced by the traits

1. **Authority and key identity.** Retrieval, including hinted and batch
   retrieval, returns an authentic value for the requested key. Hints are only
   optimizations, not permission to replay invalid data as fresh.
2. **Sound validation.** A positive `is_valid` is evidence for that exact key
   and value at an observation during validation. No promise extends that
   evidence indefinitely through subsequent awaits or source changes.
3. **Snapshot isolation.** Cloning and returning values cannot give callers a
   mutation capability over cached or in-flight snapshots. All writers,
   including external actors on persistent/shared stores, obey the protocol.
4. **Store integrity.** Reads return an authentic stored snapshot for the right
   key. A failed operation may retain stale data or remove data, but cannot
   fabricate/cross-wire values or corrupt metadata. `update` never inserts an
   absent key. Partial writes across tiers are handled separately below.
5. **Synchronization.** The hydrator's outer `RwLock` serializes mutations
   against reads and other mutations. Side effects of concurrent `get`/`poke`
   calls must themselves be safe and serializable: a shared lock does not
   serialize readers. Cancellation must leave the same integrity guarantees;
   the model does not expand cancellation inside a store operation.
6. **Replacement integrity.** Residency and usage metadata agree at observable
   operation boundaries, and a bounded store does not exceed capacity. Startup
   state has already been checked/reconciled, including pre-existing data.

These are obligations to verify for each concrete implementation, not extra
guarantees supplied by `Send`, `Sync`, or the absence of a public insert method.
The [Store::put rustdoc](../src/store.rs) calls the operation infallible while
its signature returns `CacheBrownsResult<()>`; the model follows the signature
and hydrators' actual behavior of returning fetched data even if storage fails.

## Executable models

### CacheCoherence

[CacheCoherence.tla](CacheCoherence.tla) models source changes, concurrent
cloned-cache readers, source failures, delayed writes, background polling,
eviction, and arbitrary partially successful cleanup.

Each key's value carries a key and a monotonically increasing version.
Retrieval observes the current version; source changes happen independently of
cache locks. This is a deliberately strong, versioned source instance, not a
universal definition of validity. Real sources may instead use TTL, ETAGs, or
application-defined acceptance windows. A version is also the provenance token:
versions never repeat, so old authentic values remain identifiable.

`certified` is ghost evidence captured at validation/retrieval, not an
additional runtime validity check. `freshAtReturn` records freshness exactly
at the response step, not at arbitrary later times.

Store operations are atomic at the **outer hydrator lock** boundary. Source
calls are not combined with writes into an atomic cache operation.
Polling retains a read lock through cached-value validation; pull releases it
before validation. Reads may overlap; usage side effects are abstracted as
atomic operations under obligation 5.

The replacement layer is an idealized LRU reference sequence, oldest first.
A read or put moves an existing key to the newest end; peek and polling update
do not. Capacity eviction removes the oldest entry. Failed insertion may occur
after a successful eviction. This abstracts eviction policy away from freshness;
it does **not** verify the raw-pointer LRU implementation or other replacement
policies. `Cleanup` chooses any subset to remove, representing `stop_tracking`,
eviction, and full/partially failed flush. Errors' detailed reporting is outside
the safety abstraction.

| Checked invariant | Meaning |
| --- | --- |
| `TypeOK` | Every state and worker record is well formed |
| `StoreAuthenticity` | Stored snapshots are from the right key's source history |
| `ReplacementIntegrity` | Capacity, uniqueness, and residency/usage agreement |
| `ReadLockIntegrity` | Polling cached-value validation retains its read lock |
| `ResponseSafety` | Correct-key authentic responses; normal successes have observation evidence; stale successes require opt-in |

`ResponseSafety` does **not** require a stored value to remain fresh. In
particular, strict mode must fail rather than deliver an uncertified stale
value; it does not guarantee availability.

Finite exhaustive configurations (no depth or state constraints):

| Configuration | Keys | Concurrent workers | Source versions | Capacity |
| --- | --- | --- | --- | --- |
| [Pull.cfg](Pull.cfg) | 1 | 2 readers | 0, 1 | 1 |
| [Polling.cfg](Polling.cfg) | 1 | 1 reader + 1 poller | 0, 1 | 1 |
| [Eviction.cfg](Eviction.cfg) | 2 | 2 readers | 0 | 1 |

Workers can repeatedly issue operations. Each read independently chooses the
strict or stale-allowed policy, a conservative overapproximation of real
clones, which preserve their configured policy. Polling picks
an arbitrary present key per entry refresh rather than modeling batch iteration,
timers, or task cancellation. A deleted key is not resurrected by a polling
`update`, but a concurrent on-demand `put` may reinsert it. A delete/reinsert
cycle can also let an older poll update the new entry: no generation fence is
promised. There is no global flush/stop-tracking barrier.

### TieredCoherence

[TieredCoherence.tla](TieredCoherence.tla) isolates the two-tier partial-write
argument in the implementation rustdoc: initially equal copies, one refresh,
second-tier-operation failure, independent eviction, and promotion. `NoOlderLower`
says that at completed-operation boundaries a present lower copy cannot be
older than a present upper copy. Bottom-first writes preserve this property
in this scenario. `EqualCopies` is deliberately **not** an invariant.

This narrow scenario does not establish a general theorem about recursive
tiers, repeated refreshes, concurrent promotion, cancellation, or partial
delete/take/flush. Tiers are not collapsed into an assumed equal-copy store.
The main model assumes only authentic reads from a logical store; different
historical versions in different tiers are compatible with that weaker contract.

## Negative controls and overstrong claims

[check.py](check.py) requires a specific TLC invariant violation for each of
these cases. A parse error, deadlock, unexpected invariant, JVM failure, or
unrelated nonzero exit is **not** accepted as a successful negative control.

| Case | Expected violated invariant | Representative witness |
| --- | --- | --- |
| `caller-write` | `StoreAuthenticity` | Enable an unauthorized writer; replace an entry with a never-issued version |
| `lying-validator` | `ResponseSafety` | Cache v0; advance source to v1; validator accepts v0; strict read returns Hit without sound evidence |
| `fresh-at-return` | `FreshAtReturn` | Fetch v0; source advances; return v0 as Miss |
| `out-of-order-fetch` | `NoStoreRollback` | A fetches v0; source advances; B fetches/stores v1; A stores v0 |
| `tier-divergence` | `EqualCopies` | Lower write v1 succeeds; upper write fails and retains v0 |
| `top-first` | `NoOlderLower` | Mutated top-first write installs upper v1, then lower write fails leaving v0 |

The last four are limits of stronger claims, not failures of the checked
provenance/validation policy. In particular, bottom-first writes do not
guarantee equal copies. A caller could see old upper data while a newer lower
copy exists; a sound validator still has to arbitrate its acceptability.

## Rust refinement work still required

Do not use a passing abstract model to certify all shipped implementations.
For example, the current [LRU](../src/store/replacement/lru.rs) declares unsafe
`Send`/`Sync` but mutates `RefCell`/raw-pointer list metadata in `get(&self)`.
Two hydrator readers can enter those mutations concurrently. This is not
discharged by the outer read lock or by the atomic usage abstraction.
Its `put` also adds usage metadata before awaiting the underlying fallible
`put`, so failure-path metadata/residency agreement needs a separate check.
These prevent claiming that all concrete implementations already satisfy the
model's obligations; Rust fixes are outside this model-only change.

Other unmodeled obligations include filesystem integrity, HTTP and pub/sub
source semantics, batching/coalescing, TTL clock behavior, persistent startup
recovery, other replacement policies, pointer safety, and cancellation inside
layered operations. Coalescing overlapping source calls does not by itself
order later cache commits.

## Running

Requires Python 3 and Java 11+ with permission for TLC's local JVM facilities.
Download the official, pinned [TLA+ tools v1.7.4](https://github.com/tlaplus/tlaplus/releases/tag/v1.7.4):

```sh
curl -fL -o "$TMPDIR/tla2tools.jar" \
  https://github.com/tlaplus/tlaplus/releases/download/v1.7.4/tla2tools.jar
python3 spec/check.py --jar "$TMPDIR/tla2tools.jar"
# Also print the expected counterexample traces:
python3 spec/check.py --jar "$TMPDIR/tla2tools.jar" --show-counterexamples
```

Use `--java /path/to/java` if needed. The runner copies modules/configurations
to a temporary directory, puts all TLC artifacts there, and removes that
directory on exit. It runs four positive cases and six negative controls,
exiting unsuccessfully if any result differs from expectation. Individual
positive configurations can also be opened with the TLA+ Toolbox.

Syntax/semantic checking without state exploration:

```sh
java -cp "$TMPDIR/tla2tools.jar" tla2sany.SANY \
  spec/CacheCoherence.tla spec/TieredCoherence.tla
```

### Verified results

Using TLA+ tools v1.7.4 (TLC 2.19) and Java 21, all ten runner cases passed.
The four positive configurations completed exhaustive exploration with no
invariant violations and no states remaining on the search queue:

| Case | Generated states | Distinct states |
| --- | --- | --- |
| Pull | 47,078 | 8,646 |
| Polling | 4,980 | 1,006 |
| Eviction | 38,845 | 4,593 |
| Tiered | 17 | 8 |

All six negative controls produced their specific expected invariant violation
and TLC's invariant-violation exit code. Both modules also passed SANY. These
results establish the stated checks for the finite configurations only, not a
general proof or Rust implementation certification.

The initial sandbox denied a Java local socket operation
(`java.rmi.server.ExportException`, `SocketException: Operation not permitted`);
the successful run used temporarily disabled sandboxing. TLC needs a policy
that permits its local JVM facilities.
