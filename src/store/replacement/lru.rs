// This implementation borrows heavily from https://crates.io/crates/lru

use std::{
    borrow::Borrow,
    cell::RefCell,
    collections::HashMap,
    hash::{Hash, Hasher},
    mem::MaybeUninit,
    num::NonZeroUsize,
    ptr,
    ptr::NonNull,
    vec,
};

use itertools::Itertools;

use crate::{CacheBrownsResult, store::Store};

#[derive(Eq, Debug)]
struct KeyRef<Key>
where
    Key: Eq,
{
    pub key: *const Key,
}

impl<Key, B> From<&B> for KeyRef<Key>
where
    Key: Eq,
    B: Borrow<Key>,
{
    fn from(key: &B) -> Self {
        KeyRef {
            key: ptr::from_ref(key.borrow()),
        }
    }
}

impl<Key: Hash> Hash for KeyRef<Key>
where
    Key: Eq,
{
    fn hash<H: Hasher>(&self, state: &mut H) {
        unsafe { (*self.key).hash(state) }
    }
}

impl<Key: PartialEq> PartialEq for KeyRef<Key>
where
    Key: Eq,
{
    fn eq(&self, other: &KeyRef<Key>) -> bool {
        unsafe { (*self.key).eq(&*other.key) }
    }
}

struct Entry<Key> {
    pub key: MaybeUninit<Key>,
    pub previous: *mut Entry<Key>,
    pub next: *mut Entry<Key>,
}

impl<Key> Entry<Key> {
    fn new(key: Key) -> Self {
        Self {
            key: MaybeUninit::new(key),
            previous: ptr::null_mut(),
            next: ptr::null_mut(),
        }
    }

    fn new_edge() -> Self {
        Self {
            key: MaybeUninit::uninit(),
            previous: ptr::null_mut(),
            next: ptr::null_mut(),
        }
    }
}

/// Implements the Least Recently Used replacement strategy on top of an arbitrary data store.
///
/// ## Volatility
///
/// While it supports non-volatile data, the usage order metadata held in memory is volatile.
/// For example, if you restart the process the same data will load, but the order depends on
/// the order the underlying store iterates keys over. This tradeoff was chosen because committing
/// usage tracking in a non-volatile store means that all read operations are now writes and
/// potentially expensive calls. Given that the point of a cache is to optimize reads and storing
/// the order perfectly over long periods of time isn't generally needed, this is the better default
/// implementation.
///
/// ## Thread Safety
///
///  poses a challenge to the [`Store`] trait. [`Store::get`] is immutable, this is because
/// for all basic stores there are no side effects and thus
pub struct LruReplacement<Key, Value, S>
where
    Key: Eq + Hash + Send + Sync,
    S: Store<Key = Key, Value = Value>,
{
    store: S,
    index: RefCell<HashMap<KeyRef<Key>, NonNull<Entry<Key>>>>,
    max_capacity: NonZeroUsize,
    head: *mut Entry<Key>,
    tail: *mut Entry<Key>,
}

unsafe impl<Key, Value, S> Send for LruReplacement<Key, Value, S>
where
    Key: Eq + Hash + Clone + Send + Sync,
    Value: Clone + Send + Sync,
    S: Store<Key = Key, Value = Value>,
{
}

unsafe impl<Key, Value, S> Sync for LruReplacement<Key, Value, S>
where
    Key: Eq + Hash + Clone + Send + Sync,
    Value: Clone + Send + Sync,
    S: Store<Key = Key, Value = Value>,
{
}

impl<Key, Value, S> LruReplacement<Key, Value, S>
where
    Key: Eq + Hash + Clone + Send + Sync,
    Value: Clone + Send + Sync,
    S: Store<Key = Key, Value = Value>,
{
    /// Builds usage metadata without deleting entries. Rejects oversized stores
    /// with an error reporting the entry count and configured capacity.
    ///
    /// On error, the owned store is dropped; its destructor's behavior still applies.
    pub async fn new(max_capacity: NonZeroUsize, store: S) -> CacheBrownsResult<Self> {
        Self::new_inner(max_capacity, store, false).await
    }

    /// Builds usage metadata and deletes excess entries from the beginning of the
    /// store's key iteration order, not necessarily historical usage order.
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
        let keys: Vec<Key> = store.keys().await.collect();
        if !trim {
            super::validate_initial_capacity(keys.len(), max_capacity)?;
        }
        let mut lru = Self {
            store,
            index: RefCell::new(HashMap::new()),
            max_capacity,
            head: Box::into_raw(Box::new(Entry::new_edge())),
            tail: Box::into_raw(Box::new(Entry::new_edge())),
        };

        unsafe {
            (*lru.head).next = lru.tail;
            (*lru.tail).previous = lru.head;
        }

        // If the data store is non-volatile, there might already be data present. Iterate through
        // the values to build out an arbitrary usage order.
        for key in keys {
            lru.add_to_usage_order(key);
        }

        lru.remove_excess_entries().await?;

        Ok(lru)
    }

    fn mark_as_most_recent<Q: Borrow<<LruReplacement<Key, Value, S> as Store>::Key>>(
        &self,
        key: &Q,
    ) {
        // Private function, it is never called on keys that don't exist.
        let entry = self
            .index
            .borrow()
            .get(&KeyRef::from(key))
            .unwrap()
            .as_ptr();
        self.detach(entry);
        self.attach_head(entry);
    }

    fn add_to_usage_order(&self, key: S::Key) {
        unsafe {
            let entry = Box::into_raw(Box::new(Entry::new(key.clone())));
            self.attach_head(entry);
            let key_ref = KeyRef {
                key: (*entry).key.as_ptr(),
            };
            self.index
                .borrow_mut()
                .insert(key_ref, NonNull::new_unchecked(entry));
        }
    }

    fn remove_from_usage_order<Q: Borrow<<LruReplacement<Key, Value, S> as Store>::Key>>(
        &self,
        key: &Q,
    ) -> bool {
        if let Some(entry) = self.index.borrow_mut().remove(&KeyRef::from(key)) {
            let entry = entry.as_ptr();
            self.detach(entry);
            unsafe {
                let _ = Box::from_raw(entry);
            }

            return true;
        }

        false
    }

    fn detach(&self, entry: *mut Entry<Key>) {
        unsafe {
            (*(*entry).previous).next = (*entry).next;
            (*(*entry).next).previous = (*entry).previous;
        }
    }

    fn attach_head(&self, entry: *mut Entry<Key>) {
        unsafe {
            (*entry).next = (*self.head).next;
            (*entry).previous = self.head;
            (*self.head).next = entry;
            (*(*entry).next).previous = entry;
        }
    }

    async fn remove_excess_entries(&mut self) -> CacheBrownsResult<()> {
        while self.index.borrow().len() > self.max_capacity.get() {
            self.try_delete_last().await?;
        }

        Ok(())
    }

    async fn try_delete_last(&mut self) -> CacheBrownsResult<()> {
        unsafe {
            // SAFETY: put and remove_excess_entries call this only when the index length is
            // at least the nonzero capacity, so `tail.previous` is a real, initialized entry.
            // The underlying delete leaves usage metadata unchanged, and &mut self gives
            // exclusive access through removal from the list and index.
            let _ = self
                .store
                .delete((*(*self.tail).previous).key.assume_init_ref())
                .await?;

            self.remove_last_entry_from_index();
        }

        Ok(())
    }

    /// # Safety
    /// The usage list must be nonempty and consistent with the index. Its entries must be live,
    /// uniquely owned Box allocations with initialized keys. No concurrent access to the usage
    /// metadata may occur during removal.
    unsafe fn remove_last_entry_from_index(&self) {
        let last_key = KeyRef {
            // SAFETY: The caller guarantees tail.previous is a live entry with an initialized key.
            key: unsafe { &(*(*(*self.tail).previous).key.as_ptr()) },
        };

        let last_entry = self.index.borrow_mut().remove(&last_key).unwrap();
        let last_entry_ptr: *mut Entry<Key> = last_entry.as_ptr();

        // SAFETY: Removing the index entry does not drop its allocation or initialized key.
        unsafe {
            (*last_entry_ptr).key.assume_init_drop();
        }

        self.detach(last_entry_ptr);
        // SAFETY: The entry is now unlinked and unindexed; reclaim its uniquely owned Box once.
        unsafe {
            let _ = Box::from_raw(last_entry_ptr);
        }
    }
}

impl<Key, Value, S> Drop for LruReplacement<Key, Value, S>
where
    Key: Eq + Hash + Send + Sync,
    S: Store<Key = Key, Value = Value>,
{
    fn drop(&mut self) {
        self.index
            .borrow_mut()
            .drain()
            .for_each(|(_, entry)| unsafe {
                let _ = Box::from_raw(entry.as_ptr());
            });

        // These were allocated at construction time unconditionally. Never are deleted during
        // mutations. Must be freed now.
        unsafe {
            let _ = Box::from_raw(self.head);
            let _ = Box::from_raw(self.tail);
        }
    }
}

impl<Key, Value, S> Store for LruReplacement<Key, Value, S>
where
    Key: Eq + Hash + Clone + Send + Sync,
    Value: Clone + Send + Sync,
    S: Store<Key = Key, Value = Value>,
{
    type Key = Key;
    type Value = Value;

    // Avoid underlying [`keys`] implementation to guarantee an all memory operation.
    type KeyIterator = vec::IntoIter<Key>;

    // Because flush can fail, we can't rely on our own iterator as a potential optimization.
    type FlushResultIterator = vec::IntoIter<CacheBrownsResult<Self::Key>>;

    async fn get<Q: Borrow<Self::Key> + Sync>(&self, key: &Q) -> Option<Self::Value> {
        crate::legacy_lookup(self.try_get(key).await, "lru.get")
    }

    async fn try_get<Q: Borrow<Self::Key> + Sync>(
        &self,
        key: &Q,
    ) -> CacheBrownsResult<Option<Self::Value>> {
        let value = self.store.try_get(key).await?;

        if value.is_some() {
            self.mark_as_most_recent(key);
        }

        Ok(value)
    }

    async fn poke<Q: Borrow<Self::Key> + Sync>(&self, key: &Q) {
        self.store.poke(key).await;
        if self.store.contains(key).await {
            self.mark_as_most_recent(key);
        }
    }

    async fn peek<Q: Borrow<Self::Key> + Sync>(&self, key: &Q) -> Option<Self::Value> {
        crate::legacy_lookup(self.try_peek(key).await, "lru.peek")
    }

    async fn try_peek<Q: Borrow<Self::Key> + Sync>(
        &self,
        key: &Q,
    ) -> CacheBrownsResult<Option<Self::Value>> {
        self.store.try_peek(key).await
    }

    async fn update(&mut self, key: Self::Key, value: Self::Value) -> CacheBrownsResult<()> {
        self.store.update(key, value).await
    }

    async fn put(&mut self, key: Self::Key, value: Self::Value) -> CacheBrownsResult<()> {
        if self.index.borrow().len() >= self.max_capacity.get()
            // If the key is already present, this is an update and no eviction should occur
            && !self.contains(&key).await
        {
            // We failed to evict, so to honor space limit we can't insert
            self.try_delete_last().await?;
        }

        self.store.put(key.clone(), value).await?;

        // Update
        if self.contains(&key).await {
            self.mark_as_most_recent(&key);
        }
        // Insert
        else {
            self.add_to_usage_order(key.clone());
        }

        Ok(())
    }

    async fn delete<Q: Borrow<Self::Key> + Sync>(
        &mut self,
        key: &Q,
    ) -> CacheBrownsResult<Option<Self::Key>> {
        self.store.delete(key).await.map(|key| {
            key.inspect(|key| {
                self.remove_from_usage_order(&key);
            })
        })
    }

    async fn flush(&mut self) -> Self::FlushResultIterator {
        let mut flush_results = Vec::new();
        flush_results.reserve_exact(self.index.borrow().len());

        // Remove anything that was successfully deleted from usage order
        for result in self.store.flush().await {
            flush_results.push(result.inspect(|key| {
                self.remove_from_usage_order(&key);
            }));
        }

        flush_results.into_iter()
    }

    async fn keys(&self) -> Self::KeyIterator {
        // We can optimize by guaranteeing a memory lookup checking the metadata instead of the
        // underlying store, which may or may not be in memory
        unsafe {
            self.index
                .borrow()
                .keys()
                .map(|k| (*k.key).clone())
                .collect_vec()
                .into_iter()
        }
    }

    async fn contains<Q: Borrow<Self::Key> + Sync>(&self, key: &Q) -> bool {
        // We can optimize by guaranteeing a memory lookup checking the metadata instead of the
        // underlying store, which may or may not be in memory
        self.index.borrow().contains_key(&KeyRef::from(key))
    }

    async fn take<Q: Borrow<Self::Key> + Sync>(
        &mut self,
        _key: &Q,
    ) -> CacheBrownsResult<Option<(Self::Key, Self::Value)>> {
        todo!()
    }
}

#[cfg(test)]
mod tests {
    use std::{
        borrow::Borrow, collections::BTreeSet, fmt::Debug, hash::Hash, io::ErrorKind,
        num::NonZeroUsize, ptr, vec,
    };

    use itertools::{Itertools, assert_equal};
    use test_case::test_case;

    use crate::{
        CacheBrownsResult,
        store::{
            Store,
            memory::MemoryStore,
            replacement::lru::{KeyRef, LruReplacement},
            test_helpers::{MockStore, MockStoreWrapper},
        },
    };

    async fn lru(max_capacity: usize) -> LruReplacement<u32, u32, MemoryStore<u32, u32>> {
        let store = MemoryStore::new();
        LruReplacement::new(NonZeroUsize::new(max_capacity).unwrap(), store)
            .await
            .unwrap()
    }

    fn assert_key_is_most_recent<
        K: Eq + Hash + Debug + Send + Sync,
        V,
        S: Store<Key = K, Value = V>,
    >(
        store: &LruReplacement<K, V, S>,
        key: K,
    ) {
        unsafe {
            assert_eq!(key, (*(*store.head).next).key.assume_init_read());
        }
    }

    #[tokio::test]
    async fn empty_lru_can_drop() {
        let _ = lru(1).await;
    }

    #[tokio::test]
    async fn get_on_missing_key_no_side_effects() {
        let store = lru(1).await;

        assert_eq!(None, store.get(&0).await);
        assert_eq!(0, store.index.borrow().len());
    }

    #[tokio::test]
    async fn capacity_exceeded_oldest_key_removed() {
        let mut store = lru(1).await;
        store.put(0, 1).await.unwrap();
        store.put(1, 1).await.unwrap();

        assert_eq!(None, store.get(&0).await);
        assert_eq!(1, store.index.borrow().len());
        assert_key_is_most_recent(&store, 1);
    }

    #[tokio::test]
    async fn peek_no_side_effects() {
        let mut store = lru(2).await;
        store.put(0, 1).await.unwrap();
        store.put(1, 1).await.unwrap();

        assert_key_is_most_recent(&store, 1);
        store.peek(&0).await;
        assert_key_is_most_recent(&store, 1);
    }

    #[tokio::test]
    async fn get_marks_as_latest() {
        let mut store = lru(2).await;
        store.put(0, 1).await.unwrap();
        store.put(1, 1).await.unwrap();

        assert_key_is_most_recent(&store, 1);
        store.get(&0).await;
        assert_key_is_most_recent(&store, 0);
    }

    #[tokio::test]
    async fn poke_protects_the_touched_entry_from_eviction() {
        let mut store = lru(2).await;
        store.put(0, 10).await.unwrap();
        store.put(1, 20).await.unwrap();

        store.poke(&0).await;
        store.put(2, 30).await.unwrap();

        assert_eq!(Some(10), store.peek(&0).await);
        assert_eq!(None, store.peek(&1).await);
        assert_eq!(Some(30), store.peek(&2).await);
    }

    #[tokio::test]
    async fn poke_on_missing_key_does_not_change_eviction_order() {
        let mut store = lru(2).await;
        store.poke(&99).await;
        store.put(0, 10).await.unwrap();
        store.put(1, 20).await.unwrap();

        store.poke(&99).await;
        store.put(2, 30).await.unwrap();

        assert!(!store.contains(&99).await);
        assert_eq!(None, store.peek(&0).await);
        assert_eq!(Some(20), store.peek(&1).await);
        assert_eq!(Some(30), store.peek(&2).await);
    }

    #[tokio::test]
    async fn put_existing_value_updates_and_marked_latest() {
        let mut store = lru(2).await;
        store.put(0, 1).await.unwrap();
        store.put(1, 1).await.unwrap();

        // Confirm latest as invariant
        assert_key_is_most_recent(&store, 1);

        store.put(0, 42).await.unwrap();

        // Confirm original value is now latest
        assert_key_is_most_recent(&store, 0);

        // Peak used to avoid side effects
        assert_eq!(42u32, store.peek(&0).await.unwrap())
    }

    #[tokio::test]
    async fn put_would_evict_but_is_update() {
        let mut store = lru(2).await;
        store.put(0, 1).await.unwrap();
        store.put(1, 1).await.unwrap();

        store.put(0, 2).await.unwrap();

        assert!(store.store.contains(&0).await);
        assert!(store.store.contains(&1).await);
        assert!(store.index.borrow().contains_key(&KeyRef::from(&0)));
        assert!(store.index.borrow().contains_key(&KeyRef::from(&1)));
        assert_eq!(2, store.store.keys().await.len());
        assert_eq!(2, store.index.borrow().len());
        assert_key_is_most_recent(&store, 0);
    }

    #[tokio::test]
    async fn usage_order_always_shifts_one_right() {
        let mut store = lru(5).await;
        store.put(0, 1).await.unwrap();
        store.put(1, 1).await.unwrap();
        store.put(2, 1).await.unwrap();
        store.put(3, 1).await.unwrap();
        store.put(4, 1).await.unwrap();

        validate_usage_order(vec![4, 3, 2, 1, 0], &store);

        store.get(&2).await;
        validate_usage_order(vec![2, 4, 3, 1, 0], &store);

        store.get(&1).await;
        validate_usage_order(vec![1, 2, 4, 3, 0], &store);

        store.get(&2).await;
        validate_usage_order(vec![2, 1, 4, 3, 0], &store);

        store.get(&0).await;
        validate_usage_order(vec![0, 2, 1, 4, 3], &store);
    }

    fn validate_usage_order(
        vec: Vec<u32>,
        store: &LruReplacement<u32, u32, MemoryStore<u32, u32>>,
    ) {
        unsafe {
            let mut ptr = (*store.head).next;

            for key in &vec {
                assert_eq!(*key, *(*ptr).key.assume_init_ref());
                ptr = (*ptr).next;
            }
        }
    }

    #[tokio::test]
    async fn delete_removes_from_index_and_propagates() {
        let mut store = lru(1).await;
        store.put(0, 1).await.unwrap();
        assert!(store.store.contains(&0).await);

        assert_eq!(None, store.delete(&1).await.unwrap());
        assert_eq!(Some(0), store.delete(&0).await.unwrap());

        assert_eq!(None, store.delete(&0).await.unwrap());
    }

    #[tokio::test]
    async fn flush_no_index_and_propagates() {
        let mut store = lru(3).await;
        // Confirm flush on empty store causes no issues
        assert_eq!(0, store.flush().await.count());

        store.put(0, 1).await.unwrap();
        store.put(1, 1).await.unwrap();
        store.put(2, 1).await.unwrap();

        let deleted_keys: BTreeSet<u32> = store.flush().await.map(|x| x.unwrap()).collect();
        assert_equal(BTreeSet::from_iter(vec![0, 1, 2]), deleted_keys);
        assert_eq!(0, store.index.borrow().len());
        assert_eq!(0, store.store.keys().await.len());
    }

    #[tokio::test]
    async fn delete_fails_no_index_change() {
        let mut mock = MockStore::new();
        mock.expect_keys().returning(|| vec![].into_iter());
        mock.expect_put().once().returning(|_, _| Ok(()));
        mock.expect_delete().once().returning(|_| {
            Err(Box::new(std::io::Error::new(
                ErrorKind::Interrupted,
                "stub",
            )))
        });

        let mut store =
            LruReplacement::new(NonZeroUsize::new(1).unwrap(), MockStoreWrapper::new(mock))
                .await
                .unwrap();
        assert!(store.index.borrow().is_empty());

        store.put(0, 1).await.unwrap();
        assert!(!store.index.borrow().is_empty());

        store.delete(&0).await.unwrap_err();
        assert!(!store.index.borrow().is_empty());
    }

    const KEY_HACK_TABLE: [&i32; 5] = [&0, &1, &2, &3, &4];

    #[tokio::test]
    #[test_case(vec![false]; "single_failure")]
    #[test_case(vec![true, false]; "first_fails")]
    #[test_case(vec![false, true]; "last_fails")]
    #[test_case(vec![true, false, false, false, true]; "several_fail")]
    #[test_case(vec![true, true, false, false]; "alternate_several_fail")]
    async fn flush_partially_fails_partial_index_change(results: Vec<bool>) {
        let enumerated_keys = results.iter().enumerate();
        let all_keys = enumerated_keys.clone().map(|(i, _)| i).collect_vec();
        let expected_post_flush_index = enumerated_keys
            .filter(|x| !*x.1)
            .map(|x| x.0 as i32)
            .sorted()
            .collect_vec();

        let mut mock = MockStore::new();
        mock.expect_keys().returning(move || {
            all_keys
                .iter()
                .map(|k| KEY_HACK_TABLE[*k])
                .collect_vec()
                .into_iter()
        });

        mock.expect_flush().returning(move || {
            results
                .iter()
                .enumerate()
                .map(|(key, is_ok)| {
                    if *is_ok {
                        Ok(key as i32)
                    } else {
                        let error: CacheBrownsResult<i32> =
                            Err(Box::new(std::io::Error::other("")));
                        error
                    }
                })
                .collect_vec()
                .into_iter()
        });

        let mut lru =
            LruReplacement::new(NonZeroUsize::new(10).unwrap(), MockStoreWrapper::new(mock))
                .await
                .unwrap();
        lru.flush().await;

        let results = expected_post_flush_index.iter().zip_eq(
            lru.index
                .borrow()
                .keys()
                .map(|k| unsafe { *k.key })
                .sorted(),
        );

        println!("{:?}", results);

        for result in results {
            assert_eq!(*result.0, result.1);
        }
    }

    #[tokio::test]
    async fn new_rejects_oversized_store_without_deleting_entries() {
        let mut inner = MockStore::new();
        inner
            .expect_keys()
            .once()
            .returning(|| vec![&1, &2, &3].into_iter());
        let result =
            LruReplacement::new(NonZeroUsize::new(2).unwrap(), MockStoreWrapper::new(inner)).await;
        let error = result.err().expect("oversized store must be rejected");
        assert_eq!(
            error.to_string(),
            "Store contains 3 entries, exceeding capacity 2"
        );
    }

    #[test_case(0)]
    #[test_case(1)]
    #[test_case(2)]
    #[tokio::test]
    async fn new_accepts_stores_at_or_below_capacity(count: usize) {
        let mut inner = MockStore::new();
        inner.expect_keys().once().returning(move || {
            vec![&1, &2]
                .into_iter()
                .take(count)
                .collect::<Vec<_>>()
                .into_iter()
        });
        let store =
            LruReplacement::new(NonZeroUsize::new(2).unwrap(), MockStoreWrapper::new(inner))
                .await
                .unwrap();
        let mut keys = store.keys().await.collect::<Vec<_>>();
        keys.sort();
        assert_eq!(keys, vec![1, 2][..count]);
    }

    #[tokio::test]
    async fn store_has_initial_data_index_build() {
        let mut store = MemoryStore::new();
        store.put(0, 1).await.unwrap();
        store.put(1, 1).await.unwrap();
        store.put(2, 1).await.unwrap();

        let store = LruReplacement::new(NonZeroUsize::new(3).unwrap(), store)
            .await
            .unwrap();

        // Order isn't guaranteed, so just check values
        assert!(store.contains(&0).await);
        assert!(store.contains(&1).await);
        assert!(store.contains(&2).await);
        assert_eq!(3, store.index.borrow().len());
    }

    #[tokio::test]
    async fn store_has_too_much_initial_data_records_purged_valid_index() {
        let mut store = MemoryStore::new();
        store.put(1, 1).await.unwrap();
        store.put(2, 1).await.unwrap();
        store.put(4, 1).await.unwrap();

        let store = LruReplacement::new_trimming(NonZeroUsize::new(2).unwrap(), store)
            .await
            .unwrap();

        // Order isn't guaranteed, so just check that exactly one was deleted.
        let index_sum: i32 = store.index.borrow().keys().map(|k| unsafe { *k.key }).sum();
        let store_sum: i32 = store.store.keys().await.sum();
        assert!(index_sum == 3 || index_sum == 6 || index_sum == 5);

        // We picked powers of 2, so checking sum rather than all values is sufficient for equality.
        assert_eq!(store_sum, index_sum);
        assert_eq!(2, store.index.borrow().len());
        assert_eq!(2, store.store.keys().await.len());
    }

    #[tokio::test]
    async fn store_has_too_much_initial_data_purge_fails() {
        let mut inner = MockStore::new();
        inner
            .expect_keys()
            .once()
            .returning(|| vec![&1, &2, &3].into_iter());
        let mut sequence = mockall::Sequence::new();
        inner
            .expect_delete()
            .withf(|k| *k == 1)
            .once()
            .in_sequence(&mut sequence)
            .returning(|_| Ok(Some(1)));
        inner
            .expect_delete()
            .withf(|k| *k == 2)
            .once()
            .in_sequence(&mut sequence)
            .returning(|_| Err(Box::new(std::io::Error::other("delete"))));
        assert!(
            LruReplacement::new_trimming(
                NonZeroUsize::new(1).unwrap(),
                MockStoreWrapper::new(inner)
            )
            .await
            .is_err()
        );
    }

    #[tokio::test]
    async fn should_fail() {
        let mut store = lru(10).await;
        store.put(1, 1).await.unwrap();
        store.put(2, 1).await.unwrap();
        store.put(3, 1).await.unwrap();
        let store = std::sync::Arc::new(tokio::sync::Mutex::new(store));

        let store_copy = store.clone();

        tokio::task::spawn(async move {
            store_copy.lock().await.get(&2).await;
            store_copy.lock().await.get(&3).await;
        });

        for _i in 1..100000 {
            store.lock().await.get(&1).await;
            store.lock().await.get(&2).await;
        }
    }

    #[tokio::test]
    async fn contains_and_keys_match_underlying_store() {
        let mut store = lru(5).await;
        let underlying_store = unsafe { &(*ptr::from_ref(&store.store)) };

        store.put(0, 0).await.unwrap();
        assert_keys_and_contains_match(underlying_store, &store).await;

        store.put(1, 1).await.unwrap();
        assert_keys_and_contains_match(underlying_store, &store).await;

        store.put(1, 2).await.unwrap();
        assert_keys_and_contains_match(underlying_store, &store).await;

        store.put(2, 2).await.unwrap();
        assert_keys_and_contains_match(underlying_store, &store).await;

        store.put(3, 2).await.unwrap();
        assert_keys_and_contains_match(underlying_store, &store).await;

        store.put(4, 2).await.unwrap();
        assert_keys_and_contains_match(underlying_store, &store).await;

        store.put(4, 2).await.unwrap();
        assert_keys_and_contains_match(underlying_store, &store).await;

        store.put(4, 2).await.unwrap();
        assert_keys_and_contains_match(underlying_store, &store).await;

        store.put(5, 2).await.unwrap();
        assert_keys_and_contains_match(underlying_store, &store).await;

        store.put(6, 2).await.unwrap();
        assert_keys_and_contains_match(underlying_store, &store).await;

        store.put(5, 2).await.unwrap();
        assert_keys_and_contains_match(underlying_store, &store).await;

        store.delete(&4).await.unwrap();
        assert_keys_and_contains_match(underlying_store, &store).await;

        assert!(store.delete(&0).await.is_ok_and(|x| x.is_none()));
        assert_keys_and_contains_match(underlying_store, &store).await;
    }

    async fn assert_keys_and_contains_match<S, S2>(store: &S, store2: &S2)
    where
        S: Store<Key = u32>,
        S2: Store<Key = u32>,
    {
        for i in 0..7 {
            assert_eq!(store.contains(&i).await, store2.contains(&i).await);
        }

        assert_equal::<BTreeSet<u32>, BTreeSet<u32>>(
            BTreeSet::from_iter(store.keys().await),
            BTreeSet::from_iter(store2.keys().await),
        );
    }

    #[tokio::test]
    async fn put_exits_when_underlying_store_fails() {
        let mut store =
            LruReplacement::new(NonZeroUsize::new(1).unwrap(), FailingMemoryStore::new())
                .await
                .unwrap();
        assert!(store.put(1, 1).await.is_ok());
        assert!(store.put(2, 1).await.is_err());

        assert!(store.contains(&1).await);
        assert!(!store.contains(&2).await);
    }

    #[tokio::test]
    async fn failed_admission_does_not_create_a_ghost_key() {
        let mut inner = MockStore::new();
        inner.expect_keys().returning(|| vec![].into_iter());
        inner
            .expect_put()
            .once()
            .returning(|_, _| Err(Box::new(std::io::Error::other("write failed"))));
        let mut store =
            LruReplacement::new(NonZeroUsize::new(2).unwrap(), MockStoreWrapper::new(inner))
                .await
                .unwrap();

        assert!(store.put(1, 10).await.is_err());
        assert!(!store.contains(&1).await);
        assert_eq!(store.keys().await.count(), 0);
    }

    #[tokio::test]
    async fn failed_overwrite_preserves_eviction_order() {
        let mut inner = MockStore::new();
        inner.expect_keys().returning(|| vec![&1, &2].into_iter());
        inner
            .expect_put()
            .withf(|key, _| *key == 1)
            .once()
            .returning(|_, _| Err(Box::new(std::io::Error::other("overwrite failed"))));
        inner
            .expect_put()
            .withf(|key, _| *key == 3)
            .once()
            .returning(|_, _| Ok(()));
        inner
            .expect_delete()
            .withf(|key| *key == 1)
            .once()
            .returning(|_| Ok(Some(1)));
        let mut store =
            LruReplacement::new(NonZeroUsize::new(2).unwrap(), MockStoreWrapper::new(inner))
                .await
                .unwrap();

        assert!(store.put(1, 11).await.is_err());
        store.put(3, 30).await.unwrap();
        assert!(!store.contains(&1).await);
        assert!(store.contains(&2).await);
        assert!(store.contains(&3).await);
    }

    #[tokio::test]
    async fn failed_write_after_eviction_keeps_only_committed_effects() {
        let mut inner = MockStore::new();
        inner.expect_keys().returning(|| vec![&1].into_iter());
        inner.expect_delete().once().returning(|_| Ok(Some(1)));
        inner
            .expect_put()
            .once()
            .returning(|_, _| Err(Box::new(std::io::Error::other("write failed"))));
        let mut store =
            LruReplacement::new(NonZeroUsize::new(1).unwrap(), MockStoreWrapper::new(inner))
                .await
                .unwrap();

        assert!(store.put(2, 20).await.is_err());
        assert!(!store.contains(&1).await);
        assert!(!store.contains(&2).await);
        assert_eq!(store.keys().await.count(), 0);
    }

    struct FailingMemoryStore {
        vec: Vec<u32>,
    }

    impl FailingMemoryStore {
        fn new() -> Self {
            Self { vec: vec![] }
        }
    }

    impl Store for FailingMemoryStore {
        type Key = u32;
        type Value = u32;
        type KeyIterator = vec::IntoIter<u32>;
        type FlushResultIterator = vec::IntoIter<CacheBrownsResult<u32>>;

        async fn get<Q: Borrow<Self::Key> + Sync>(&self, _key: &Q) -> Option<Self::Value> {
            unimplemented!()
        }

        async fn poke<Q: Borrow<Self::Key> + Sync>(&self, _key: &Q) {
            unimplemented!()
        }

        async fn peek<Q: Borrow<Self::Key> + Sync>(&self, _key: &Q) -> Option<Self::Value> {
            unimplemented!()
        }

        async fn put(&mut self, _key: Self::Key, _value: Self::Value) -> CacheBrownsResult<()> {
            Ok(())
        }

        async fn update(&mut self, _key: Self::Key, _value: Self::Value) -> CacheBrownsResult<()> {
            unimplemented!()
        }

        async fn delete<Q: Borrow<Self::Key> + Sync>(
            &mut self,
            _key: &Q,
        ) -> CacheBrownsResult<Option<Self::Key>> {
            Err(Box::new(std::io::Error::other("stub")))
        }

        async fn take<Q: Borrow<Self::Key> + Sync>(
            &mut self,
            _key: &Q,
        ) -> CacheBrownsResult<Option<(Self::Key, Self::Value)>> {
            unimplemented!()
        }

        async fn flush(&mut self) -> Self::FlushResultIterator {
            unimplemented!()
        }

        async fn keys(&self) -> Self::KeyIterator {
            self.vec.iter().cloned().collect_vec().into_iter()
        }

        async fn contains<Q: Borrow<Self::Key> + Sync>(&self, _key: &Q) -> bool {
            unimplemented!()
        }
    }
}
