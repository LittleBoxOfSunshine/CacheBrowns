//! Last-in, first-out replacement.

/// A capacity-limited [`Store`](crate::store::Store) that evicts the newest resident
/// insertion before admitting a new key.
///
/// Reads (`get`, `peek`, and `poke`), overwrites, and updates do not change insertion
/// order. Deleting and reinserting a key makes it newest. Read side effects are
/// still forwarded to the wrapped store.
///
/// Construction tracks existing keys in the wrapped store's iteration order and
/// evicts from the end until capacity is met. This order is volatile; it does not
/// recover historical insertion times from persistent stores.
///
/// Eviction happens before insertion, so the incoming key is not its own victim.
/// If eviction fails, insertion is not attempted. If insertion then fails, a
/// successfully evicted entry remains absent. Metadata changes only after
/// successful writes/removals; errors are propagated without retrying. The wrapped
/// store must not mutate on a failed operation.
///
/// Membership checks and explicit removals take linear time in capacity; eviction
/// and appending insertion metadata take constant time. No read-side locking is needed.
pub type LifoReplacement<Key, Value, S> =
    super::insertion_order::InsertionOrder<Key, Value, S, true>;

#[cfg(test)]
mod tests {
    use std::{io::Error, num::NonZeroUsize};

    use super::LifoReplacement;
    use crate::store::{
        Store,
        memory::MemoryStore,
        test_helpers::{MockStore, MockStoreWrapper},
    };

    fn capacity(n: usize) -> NonZeroUsize {
        NonZeroUsize::new(n).unwrap()
    }

    #[tokio::test]
    async fn evicts_newest_resident_without_reordering_on_reads_or_updates() {
        let mut store = LifoReplacement::new(capacity(3), MemoryStore::new())
            .await
            .unwrap();
        for key in [1, 2, 3] {
            store.put(key, key * 10).await.unwrap();
        }
        assert_eq!(store.get(&1).await, Some(10));
        assert_eq!(store.peek(&2).await, Some(20));
        store.poke(&1).await;
        store.poke(&99).await;
        assert_eq!(store.get(&99).await, None);
        store.put(1, 11).await.unwrap();
        store.update(2, 22).await.unwrap();
        store.update(99, 99).await.unwrap();
        assert_eq!(store.get(&1).await, Some(11));
        assert_eq!(store.get(&2).await, Some(22));
        assert_eq!(store.keys().await.collect::<Vec<_>>(), vec![1, 2, 3]);
        store.put(4, 40).await.unwrap();
        assert_eq!(store.get(&3).await, None);
        assert_eq!(store.keys().await.collect::<Vec<_>>(), vec![1, 2, 4]);
        store.put(5, 50).await.unwrap();
        assert_eq!(store.get(&4).await, None);
        assert_eq!(store.keys().await.collect::<Vec<_>>(), vec![1, 2, 5]);
    }

    #[tokio::test]
    async fn reinserted_key_becomes_newest_and_take_and_flush_release_capacity() {
        let mut store = LifoReplacement::new(capacity(2), MemoryStore::new())
            .await
            .unwrap();
        store.put(1, 10).await.unwrap();
        store.put(2, 20).await.unwrap();
        assert_eq!(store.delete(&1).await.unwrap(), Some(1));
        assert_eq!(store.delete(&1).await.unwrap(), None);
        store.put(1, 11).await.unwrap();
        store.put(3, 30).await.unwrap();
        assert!(!store.contains(&1).await);
        assert_eq!(store.take(&2).await.unwrap(), Some((2, 20)));
        assert_eq!(store.take(&2).await.unwrap(), None);
        store.put(4, 40).await.unwrap();
        assert_eq!(store.keys().await.collect::<Vec<_>>(), vec![3, 4]);
        assert!(store.flush().await.all(|r| r.is_ok()));
        assert_eq!(store.keys().await.count(), 0);
        store.put(5, 50).await.unwrap();
        assert_eq!(store.get(&5).await, Some(50));
    }

    #[tokio::test]
    async fn capacity_one_retains_incoming_key() {
        let mut store = LifoReplacement::new(capacity(1), MemoryStore::new())
            .await
            .unwrap();
        for key in 0..4 {
            store.put(key, key).await.unwrap();
            assert_eq!(store.keys().await.collect::<Vec<_>>(), vec![key]);
        }
    }

    #[tokio::test]
    async fn initialization_trims_newest_keys_in_reverse_iteration_order() {
        let mut inner = MockStore::new();
        inner
            .expect_keys()
            .once()
            .returning(|| vec![&1, &2, &3, &4].into_iter());
        let mut sequence = mockall::Sequence::new();
        for key in [4, 3] {
            inner
                .expect_delete()
                .withf(move |k| *k == key)
                .once()
                .in_sequence(&mut sequence)
                .returning(move |_| Ok(Some(key)));
        }
        let store = LifoReplacement::new(capacity(2), MockStoreWrapper::new(inner))
            .await
            .unwrap();
        assert_eq!(store.keys().await.collect::<Vec<_>>(), vec![1, 2]);
    }

    #[tokio::test]
    async fn failed_newest_eviction_aborts_insert_and_preserves_order() {
        let mut inner = MockStore::new();
        inner
            .expect_keys()
            .once()
            .returning(|| vec![&1, &2].into_iter());
        inner
            .expect_delete()
            .withf(|k| *k == 2)
            .once()
            .returning(|_| Err(Box::new(Error::other("delete"))));
        let mut store = LifoReplacement::new(capacity(2), MockStoreWrapper::new(inner))
            .await
            .unwrap();
        assert!(store.put(3, 30).await.is_err());
        assert_eq!(store.keys().await.collect::<Vec<_>>(), vec![1, 2]);
    }

    #[tokio::test]
    async fn failed_write_after_newest_eviction_does_not_create_phantom_key() {
        let mut inner = MockStore::new();
        inner
            .expect_keys()
            .once()
            .returning(|| vec![&1, &2].into_iter());
        inner
            .expect_delete()
            .withf(|k| *k == 2)
            .once()
            .returning(|_| Ok(Some(2)));
        inner
            .expect_put()
            .withf(|k, _| *k == 3)
            .once()
            .returning(|_, _| Err(Box::new(Error::other("put"))));
        let mut store = LifoReplacement::new(capacity(2), MockStoreWrapper::new(inner))
            .await
            .unwrap();
        assert!(store.put(3, 30).await.is_err());
        assert_eq!(store.keys().await.collect::<Vec<_>>(), vec![1]);
    }

    #[tokio::test]
    async fn partial_flush_preserves_failed_entries_as_eviction_candidates() {
        let mut inner = MockStore::new();
        inner
            .expect_keys()
            .once()
            .returning(|| vec![&1, &2, &3].into_iter());
        inner.expect_flush().once().returning(|| {
            vec![
                Err(Box::new(Error::other("flush")) as Box<dyn std::error::Error + Send>),
                Ok(2),
                Err(Box::new(Error::other("flush")) as Box<dyn std::error::Error + Send>),
            ]
            .into_iter()
        });
        let mut sequence = mockall::Sequence::new();
        inner
            .expect_put()
            .withf(|k, _| *k == 4)
            .once()
            .in_sequence(&mut sequence)
            .returning(|_, _| Ok(()));
        inner
            .expect_delete()
            .withf(|k| *k == 4)
            .once()
            .in_sequence(&mut sequence)
            .returning(|_| Ok(Some(4)));
        inner
            .expect_put()
            .withf(|k, _| *k == 5)
            .once()
            .in_sequence(&mut sequence)
            .returning(|_, _| Ok(()));
        let mut store = LifoReplacement::new(capacity(3), MockStoreWrapper::new(inner))
            .await
            .unwrap();
        let results: Vec<_> = store.flush().await.collect();
        assert_eq!(results.len(), 3);
        assert!(results[0].is_err() && results[1].is_ok() && results[2].is_err());
        assert_eq!(store.keys().await.collect::<Vec<_>>(), vec![1, 3]);
        store.put(4, 40).await.unwrap();
        store.put(5, 50).await.unwrap();
        assert_eq!(store.keys().await.collect::<Vec<_>>(), vec![1, 3, 5]);
    }
}
