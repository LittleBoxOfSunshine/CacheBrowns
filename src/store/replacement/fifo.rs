//! First-in, first-out replacement.

/// A capacity-limited [`Store`](crate::store::Store) that evicts the oldest insertion.
///
/// Reads (`get`, `peek`, and `poke`), overwrites, and updates do not change insertion
/// order. Deleting and reinserting a key makes it newest. Read side effects are
/// still forwarded to the wrapped store.
///
/// Insertion metadata is volatile. Construction tracks existing keys in the wrapped
/// store's iteration order; historical insertion times are not recovered from
/// persistent stores. `Self::new` rejects oversized stores. `Self::new_trimming`
/// explicitly opts into deleting excess entries from the start of that order.
///
/// Both constructors take `(capacity: NonZeroUsize, store: S)` and are asynchronous.
/// `new` reports the entry count and capacity on rejection without deleting entries.
/// If `new_trimming` fails during deletion, previously deleted entries remain absent.
/// On either constructor's failure, the owned store is dropped; its destructor's
/// behavior still applies.
///
/// Eviction happens before insertion. If eviction fails, insertion is not attempted.
/// If insertion then fails, a successfully evicted entry remains absent. Metadata
/// changes only after successful writes/removals; errors are propagated without
/// retrying. The wrapped store must not mutate on a failed operation.
///
/// Membership checks and explicit removals take linear time in capacity; eviction
/// and appending insertion metadata take constant and amortized constant time,
/// respectively. No read-side locking is needed.
pub type FifoReplacement<Key, Value, S> =
    super::insertion_order::InsertionOrder<Key, Value, S, false>;

#[cfg(test)]
mod tests {
    use std::{io::Error, num::NonZeroUsize};

    use super::FifoReplacement;
    use crate::store::{
        Store,
        memory::MemoryStore,
        test_helpers::{MockStore, MockStoreWrapper},
    };

    fn capacity(n: usize) -> NonZeroUsize {
        NonZeroUsize::new(n).unwrap()
    }

    #[tokio::test]
    async fn new_rejects_oversized_store_without_deleting_entries() {
        let mut inner = MockStore::new();
        inner
            .expect_keys()
            .once()
            .returning(|| vec![&1, &2, &3].into_iter());
        let result = FifoReplacement::new(capacity(2), MockStoreWrapper::new(inner)).await;
        let error = result.err().expect("oversized store must be rejected");
        assert_eq!(
            error.to_string(),
            "Store contains 3 entries, exceeding capacity 2"
        );
    }

    #[test_case::test_case(0)]
    #[test_case::test_case(1)]
    #[test_case::test_case(2)]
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
        let store = FifoReplacement::new(capacity(2), MockStoreWrapper::new(inner))
            .await
            .unwrap();
        assert_eq!(store.keys().await.collect::<Vec<_>>(), vec![1, 2][..count]);
    }

    #[tokio::test]
    async fn reads_overwrites_and_updates_preserve_insertion_order() {
        let mut store = FifoReplacement::new(capacity(2), MemoryStore::new())
            .await
            .unwrap();
        store.put(1, 10).await.unwrap();
        store.put(2, 20).await.unwrap();
        assert_eq!(store.get(&1).await, Some(10));
        assert_eq!(store.peek(&1).await, Some(10));
        store.poke(&1).await;
        store.poke(&99).await;
        assert_eq!(store.get(&99).await, None);
        store.put(1, 11).await.unwrap();
        store.update(1, 12).await.unwrap();
        store.update(99, 99).await.unwrap();
        assert_eq!(store.peek(&1).await, Some(12));
        assert_eq!(store.keys().await.collect::<Vec<_>>(), vec![1, 2]);
        store.put(3, 30).await.unwrap();
        assert!(!store.contains(&1).await);
        assert_eq!(store.get(&2).await, Some(20));
        assert_eq!(store.get(&3).await, Some(30));
    }

    #[tokio::test]
    async fn deletion_take_reinsertion_and_flush() {
        let mut store = FifoReplacement::new(capacity(2), MemoryStore::new())
            .await
            .unwrap();
        store.put(1, 10).await.unwrap();
        store.put(2, 20).await.unwrap();
        assert_eq!(store.delete(&1).await.unwrap(), Some(1));
        assert_eq!(store.delete(&1).await.unwrap(), None);
        store.put(1, 11).await.unwrap();
        store.put(3, 30).await.unwrap();
        assert!(!store.contains(&2).await);
        assert_eq!(store.take(&1).await.unwrap(), Some((1, 11)));
        assert_eq!(store.take(&1).await.unwrap(), None);
        store.put(4, 40).await.unwrap();
        assert!(store.flush().await.all(|r| r.is_ok()));
        assert_eq!(store.keys().await.count(), 0);
        store.put(5, 50).await.unwrap();
        assert_eq!(store.get(&5).await, Some(50));
    }

    #[tokio::test]
    async fn capacity_one_evicts_previous_insertion() {
        let mut store = FifoReplacement::new(capacity(1), MemoryStore::new())
            .await
            .unwrap();
        for key in 0..4 {
            store.put(key, key).await.unwrap();
            assert_eq!(store.keys().await.collect::<Vec<_>>(), vec![key]);
        }
    }

    #[tokio::test]
    async fn populated_store_is_trimmed_in_iteration_order() {
        let mut inner = MockStore::new();
        inner
            .expect_keys()
            .once()
            .returning(|| vec![&1, &2, &3, &4].into_iter());
        let mut sequence = mockall::Sequence::new();
        for key in [1, 2] {
            inner
                .expect_delete()
                .withf(move |k| *k == key)
                .once()
                .in_sequence(&mut sequence)
                .returning(move |_| Ok(Some(key)));
        }
        let store = FifoReplacement::new_trimming(capacity(2), MockStoreWrapper::new(inner))
            .await
            .unwrap();
        assert_eq!(store.keys().await.collect::<Vec<_>>(), vec![3, 4]);
    }

    #[tokio::test]
    async fn initialization_propagates_eviction_failure_without_retry() {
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
            .returning(|_| Err(Box::new(Error::other("delete"))));
        assert!(
            FifoReplacement::new_trimming(capacity(1), MockStoreWrapper::new(inner))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn reads_are_forwarded_to_matching_inner_operations() {
        let mut inner = MockStore::new();
        inner
            .expect_keys()
            .once()
            .returning(|| vec![&1].into_iter());
        inner
            .expect_get()
            .withf(|k| *k == 1)
            .once()
            .returning(|_| Some(10));
        inner
            .expect_peek()
            .withf(|k| *k == 1)
            .once()
            .returning(|_| Some(11));
        inner
            .expect_poke()
            .withf(|k| *k == 1)
            .once()
            .return_const(());
        let store = FifoReplacement::new(capacity(2), MockStoreWrapper::new(inner))
            .await
            .unwrap();
        assert_eq!(store.get(&1).await, Some(10));
        assert_eq!(store.peek(&1).await, Some(11));
        store.poke(&1).await;
        assert_eq!(store.keys().await.collect::<Vec<_>>(), vec![1]);
    }

    #[tokio::test]
    async fn failed_insert_and_overwrite_do_not_change_metadata() {
        let mut inner = MockStore::new();
        inner
            .expect_keys()
            .once()
            .returning(|| vec![&1].into_iter());
        inner
            .expect_put()
            .times(2)
            .returning(|_, _| Err(Box::new(Error::other("put"))));
        inner
            .expect_update()
            .once()
            .returning(|_, _| Err(Box::new(Error::other("update"))));
        let mut store = FifoReplacement::new(capacity(2), MockStoreWrapper::new(inner))
            .await
            .unwrap();
        assert!(store.put(2, 20).await.is_err());
        assert!(store.put(1, 11).await.is_err());
        assert!(store.update(1, 12).await.is_err());
        assert_eq!(store.keys().await.collect::<Vec<_>>(), vec![1]);
        assert!(!store.contains(&2).await);
    }

    #[tokio::test]
    async fn failed_eviction_aborts_insert_and_preserves_victim() {
        let mut inner = MockStore::new();
        inner
            .expect_keys()
            .once()
            .returning(|| vec![&1].into_iter());
        inner
            .expect_delete()
            .withf(|k| *k == 1)
            .once()
            .returning(|_| Err(Box::new(Error::other("delete"))));
        let mut store = FifoReplacement::new(capacity(1), MockStoreWrapper::new(inner))
            .await
            .unwrap();
        assert!(store.put(2, 20).await.is_err());
        assert_eq!(store.keys().await.collect::<Vec<_>>(), vec![1]);
    }

    #[tokio::test]
    async fn failed_insert_after_eviction_leaves_no_phantom_entries() {
        let mut inner = MockStore::new();
        inner
            .expect_keys()
            .once()
            .returning(|| vec![&1].into_iter());
        inner
            .expect_delete()
            .withf(|k| *k == 1)
            .once()
            .returning(|_| Ok(Some(1)));
        inner
            .expect_put()
            .withf(|k, _| *k == 2)
            .once()
            .returning(|_, _| Err(Box::new(Error::other("put"))));
        let mut store = FifoReplacement::new(capacity(1), MockStoreWrapper::new(inner))
            .await
            .unwrap();
        assert!(store.put(2, 20).await.is_err());
        assert_eq!(store.keys().await.count(), 0);
    }

    #[tokio::test]
    async fn failed_removals_preserve_tracking_and_partial_flush_keeps_failures() {
        let mut inner = MockStore::new();
        inner
            .expect_keys()
            .once()
            .returning(|| vec![&1, &2, &3].into_iter());
        inner
            .expect_delete()
            .once()
            .returning(|_| Err(Box::new(Error::other("delete"))));
        inner
            .expect_take()
            .once()
            .returning(|_| Err(Box::new(Error::other("take"))));
        inner.expect_flush().once().returning(|| {
            vec![
                Ok(1),
                Err(Box::new(Error::other("flush")) as Box<dyn std::error::Error + Send + Sync>),
                Ok(3),
            ]
            .into_iter()
        });
        inner
            .expect_delete()
            .withf(|k| *k == 2)
            .once()
            .returning(|_| Ok(Some(2)));
        inner
            .expect_put()
            .withf(|k, _| *k == 4)
            .once()
            .returning(|_, _| Ok(()));
        let mut store = FifoReplacement::new(capacity(3), MockStoreWrapper::new(inner))
            .await
            .unwrap();
        assert!(store.delete(&1).await.is_err());
        assert!(store.take(&2).await.is_err());
        assert_eq!(store.keys().await.collect::<Vec<_>>(), vec![1, 2, 3]);
        let results: Vec<_> = store.flush().await.collect();
        assert_eq!(results.len(), 3);
        assert!(results[0].is_ok() && results[1].is_err() && results[2].is_ok());
        assert_eq!(store.keys().await.collect::<Vec<_>>(), vec![2]);
        assert_eq!(store.delete(&2).await.unwrap(), Some(2));
        store.put(4, 40).await.unwrap();
        assert_eq!(store.keys().await.collect::<Vec<_>>(), vec![4]);
    }

    #[tokio::test]
    async fn successful_missing_removals_clear_stale_metadata() {
        let mut inner = MockStore::new();
        inner
            .expect_keys()
            .once()
            .returning(|| vec![&1, &2].into_iter());
        inner
            .expect_delete()
            .withf(|k| *k == 1)
            .once()
            .returning(|_| Ok(None));
        inner
            .expect_take()
            .withf(|k| *k == 2)
            .once()
            .returning(|_| Ok(None));
        let mut store = FifoReplacement::new(capacity(2), MockStoreWrapper::new(inner))
            .await
            .unwrap();
        assert_eq!(store.delete(&1).await.unwrap(), None);
        assert_eq!(store.take(&2).await.unwrap(), None);
        assert_eq!(store.keys().await.count(), 0);
    }
}
