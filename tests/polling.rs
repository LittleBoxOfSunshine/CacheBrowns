use std::{borrow::Borrow, collections::HashMap, time::Duration};

use cache_browns::{
    hydration::{CacheLookupSuccess, Hydrator, polling::PollingHydrator},
    source_of_record::SourceOfRecord,
    store::memory::MemoryStore,
};
use tokio::sync::{mpsc, oneshot};

struct Refresh {
    hint: i32,
    reply: oneshot::Sender<Option<i32>>,
}

struct ControlledSource(mpsc::UnboundedSender<Refresh>);

impl SourceOfRecord for ControlledSource {
    type Key = i32;
    type Value = i32;

    async fn retrieve<Q: Borrow<i32> + Sync>(&self, _key: &Q) -> Option<i32> {
        Some(10)
    }

    async fn retrieve_with_hint<Q: Borrow<i32> + Sync, V: Borrow<i32> + Sync>(
        &self,
        _key: &Q,
        value: &V,
    ) -> Option<i32> {
        let (reply, result) = oneshot::channel();
        self.0
            .send(Refresh {
                hint: *value.borrow(),
                reply,
            })
            .unwrap();
        result.await.unwrap()
    }

    async fn is_valid(&self, _key: &i32, _value: &i32) -> bool {
        true
    }
}

#[tokio::test]
async fn scheduled_passes_retry_failed_fetches_and_use_the_last_committed_hint() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let (requests, mut refreshes) = mpsc::unbounded_channel();
        let polling = PollingHydrator::new(
            ControlledSource(requests),
            MemoryStore::from(HashMap::from([(1, 10)])),
            Duration::ZERO,
        );

        let first = refreshes.recv().await.unwrap();
        assert_eq!(first.hint, 10);
        first.reply.send(None).unwrap();

        let retry = refreshes.recv().await.unwrap();
        assert_eq!(retry.hint, 10);
        assert_eq!(polling.get(&1).await, Some(CacheLookupSuccess::Hit(10)));
        retry.reply.send(Some(11)).unwrap();

        let next = refreshes.recv().await.unwrap();
        assert_eq!(next.hint, 11);
        assert_eq!(polling.get(&1).await, Some(CacheLookupSuccess::Hit(11)));

        drop(polling);
        next.reply.send(None).unwrap();
        assert!(refreshes.recv().await.is_none());
    })
    .await
    .expect("scheduled polling did not complete");
}
