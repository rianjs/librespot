//! Session-local sharing of work in progress. No tasks or completed-value cache.
use std::{
    collections::HashMap,
    hash::Hash,
    sync::{Arc, Mutex},
};

use bytes::Bytes;
use futures_util::{
    FutureExt,
    future::{BoxFuture, WeakShared},
};

use crate::{
    Error, FileId, SpotifyId, SpotifyUri,
    audio_key::{AudioKey, AudioKeyError},
};

#[derive(Default)]
pub(crate) struct Requests {
    pub metadata: InFlight<(i32, SpotifyUri), Bytes>,
    pub audio_keys: InFlight<(SpotifyId, FileId), AudioKey>,
}

type Work<V> = BoxFuture<'static, Result<V, Arc<Error>>>;

struct Registry<K, V> {
    next: u64,
    active: HashMap<K, (u64, WeakShared<Work<V>>)>,
}

pub(crate) struct InFlight<K, V>(Arc<Mutex<Registry<K, V>>>);

impl<K, V> Default for InFlight<K, V> {
    fn default() -> Self {
        Self(Arc::new(Mutex::new(Registry {
            next: 0,
            active: HashMap::new(),
        })))
    }
}

// Lives inside the shared future. Dropping one caller leaves the other
// subscribers running. Dropping the last caller drops the transport future.
struct Registration<K: Eq + Hash, V> {
    registry: Arc<Mutex<Registry<K, V>>>,
    key: K,
    id: u64,
}

impl<K: Eq + Hash, V> Drop for Registration<K, V> {
    fn drop(&mut self) {
        let mut registry = self.registry.lock().expect("request registry poisoned");
        // The last reference can disappear just before another caller registers
        // a replacement. Never remove that newer generation.
        if registry
            .active
            .get(&self.key)
            .is_some_and(|(id, _)| *id == self.id)
        {
            registry.active.remove(&self.key);
        }
    }
}

impl<K, V> InFlight<K, V>
where
    K: Eq + Hash + Clone + Send + 'static,
    V: Clone + Send + Sync + 'static,
{
    // Keep the transport future out of each subscriber's async state. Only
    // the winning request constructs it, after releasing the registry lock.
    pub fn run<F>(
        &self,
        key: K,
        start: impl FnOnce() -> F + Send + 'static,
    ) -> impl Future<Output = Result<V, Error>> + Send + 'static
    where
        F: Future<Output = Result<V, Error>> + Send + 'static,
    {
        let request = {
            let mut registry = self.0.lock().expect("request registry poisoned");
            if let Some(existing) = registry
                .active
                .get(&key)
                .and_then(|(_, weak)| weak.upgrade())
            {
                existing
            } else {
                let id = registry.next;
                registry.next = id.wrapping_add(1);
                let registration = Registration {
                    registry: self.0.clone(),
                    key: key.clone(),
                    id,
                };
                let request = async move {
                    let _registration = registration;
                    start().await.map_err(Arc::new)
                }
                .boxed()
                .shared();
                registry
                    .active
                    .insert(key, (id, request.downgrade().expect("new request")));
                request
            }
        };
        // Only the shared handle needs to survive the await. Followers shed
        // their unused key and factory here, before returning to the caller.
        async move {
            request.await.map_err(|err| {
                Arc::try_unwrap(err).unwrap_or_else(|err| {
                    // All subscribers must be able to distinguish a refusal from a timeout.
                    if let Some(key_error) = err.error.downcast_ref::<AudioKeyError>() {
                        return Error::new(err.kind, key_error.clone());
                    }
                    Error::new(err.kind, err.error.to_string())
                })
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::oneshot;

    #[tokio::test]
    async fn only_the_last_cancellation_stops_the_work() {
        let requests = InFlight::<u8, u8>::default();
        let (tx, rx) = oneshot::channel();
        let mut first = Box::pin(requests.run(1, move || async move { Ok(rx.await?) }));
        assert!(first.as_mut().now_or_never().is_none());
        let mut second = Box::pin(requests.run(1, || -> std::future::Pending<_> {
            panic!("duplicate work")
        }));
        assert!(second.as_mut().now_or_never().is_none());
        drop(first);
        assert!(!tx.is_closed());
        drop(second);
        assert!(tx.is_closed());
        assert!(requests.0.lock().unwrap().active.is_empty());
        assert_eq!(requests.run(1, move || async { Ok(9) }).await.unwrap(), 9);
    }

    #[tokio::test]
    async fn a_slow_subscriber_does_not_cache_a_shared_failure() {
        let requests = InFlight::<u8, u8>::default();
        let (tx, rx) = oneshot::channel();
        let mut first = Box::pin(requests.run(1, move || async move {
            rx.await?;
            Err(Error::unavailable("offline"))
        }));
        assert!(first.as_mut().now_or_never().is_none());
        let mut second = Box::pin(requests.run(1, || -> std::future::Pending<_> {
            panic!("duplicate work")
        }));
        assert!(second.as_mut().now_or_never().is_none());
        tx.send(()).unwrap();
        let error = first.await.unwrap_err();
        assert_eq!(requests.run(1, move || async { Ok(2) }).await.unwrap(), 2);
        let other = second.await.unwrap_err();
        assert_eq!(error.kind, other.kind);
        assert_eq!(error.to_string(), other.to_string());
    }

    #[tokio::test]
    async fn old_cleanup_cannot_evict_a_replacement() {
        let requests = InFlight::<u8, u8>::default();
        let mut work = Box::pin(requests.run(1, std::future::pending));
        assert!(work.as_mut().now_or_never().is_none());
        drop(Registration {
            registry: requests.0.clone(),
            key: 1,
            id: u64::MAX,
        });
        assert_eq!(requests.0.lock().unwrap().active.len(), 1);
    }
}
