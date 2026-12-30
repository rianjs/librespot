use std::{collections::HashMap, io::Write, time::Duration};

use byteorder::{BigEndian, ByteOrder, WriteBytesExt};
use bytes::Bytes;
use thiserror::Error;
use tokio::sync::oneshot;

use crate::{Error, FileId, SpotifyId, packet::PacketType, util::SeqGenerator};

#[derive(Debug, Hash, PartialEq, Eq, Copy, Clone)]
pub struct AudioKey(pub [u8; 16]);

#[derive(Clone, Debug, Error)]
pub enum AudioKeyError {
    #[error("audio key error")]
    AesKey,
    #[error("other end of channel disconnected")]
    Channel,
    #[error("unexpected packet type {0}")]
    Packet(u8),
    #[error("sequence {0} not pending")]
    Sequence(u32),
    #[error("audio key response timeout")]
    Timeout,
}

impl From<AudioKeyError> for Error {
    fn from(err: AudioKeyError) -> Self {
        match err {
            AudioKeyError::AesKey => Error::unavailable(err),
            AudioKeyError::Channel => Error::aborted(err),
            AudioKeyError::Sequence(_) => Error::aborted(err),
            AudioKeyError::Packet(_) => Error::unimplemented(err),
            AudioKeyError::Timeout => Error::aborted(err),
        }
    }
}

component! {
    AudioKeyManager : AudioKeyManagerInner {
        sequence: SeqGenerator<u32> = SeqGenerator::new(0),
        pending: HashMap<u32, oneshot::Sender<Result<AudioKey, Error>>> = HashMap::new(),
    }
}

// Dispatch consumes the registration on a normal reply. Otherwise the
// request future owns cleanup, including cancellation at the await point.
struct PendingKey<'a> {
    manager: &'a AudioKeyManager,
    seq: u32,
    armed: bool,
}

impl Drop for PendingKey<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.manager.lock(|inner| inner.pending.remove(&self.seq));
        }
    }
}

impl AudioKeyManager {
    pub(crate) fn dispatch(&self, cmd: PacketType, mut data: Bytes) -> Result<(), Error> {
        let seq = BigEndian::read_u32(data.split_to(4).as_ref());

        let Some(sender) = self.lock(|inner| inner.pending.remove(&seq)) else {
            // An already sent request can still receive a reply after cancellation.
            trace!("Ignoring audio key reply without a waiter for sequence {seq}");
            return Ok(());
        };

        let result = match cmd {
            PacketType::AesKey => {
                let mut key = [0u8; 16];
                key.copy_from_slice(data.as_ref());
                Ok(AudioKey(key))
            }
            PacketType::AesKeyError => {
                error!(
                    "error audio key {:x} {:x}",
                    data.as_ref()[0],
                    data.as_ref()[1]
                );
                Err(AudioKeyError::AesKey.into())
            }
            _ => {
                trace!("Did not expect {cmd:?} AES key packet with data {data:#?}");
                return Err(AudioKeyError::Packet(cmd as u8).into());
            }
        };

        // Cancellation may race with delivery after we release the map lock.
        let _ = sender.send(result);
        Ok(())
    }

    pub async fn request(&self, track: SpotifyId, file: FileId) -> Result<AudioKey, Error> {
        // Subscribers share the original packet's timeout. A later playback
        // after completion always sends its own request.
        let session = self.session();
        let manager = self.clone();
        session
            .requests()
            .audio_keys
            .run((track, file), move || async move {
                manager.request_once(track, file).await
            })
            .await
    }

    async fn request_once(&self, track: SpotifyId, file: FileId) -> Result<AudioKey, Error> {
        let (tx, rx) = oneshot::channel();

        let seq = self.lock(move |inner| {
            let seq = inner.sequence.get();
            inner.pending.insert(seq, tx);
            seq
        });

        let mut pending = PendingKey {
            manager: self,
            seq,
            armed: true,
        };
        self.send_key_request(seq, track, file)?;
        const KEY_RESPONSE_TIMEOUT: Duration = Duration::from_millis(1500);
        match tokio::time::timeout(KEY_RESPONSE_TIMEOUT, rx).await {
            Err(_) => {
                error!("Audio key response timeout");
                Err(AudioKeyError::Timeout.into())
            }
            Ok(k) => {
                pending.armed = false;
                k?
            }
        }
    }

    fn send_key_request(&self, seq: u32, track: SpotifyId, file: FileId) -> Result<(), Error> {
        let mut data: Vec<u8> = Vec::new();
        data.write_all(&file.0)?;
        data.write_all(&track.to_raw())?;
        data.write_u32::<BigEndian>(seq)?;
        data.write_u16::<BigEndian>(0x0000)?;

        self.session().send_packet(PacketType::RequestKey, data)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Session;
    use futures_util::FutureExt;

    #[tokio::test]
    async fn failed_send_does_not_retain_a_waiter() {
        let session = Session::new(Default::default(), None);
        let keys = session.audio_key();
        let track = SpotifyId::from_raw(&[0; 16]).unwrap();
        assert!(keys.request(track, FileId([0; 20])).await.is_err());
        assert!(keys.lock(|inner| inner.pending.is_empty()));
    }

    #[tokio::test]
    async fn a_subscriber_can_finish_the_request_without_caching_the_result() {
        let session = Session::new(Default::default(), None);
        let mut packets = session.capture_packets();
        let keys = session.audio_key();
        let track = SpotifyId { id: 1 };
        let file = FileId([0; 20]);
        let start = |track, file| {
            let mut req = Box::pin(keys.request(track, file));
            assert!(req.as_mut().now_or_never().is_none());
            req
        };
        let leader = start(track, file);
        let follower = start(track, file);
        let another = start(track, file);
        drop(leader);
        let (_, packet) = packets.try_recv().unwrap();
        assert!(packets.is_empty());
        let mut reply = packet[packet.len() - 6..packet.len() - 2].to_vec();
        reply.extend([1; 16]);
        keys.dispatch(PacketType::AesKey, reply.into()).unwrap();
        assert_eq!(follower.await.unwrap(), AudioKey([1; 16]));
        // The previous result may still be held by an unpolled subscriber.
        let fresh = start(track, file);
        let other_file = start(track, FileId([1; 20]));
        let other_track = start(SpotifyId { id: 2 }, file);
        assert_eq!(packets.len(), 3);
        assert_eq!(another.await.unwrap(), AudioKey([1; 16]));
        drop((fresh, other_file, other_track));
        assert!(keys.lock(|inner| inner.pending.is_empty()));
    }

    #[tokio::test]
    async fn every_subscriber_can_identify_a_refusal_and_retry_fresh() {
        let session = Session::new(Default::default(), None);
        let mut packets = session.capture_packets();
        let keys = session.audio_key();
        let start = || {
            let mut request = Box::pin(keys.request(SpotifyId { id: 1 }, FileId([1; 20])));
            assert!(request.as_mut().now_or_never().is_none());
            request
        };
        let first = start();
        let second = start();
        let (_, packet) = packets.try_recv().unwrap();
        assert!(packets.is_empty());
        let mut reply = packet[packet.len() - 6..packet.len() - 2].to_vec();
        reply.extend([0, 1]);
        keys.dispatch(PacketType::AesKeyError, reply.into())
            .unwrap();
        for request in [first, second] {
            let err = request.await.unwrap_err();
            assert!(matches!(
                err.error.downcast_ref::<AudioKeyError>(),
                Some(AudioKeyError::AesKey)
            ));
        }
        let _fresh = start();
        assert_eq!(packets.len(), 1);
    }

    #[tokio::test]
    async fn concurrent_loader_threads_share_one_packet() {
        let session = Session::new(Default::default(), None);
        let mut packets = session.capture_packets();
        let keys = session.audio_key();
        let runtime = tokio::runtime::Handle::current();
        let start = std::sync::Barrier::new(8);
        let requests = std::thread::scope(|scope| {
            let workers: Vec<_> = (0..8)
                .map(|_| {
                    scope.spawn(|| {
                        let _entered = runtime.enter();
                        let mut request =
                            Box::pin(keys.request(SpotifyId { id: 7 }, FileId([1; 20])));
                        start.wait();
                        assert!(request.as_mut().now_or_never().is_none());
                        request
                    })
                })
                .collect();
            workers
                .into_iter()
                .map(|worker| worker.join().unwrap())
                .collect::<Vec<_>>()
        });
        let (_, packet) = packets.try_recv().unwrap();
        assert!(packets.is_empty());
        let mut reply = packet[packet.len() - 6..packet.len() - 2].to_vec();
        reply.extend([3; 16]);
        keys.dispatch(PacketType::AesKey, reply.into()).unwrap();
        for request in requests {
            assert_eq!(request.await.unwrap(), AudioKey([3; 16]));
        }
    }

    #[tokio::test]
    async fn late_replies_cannot_complete_a_replacement_request() {
        let session = Session::new(Default::default(), None);
        let mut packets = session.capture_packets();
        let keys = session.audio_key();
        let track = SpotifyId::from_raw(&[0; 16]).unwrap();
        let start = |packets: &mut tokio::sync::mpsc::UnboundedReceiver<(u8, Vec<u8>)>| {
            let mut req = Box::pin(keys.request(track, FileId([0; 20])));
            assert!(req.as_mut().now_or_never().is_none());
            let (_, packet) = packets.try_recv().unwrap();
            let mut reply = packet[packet.len() - 6..packet.len() - 2].to_vec();
            reply.extend([0; 16]);
            (req, Bytes::from(reply))
        };
        let (abandoned, late) = start(&mut packets);
        let mut follower = Box::pin(keys.request(track, FileId([0; 20])));
        assert!(follower.as_mut().now_or_never().is_none());
        assert!(packets.is_empty());
        drop(abandoned);
        assert_eq!(keys.lock(|inner| inner.pending.len()), 1);
        drop(follower);
        assert!(keys.lock(|inner| inner.pending.is_empty()));
        let (mut live, reply) = start(&mut packets);
        assert_eq!(keys.lock(|inner| inner.pending.len()), 1);
        keys.dispatch(PacketType::AesKey, late.clone()).unwrap();
        keys.dispatch(PacketType::AesKeyError, late).unwrap();
        assert!(live.as_mut().now_or_never().is_none());
        keys.dispatch(PacketType::AesKey, reply).unwrap();
        assert_eq!(live.await.unwrap(), AudioKey([0; 16]));
        assert!(keys.lock(|inner| inner.pending.is_empty()));
    }
}
