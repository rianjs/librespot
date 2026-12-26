use std::{collections::HashMap, io::Write, time::Duration};

use byteorder::{BigEndian, ByteOrder, WriteBytesExt};
use bytes::Bytes;
use thiserror::Error;
use tokio::sync::oneshot;

use crate::{Error, FileId, SpotifyId, packet::PacketType, util::SeqGenerator};

#[derive(Debug, Hash, PartialEq, Eq, Copy, Clone)]
pub struct AudioKey(pub [u8; 16]);

#[derive(Debug, Error)]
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
    async fn late_replies_cannot_complete_a_replacement_request() {
        let session = Session::new(Default::default(), None);
        let mut packets = session.capture_packets();
        let keys = session.audio_key();
        let track = SpotifyId::from_raw(&[0; 16]).unwrap();
        let mut start = || {
            let mut req = Box::pin(keys.request(track, FileId([0; 20])));
            assert!(req.as_mut().now_or_never().is_none());
            let (_, packet) = packets.try_recv().unwrap();
            let mut reply = packet[packet.len() - 6..packet.len() - 2].to_vec();
            reply.extend([0; 16]);
            (req, Bytes::from(reply))
        };
        let (abandoned, late) = start();
        let (mut live, reply) = start();
        drop(abandoned);
        assert_eq!(keys.lock(|inner| inner.pending.len()), 1);
        keys.dispatch(PacketType::AesKey, late.clone()).unwrap();
        keys.dispatch(PacketType::AesKeyError, late).unwrap();
        assert!(live.as_mut().now_or_never().is_none());
        keys.dispatch(PacketType::AesKey, reply).unwrap();
        assert_eq!(live.await.unwrap(), AudioKey([0; 16]));
        assert!(keys.lock(|inner| inner.pending.is_empty()));
    }
}
