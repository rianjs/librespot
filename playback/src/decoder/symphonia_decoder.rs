use std::{
    io,
    sync::{Arc, Mutex},
    time::Duration,
};

use symphonia::core::{
    audio::{AudioBufferRef, SampleBuffer, Signal},
    codecs::{CODEC_TYPE_VORBIS, CodecParameters, Decoder, DecoderOptions},
    errors::Error,
    formats::{FormatOptions, SeekMode, SeekTo},
    io::{MediaSource, MediaSourceStream, MediaSourceStreamOptions},
    meta::{MetadataOptions, StandardTagKey, Value},
    probe::{Hint, ProbeResult},
    units::TimeBase,
};

use super::{AudioDecoder, AudioPacket, AudioPacketPosition, DecoderError, DecoderResult};

use crate::{NUM_CHANNELS, PAGES_PER_MS, SAMPLE_RATE, player::NormalisationData, symphonia_util};

// At most one idle codec per player. Readers and keys
// stay with their stream. Use the new reader for timing.
#[derive(Clone, Default)]
pub(crate) struct VorbisPool(Arc<Mutex<Option<Box<dyn Decoder>>>>);

impl VorbisPool {
    fn compatible(old: &CodecParameters, next: &CodecParameters) -> bool {
        // Compare the full Vorbis identification and setup headers.
        // Sample rate and channel count alone cannot identify codebooks.
        old.codec == CODEC_TYPE_VORBIS
            && next.codec == CODEC_TYPE_VORBIS
            && next
                .extra_data
                .as_ref()
                .is_some_and(|data| !data.is_empty())
            && old.extra_data == next.extra_data
            && old.sample_rate == next.sample_rate
            && old.channels == next.channels
    }

    fn take(&self, params: &CodecParameters) -> Option<Box<dyn Decoder>> {
        let mut codec = self.0.lock().ok()?.take()?;
        if !Self::compatible(codec.codec_params(), params) {
            return None;
        }
        codec.reset();
        Some(codec)
    }
}

// Ogg queues packets before it knows the stream bounds. A leading delay
// requires re-reading them to apply gapless trimming. Only trust a single
// Vorbis stream with known bounds and a zero origin.
fn can_start_from_probe(params: &CodecParameters, tracks: usize) -> bool {
    tracks == 1
        && params.codec == CODEC_TYPE_VORBIS
        && params.start_ts == 0
        && params.delay.unwrap_or(0) == 0
        && params.n_frames.is_some()
}

pub struct SymphoniaDecoder {
    probe_result: ProbeResult,
    decoder: Option<Box<dyn Decoder>>,
    pool: Option<VorbisPool>,
    buffered_start: bool,
    stream_timing: Option<(Option<TimeBase>, Option<u64>)>,
    sample_buffer: Option<SampleBuffer<f64>>,
    recycled: Vec<f64>,
}

#[derive(Default)]
pub(crate) struct LocalFileMetadata {
    pub name: Option<String>,
    pub language: Option<String>,
    pub album: Option<String>,
    pub artists: Option<String>,
    pub album_artists: Option<String>,
    pub number: Option<u32>,
    pub disc_number: Option<u32>,
}

impl Drop for SymphoniaDecoder {
    fn drop(&mut self) {
        if std::thread::panicking() {
            return;
        }
        if let Some(pool) = &self.pool {
            if let Ok(mut slot) = pool.0.try_lock() {
                if slot.is_none() {
                    *slot = self.decoder.take();
                }
            }
        }
    }
}

impl SymphoniaDecoder {
    pub fn new<R>(input: R, hint: Hint) -> DecoderResult<Self>
    where
        R: MediaSource + 'static,
    {
        Self::open(input, hint, None)
    }

    pub(crate) fn open<R: MediaSource + 'static>(
        input: R,
        hint: Hint,
        ogg_vorbis: Option<&VorbisPool>,
    ) -> DecoderResult<Self> {
        // Symphonia immediately grows the ring for Ogg to fit a 65,307-byte
        // page plus 32 KiB of read-ahead, rounded up to a power of two.
        // Size it once, independently of the CDN request size.
        let mss_opts = if ogg_vorbis.is_some() {
            MediaSourceStreamOptions {
                buffer_len: 128 * 1024,
            }
        } else {
            MediaSourceStreamOptions::default()
        };
        let mss = MediaSourceStream::new(Box::new(input), mss_opts);

        let format_opts = FormatOptions {
            enable_gapless: true,
            ..Default::default()
        };
        let metadata_opts: MetadataOptions = Default::default();

        let probe_result =
            symphonia::default::get_probe().format(&hint, mss, &format_opts, &metadata_opts)?;

        let format = &probe_result.format;

        let track = format.default_track().ok_or_else(|| {
            DecoderError::SymphoniaDecoder("Could not retrieve default track".into())
        })?;

        let params = &track.codec_params;
        let pool = ogg_vorbis.filter(|_| params.codec == CODEC_TYPE_VORBIS);
        let cached = pool.and_then(|slot| slot.take(params));
        // A reused codec still reports the first stream's duration.
        let stream_timing = cached.as_ref().map(|_| (params.time_base, params.n_frames));
        let decoder = match cached {
            Some(codec) => codec,
            None => symphonia::default::get_codecs().make(params, &DecoderOptions::default())?,
        };

        let rate = decoder.codec_params().sample_rate.ok_or_else(|| {
            DecoderError::SymphoniaDecoder("Could not retrieve sample rate".into())
        })?;

        // TODO: The official client supports local files with sample rates other than 44,100 kHz.
        // To play these accurately, we need to either resample the input audio, or introduce a way
        // to change the player's current sample rate (likely by closing and re-opening the sink
        // with new parameters).
        if rate != SAMPLE_RATE {
            return Err(DecoderError::SymphoniaDecoder(format!(
                "Unsupported sample rate: {rate}"
            )));
        }

        let channels = decoder.codec_params().channels.ok_or_else(|| {
            DecoderError::SymphoniaDecoder("Could not retrieve channel configuration".into())
        })?;
        if channels.count() != NUM_CHANNELS as usize {
            return Err(DecoderError::SymphoniaDecoder(format!(
                "Unsupported number of channels: {channels}"
            )));
        }

        Ok(Self {
            buffered_start: pool.is_some() && can_start_from_probe(params, format.tracks().len()),
            stream_timing,
            probe_result,
            decoder: Some(decoder),
            pool: pool.cloned(),
            // We set the sample buffer when decoding the first full packet,
            // whose duration is also the ideal sample buffer size.
            sample_buffer: None,
            recycled: Vec::new(),
        })
    }

    pub fn normalisation_data(&mut self) -> Option<NormalisationData> {
        let metadata = symphonia_util::get_latest_metadata(&mut self.probe_result)?;
        let tags = metadata.current()?.tags();

        if tags.is_empty() {
            None
        } else {
            let mut data = NormalisationData::default();

            for tag in tags {
                if let Value::Float(value) = tag.value {
                    match tag.std_key {
                        Some(StandardTagKey::ReplayGainAlbumGain) => data.album_gain_db = value,
                        Some(StandardTagKey::ReplayGainAlbumPeak) => data.album_peak = value,
                        Some(StandardTagKey::ReplayGainTrackGain) => data.track_gain_db = value,
                        Some(StandardTagKey::ReplayGainTrackPeak) => data.track_peak = value,
                        _ => (),
                    }
                }
            }

            Some(data)
        }
    }

    pub(crate) fn local_file_metadata(&mut self) -> Option<LocalFileMetadata> {
        let metadata = symphonia_util::get_latest_metadata(&mut self.probe_result)?;
        let tags = metadata.current()?.tags();
        let mut metadata = LocalFileMetadata::default();

        for tag in tags {
            if let Value::String(value) = &tag.value {
                match tag.std_key {
                    // We could possibly use mem::take here to avoid cloning, but that risks leaving
                    // the audio item metadata in a bad state.
                    Some(StandardTagKey::TrackTitle) => metadata.name = Some(value.clone()),
                    Some(StandardTagKey::Language) => metadata.language = Some(value.clone()),
                    Some(StandardTagKey::Artist) => metadata.artists = Some(value.clone()),
                    Some(StandardTagKey::AlbumArtist) => {
                        metadata.album_artists = Some(value.clone())
                    }
                    Some(StandardTagKey::Album) => metadata.album = Some(value.clone()),
                    Some(StandardTagKey::TrackNumber) => {
                        metadata.number = match value.parse::<u32>() {
                            Ok(value) => Some(value),
                            Err(e) => {
                                warn!(
                                    "Failed to parse local file's track number tag '{value}': {e}"
                                );
                                None
                            }
                        }
                    }
                    Some(StandardTagKey::DiscNumber) => {
                        metadata.disc_number = match value.parse::<u32>() {
                            Ok(value) => Some(value),
                            Err(e) => {
                                warn!(
                                    "Failed to parse local file's disc number tag '{value}': {e}"
                                );
                                None
                            }
                        }
                    }
                    _ => (),
                }
            } else if let Value::UnsignedInt(value) = &tag.value {
                match tag.std_key {
                    Some(StandardTagKey::TrackNumber) => metadata.number = Some(*value as u32),
                    Some(StandardTagKey::DiscNumber) => metadata.disc_number = Some(*value as u32),
                    _ => (),
                }
            } else if let Value::SignedInt(value) = &tag.value {
                match tag.std_key {
                    Some(StandardTagKey::TrackNumber) => metadata.number = Some(*value as u32),
                    Some(StandardTagKey::DiscNumber) => metadata.disc_number = Some(*value as u32),
                    _ => (),
                }
            }
        }

        Some(metadata)
    }

    #[inline]
    fn timing(&self) -> (Option<TimeBase>, Option<u64>) {
        self.stream_timing.unwrap_or_else(|| {
            let params = self
                .decoder
                .as_ref()
                .expect("codec present until drop")
                .codec_params();
            (params.time_base, params.n_frames)
        })
    }

    fn ts_to_ms(&self, ts: u64) -> u32 {
        match self.timing().0 {
            Some(time_base) => {
                let time = Duration::from(time_base.calc_time(ts));
                time.as_millis() as u32
            }
            // Fallback in the unexpected case that the format has no base time set.
            None => (ts as f64 * PAGES_PER_MS) as u32,
        }
    }
}

fn interleave(left: &[f32], right: &[f32], out: &mut Vec<f64>) {
    out.clear();
    out.extend(
        left.iter()
            .zip(right)
            .flat_map(|(&l, &r)| [f64::from(l), f64::from(r)]),
    );
}

impl AudioDecoder for SymphoniaDecoder {
    fn recycle_samples(&mut self, samples: Vec<f64>) {
        self.recycled = samples;
    }

    fn seek(&mut self, position_ms: u32) -> Result<u32, DecoderError> {
        // The Ogg reader queues the first audio page during probing. Seeking
        // to zero would discard it and bisect the stream to find it again.
        // Keep the normal seek for streams needing leading trim.
        if std::mem::take(&mut self.buffered_start) && position_ms == 0 {
            return Ok(0);
        }

        // "Saturate" the position_ms to the duration of the track if it exceeds it.
        let mut target = Duration::from_millis(position_ms.into());
        if let (Some(time_base), Some(n_frames)) = self.timing() {
            let duration = Duration::from(time_base.calc_time(n_frames));
            if target > duration {
                target = duration;
            }
        }

        // `track_id: None` implies the default track ID (of the container, not of Spotify).
        let seeked_to_ts = self.probe_result.format.seek(
            SeekMode::Accurate,
            SeekTo::Time {
                time: target.into(),
                track_id: None,
            },
        )?;

        // Seeking is a `FormatReader` operation, so the decoder cannot reliably
        // know when a seek took place. Reset it to avoid audio glitches.
        self.decoder
            .as_mut()
            .expect("codec present until drop")
            .reset();

        Ok(self.ts_to_ms(seeked_to_ts.actual_ts))
    }

    fn next_packet(&mut self) -> DecoderResult<Option<(AudioPacketPosition, AudioPacket)>> {
        let mut buffer = std::mem::take(&mut self.recycled);
        let result = self.next_packet_with_buffer(&mut buffer);
        self.recycled = buffer;
        result
    }

    fn next_packet_with_buffer(
        &mut self,
        buffer: &mut Vec<f64>,
    ) -> DecoderResult<Option<(AudioPacketPosition, AudioPacket)>> {
        self.buffered_start = false;
        let mut skipped = false;

        loop {
            let packet = match self.probe_result.format.next_packet() {
                Ok(packet) => packet,
                Err(Error::IoError(err)) => {
                    if err.kind() == io::ErrorKind::UnexpectedEof {
                        return Ok(None);
                    } else {
                        return Err(DecoderError::SymphoniaDecoder(err.to_string()));
                    }
                }
                Err(err) => {
                    return Err(err.into());
                }
            };

            let position_ms = self.ts_to_ms(packet.ts());
            let packet_position = AudioPacketPosition {
                position_ms,
                skipped,
            };

            match self
                .decoder
                .as_mut()
                .expect("codec present until drop")
                .decode(&packet)
            {
                Ok(decoded) => {
                    // Vorbis and MP3 yield planar f32. Interleave directly into the
                    // outgoing packet, keeping the general conversion for e.g. FLAC.
                    if let AudioBufferRef::F32(ref channels) = decoded {
                        if channels.spec().channels.count() == 2 {
                            let mut samples = std::mem::take(buffer);
                            interleave(channels.chan(0), channels.chan(1), &mut samples);
                            return Ok(Some((packet_position, AudioPacket::Samples(samples))));
                        }
                    }

                    let sample_buffer = match self.sample_buffer.as_mut() {
                        Some(buffer) => buffer,
                        None => {
                            let spec = *decoded.spec();
                            let duration = decoded.capacity() as u64;
                            self.sample_buffer.insert(SampleBuffer::new(duration, spec))
                        }
                    };

                    sample_buffer.copy_interleaved_ref(decoded);
                    let mut samples = std::mem::take(buffer);
                    samples.clear();
                    samples.extend_from_slice(sample_buffer.samples());
                    let samples = AudioPacket::Samples(samples);

                    return Ok(Some((packet_position, samples)));
                }
                Err(Error::DecodeError(_)) => {
                    self.pool = None;
                    // The packet failed to decode due to corrupted or invalid data, get a new
                    // packet and try again.
                    warn!("Skipping malformed audio packet at {position_ms} ms");
                    skipped = true;
                    continue;
                }
                Err(err) => {
                    self.pool = None;
                    return Err(err.into());
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buffered_start_requires_an_untrimmed_single_stream_at_zero() {
        let mut params = CodecParameters::new();
        params.codec = CODEC_TYPE_VORBIS;
        assert!(!can_start_from_probe(&params, 1));
        params.n_frames = Some(44100);
        assert!(can_start_from_probe(&params, 1));
        assert!(!can_start_from_probe(&params, 2));
        params.delay = Some(64);
        assert!(!can_start_from_probe(&params, 1));
        params.delay = None;
        params.start_ts = 32;
        assert!(!can_start_from_probe(&params, 1));
        params.start_ts = 0;
        params.codec = symphonia::core::codecs::CODEC_TYPE_MP3;
        assert!(!can_start_from_probe(&params, 1));
    }

    #[test]
    fn vorbis_reuse_requires_matching_setup_but_not_duration() {
        let mut a = CodecParameters::new();
        a.codec = CODEC_TYPE_VORBIS;
        a.sample_rate = Some(44100);
        a.n_frames = Some(100);
        assert!(!VorbisPool::compatible(&a, &a));
        a.extra_data = Some(vec![1, 2, 3].into_boxed_slice());
        let mut b = a.clone();
        b.n_frames = Some(900);
        assert!(VorbisPool::compatible(&a, &b));
        b.extra_data = Some(vec![1, 2, 4].into_boxed_slice());
        assert!(!VorbisPool::compatible(&a, &b));
        b = a.clone();
        b.sample_rate = Some(48000);
        assert!(!VorbisPool::compatible(&a, &b));
        b = a.clone();
        b.codec = symphonia::core::codecs::CODEC_TYPE_MP3;
        assert!(!VorbisPool::compatible(&a, &b));
    }

    #[test]
    fn shorter_packets_reuse_storage_without_playing_the_previous_tail() {
        let mut samples = vec![99.0; 2048];
        let allocation = samples.as_ptr();
        super::interleave(&[1.0, 2.0], &[3.0, 4.0], &mut samples);
        assert_eq!(samples, [1.0, 3.0, 2.0, 4.0]);
        assert_eq!(samples.as_ptr(), allocation);
        super::interleave(&[], &[], &mut samples);
        assert!(samples.is_empty());
        assert_eq!(samples.as_ptr(), allocation);
    }

    #[test]
    fn stereo_conversion_preserves_order_sign_and_headroom() {
        let mut samples = Vec::new();
        super::interleave(&[0.25, -0.0, 1.5], &[-0.5, 1.0, -1.25], &mut samples);
        assert_eq!(samples, [0.25, -0.5, -0.0, 1.0, 1.5, -1.25]);
        assert!(samples[2].is_sign_negative());
    }
}
