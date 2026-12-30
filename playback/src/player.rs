use std::{
    fmt, fs,
    fs::File,
    future::Future,
    io::{self, Read, Seek, SeekFrom},
    mem,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    thread,
    time::{Duration, Instant},
};

#[cfg(feature = "passthrough-decoder")]
use crate::decoder::PassthroughDecoder;
use crate::{
    audio::{AudioDecrypt, AudioFetchParams, AudioFile, StreamLoaderController},
    audio_backend::Sink,
    config::{Bitrate, NormalisationMethod, NormalisationType, PlayerConfig},
    convert::Converter,
    core::{Error, Session, SpotifyId, SpotifyUri, audio_key::AudioKey, util::SeqGenerator},
    decoder::{AudioDecoder, AudioPacket, AudioPacketPosition, SymphoniaDecoder, VorbisPool},
    local_file::{LocalFileLookup, create_local_file_lookup},
    metadata::audio::{AudioFileFormat, AudioFiles, AudioItem},
    mixer::VolumeGetter,
};
use futures_util::{
    FutureExt, StreamExt, future, future::FusedFuture, stream::futures_unordered::FuturesUnordered,
};
use librespot_metadata::{audio::UniqueFields, track::Tracks};

use symphonia::core::io::MediaSource;
use symphonia::core::probe::Hint;
use tokio::sync::{Semaphore, mpsc, oneshot};

use crate::SAMPLES_PER_SECOND;

const PRELOAD_NEXT_TRACK_BEFORE_END_DURATION_MS: u32 = 30000;
pub const DB_VOLTAGE_RATIO: f64 = 20.0;
pub const PCM_AT_0DBFS: f64 = 1.0;

// Spotify inserts a custom Ogg packet at the start with custom metadata values, that you would
// otherwise expect in Vorbis comments. This packet isn't well-formed and players may balk at it.
const SPOTIFY_OGG_HEADER_END: u64 = 0xa7;

pub type PlayerResult = Result<(), Error>;

pub struct Player {
    commands: Option<mpsc::UnboundedSender<PlayerCommand>>,
    thread_handle: Option<thread::JoinHandle<()>>,
    reads: Arc<std::sync::Mutex<PendingReads>>,
}

#[derive(PartialEq, Eq, Debug, Clone, Copy)]
pub enum SinkStatus {
    Running,
    Closed,
    TemporarilyClosed,
}

enum SinkStop {
    Pause,
    Stop,
    Reopen,
}

pub type SinkEventCallback = Box<dyn Fn(SinkStatus) + Send>;

struct PlayerInternal {
    reads: Arc<std::sync::Mutex<PendingReads>>,
    session: Session,
    config: PlayerConfig,
    commands: mpsc::UnboundedReceiver<PlayerCommand>,
    preparation: PreparationWorkers,
    vorbis: VorbisPool,

    state: PlayerState,
    preload: PlayerPreload,
    sink: Box<dyn Sink>,
    // Keep empty output storage and at most one reusable Vorbis decoder
    // across switches. Each new stream gets a fresh reader.
    packet_buffer: Vec<f64>,
    sink_status: SinkStatus,
    sink_event_callback: Option<SinkEventCallback>,
    volume_getter: Box<dyn VolumeGetter + Send>,
    event_senders: Vec<mpsc::UnboundedSender<PlayerEvent>>,
    converter: Converter,

    normalisation_integrators: [f64; 2],
    normalisation_peaks: [f64; 2],
    normalisation_channel: usize,
    normalisation_knee_factor: f64,

    auto_normalise_as_album: bool,

    play_request_id_generator: SeqGenerator<u64>,
    last_progress_update: Instant,

    local_file_lookup: Arc<LocalFileLookup>,
}

static PLAYER_COUNTER: AtomicUsize = AtomicUsize::new(0);

// The command sender and the decoder register under the same lock. Never
// hold this lock during network I/O or on the output callback.
#[derive(Default)]
struct PendingReads {
    last_seek: Option<Arc<ReadCancellation>>,
    replacement: Option<Arc<ReadCancellation>>,
    packet: Option<StreamLoaderController>,
    interrupted: bool,
}

impl PendingReads {
    fn interrupt(&mut self, replace: bool) {
        if replace {
            if let Some(load) = &self.replacement {
                load.cancel();
            }
        }
        if let Some(seek) = &self.last_seek {
            seek.cancel();
        }
        if let Some(stream) = self.packet.take() {
            self.interrupted = true;
            stream.interrupt_reads(true);
        }
    }
}

// A token can be cancelled before work starts or while a decoder read
// is in progress. Synchronize registration with cancellation so neither
// side can miss the other. Never hold the guard across decoder work.
#[derive(Default)]
struct ReadCancellation {
    cancelled: AtomicBool,
    active: std::sync::Mutex<Option<StreamLoaderController>>,
}

impl ReadCancellation {
    fn cancel(&self) {
        let active = self.active.lock().unwrap();
        self.cancelled.store(true, Ordering::Release);
        if let Some(stream) = active.as_ref() {
            stream.interrupt_reads(true);
        }
    }

    fn begin(&self, stream: Option<&StreamLoaderController>) -> bool {
        let mut active = self.active.lock().unwrap();
        if self.cancelled.load(Ordering::Acquire) {
            return false;
        }
        *active = stream.cloned();
        true
    }

    fn finish(&self) -> bool {
        let mut active = self.active.lock().unwrap();
        let cancelled = self.cancelled.load(Ordering::Acquire);
        if let Some(stream) = active.take() {
            if cancelled {
                stream.interrupt_reads(false);
            }
        }
        cancelled
    }
}

enum PlayerCommand {
    Load {
        replacement: Option<Arc<ReadCancellation>>,
        track_id: SpotifyUri,
        play: bool,
        position_ms: u32,
    },
    Preload {
        track_id: SpotifyUri,
    },
    Play,
    Pause,
    Stop,
    StopReplacing,
    Seek(u32),
    Scrub(u32, Arc<ReadCancellation>),
    SetSession(Session),
    AddEventSender(mpsc::UnboundedSender<PlayerEvent>),
    SetSinkEventCallback(Option<SinkEventCallback>),
    EmitVolumeChangedEvent(u16),
    SetAutoNormaliseAsAlbum(bool),
    EmitSessionDisconnectedEvent {
        connection_id: String,
        user_name: String,
    },
    EmitSessionConnectedEvent {
        connection_id: String,
        user_name: String,
    },
    EmitSessionClientChangedEvent {
        client_id: String,
        client_name: String,
        client_brand_name: String,
        client_model_name: String,
    },
    EmitFilterExplicitContentChangedEvent(bool),
    EmitShuffleChangedEvent(bool),
    EmitRepeatChangedEvent {
        context: bool,
        track: bool,
    },
    EmitAutoPlayChangedEvent(bool),
}

#[derive(Debug, Clone)]
pub enum PlayerEvent {
    // Play request id changed
    PlayRequestIdChanged {
        play_request_id: u64,
    },
    // Fired when the player is stopped (e.g. by issuing a "stop" command to the player).
    Stopped {
        play_request_id: u64,
        track_id: SpotifyUri,
    },
    // The player is delayed by loading a track.
    Loading {
        play_request_id: u64,
        track_id: SpotifyUri,
        position_ms: u32,
    },
    // The player is preloading a track.
    Preloading {
        track_id: SpotifyUri,
    },
    // The player is playing a track.
    // This event is issued at the start of playback of whenever the position must be communicated
    // because it is out of sync. This includes:
    // start of a track
    // un-pausing
    // after a seek
    // after a buffer-underrun
    Playing {
        play_request_id: u64,
        track_id: SpotifyUri,
        position_ms: u32,
    },
    // The player entered a paused state.
    Paused {
        play_request_id: u64,
        track_id: SpotifyUri,
        position_ms: u32,
    },
    // The player thinks it's a good idea to issue a preload command for the next track now.
    // This event is intended for use within spirc.
    TimeToPreloadNextTrack {
        play_request_id: u64,
        track_id: SpotifyUri,
    },
    // The player reached the end of a track.
    // This event is intended for use within spirc. Spirc will respond by issuing another command.
    EndOfTrack {
        play_request_id: u64,
        track_id: SpotifyUri,
    },
    // The player was unable to load the requested track.
    Unavailable {
        play_request_id: u64,
        track_id: SpotifyUri,
    },
    // The mixer volume was set to a new level.
    VolumeChanged {
        volume: u16,
    },
    PositionCorrection {
        play_request_id: u64,
        track_id: SpotifyUri,
        position_ms: u32,
    },
    /// Requires `PlayerConfig::position_update_interval` to be set to Some.
    /// Once set this event will be sent periodically while playing the track to inform about the
    /// current playback position
    PositionChanged {
        play_request_id: u64,
        track_id: SpotifyUri,
        position_ms: u32,
    },
    Seeked {
        play_request_id: u64,
        track_id: SpotifyUri,
        position_ms: u32,
    },
    TrackChanged {
        audio_item: Box<AudioItem>,
    },
    SessionConnected {
        connection_id: String,
        user_name: String,
    },
    SessionDisconnected {
        connection_id: String,
        user_name: String,
    },
    SessionClientChanged {
        client_id: String,
        client_name: String,
        client_brand_name: String,
        client_model_name: String,
    },
    ShuffleChanged {
        shuffle: bool,
    },
    RepeatChanged {
        context: bool,
        track: bool,
    },
    AutoPlayChanged {
        auto_play: bool,
    },
    FilterExplicitContentChanged {
        filter: bool,
    },
}

impl PlayerEvent {
    pub fn get_play_request_id(&self) -> Option<u64> {
        use PlayerEvent::*;
        match self {
            Loading {
                play_request_id, ..
            }
            | Unavailable {
                play_request_id, ..
            }
            | Playing {
                play_request_id, ..
            }
            | TimeToPreloadNextTrack {
                play_request_id, ..
            }
            | EndOfTrack {
                play_request_id, ..
            }
            | Paused {
                play_request_id, ..
            }
            | Stopped {
                play_request_id, ..
            }
            | PositionCorrection {
                play_request_id, ..
            }
            | Seeked {
                play_request_id, ..
            } => Some(*play_request_id),
            _ => None,
        }
    }
}

pub type PlayerEventChannel = mpsc::UnboundedReceiver<PlayerEvent>;

#[inline]
pub fn db_to_ratio(db: f64) -> f64 {
    f64::powf(10.0, db / DB_VOLTAGE_RATIO)
}

#[inline]
pub fn ratio_to_db(ratio: f64) -> f64 {
    ratio.log10() * DB_VOLTAGE_RATIO
}

pub fn duration_to_coefficient(duration: Duration) -> f64 {
    f64::exp(-1.0 / (duration.as_secs_f64() * SAMPLES_PER_SECOND as f64))
}

pub fn coefficient_to_duration(coefficient: f64) -> Duration {
    Duration::from_secs_f64(-1.0 / f64::ln(coefficient) / SAMPLES_PER_SECOND as f64)
}

#[derive(Clone, Copy, Debug)]
pub struct NormalisationData {
    // Spotify provides these as `f32`, but audio metadata can contain up to `f64`.
    // Also, this negates the need for casting during sample processing.
    pub track_gain_db: f64,
    pub track_peak: f64,
    pub album_gain_db: f64,
    pub album_peak: f64,
}

impl Default for NormalisationData {
    fn default() -> Self {
        Self {
            track_gain_db: 0.0,
            track_peak: 1.0,
            album_gain_db: 0.0,
            album_peak: 1.0,
        }
    }
}

impl NormalisationData {
    fn parse_from_ogg<T: Read + Seek>(mut file: T) -> io::Result<NormalisationData> {
        const SPOTIFY_NORMALIZATION_HEADER_START_OFFSET: u64 = 144;
        const NORMALISATION_DATA_SIZE: usize = 16;

        let newpos = file.seek(SeekFrom::Start(SPOTIFY_NORMALIZATION_HEADER_START_OFFSET))?;
        if newpos != SPOTIFY_NORMALIZATION_HEADER_START_OFFSET {
            error!(
                "NormalisationData::parse_from_file seeking to {SPOTIFY_NORMALIZATION_HEADER_START_OFFSET} but position is now {newpos}"
            );

            error!("Falling back to default (non-track and non-album) normalisation data.");

            return Ok(NormalisationData::default());
        }

        let mut buf = [0u8; NORMALISATION_DATA_SIZE];

        file.read_exact(&mut buf)?;

        let track_gain_db = f32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]) as f64;
        let track_peak = f32::from_le_bytes([buf[4], buf[5], buf[6], buf[7]]) as f64;
        let album_gain_db = f32::from_le_bytes([buf[8], buf[9], buf[10], buf[11]]) as f64;
        let album_peak = f32::from_le_bytes([buf[12], buf[13], buf[14], buf[15]]) as f64;

        Ok(Self {
            track_gain_db,
            track_peak,
            album_gain_db,
            album_peak,
        })
    }

    fn get_factor(config: &PlayerConfig, data: NormalisationData) -> f64 {
        if !config.normalisation {
            return 1.0;
        }

        let (gain_db, gain_peak) = if config.normalisation_type == NormalisationType::Album {
            (data.album_gain_db, data.album_peak)
        } else {
            (data.track_gain_db, data.track_peak)
        };

        // As per the ReplayGain 1.0 & 2.0 (proposed) spec:
        // https://wiki.hydrogenaud.io/index.php?title=ReplayGain_1.0_specification#Clipping_prevention
        // https://wiki.hydrogenaud.io/index.php?title=ReplayGain_2.0_specification#Clipping_prevention
        let normalisation_factor = if config.normalisation_method == NormalisationMethod::Basic {
            // For Basic Normalisation, factor = min(ratio of (ReplayGain + PreGain), 1.0 / peak level).
            // https://wiki.hydrogenaud.io/index.php?title=ReplayGain_1.0_specification#Peak_amplitude
            // https://wiki.hydrogenaud.io/index.php?title=ReplayGain_2.0_specification#Peak_amplitude
            // We then limit that to 1.0 as not to exceed dBFS (0.0 dB).
            let factor = f64::min(
                db_to_ratio(gain_db + config.normalisation_pregain_db),
                PCM_AT_0DBFS / gain_peak,
            );

            if factor > PCM_AT_0DBFS {
                info!(
                    "Lowering gain by {:.2} dB for the duration of this track to avoid potentially exceeding dBFS.",
                    ratio_to_db(factor)
                );

                PCM_AT_0DBFS
            } else {
                factor
            }
        } else {
            // For Dynamic Normalisation it's up to the player to decide,
            // factor = ratio of (ReplayGain + PreGain).
            // We then let the dynamic limiter handle gain reduction.
            let factor = db_to_ratio(gain_db + config.normalisation_pregain_db);
            let threshold_ratio = db_to_ratio(config.normalisation_threshold_dbfs);

            if factor > PCM_AT_0DBFS {
                let factor_db = gain_db + config.normalisation_pregain_db;
                let limiting_db = factor_db + config.normalisation_threshold_dbfs.abs();

                warn!(
                    "This track may exceed dBFS by {factor_db:.2} dB and be subject to {limiting_db:.2} dB of dynamic limiting at its peak."
                );
            } else if factor > threshold_ratio {
                let limiting_db = gain_db
                    + config.normalisation_pregain_db
                    + config.normalisation_threshold_dbfs.abs();

                info!(
                    "This track may be subject to {limiting_db:.2} dB of dynamic limiting at its peak."
                );
            }

            factor
        };

        debug!("Normalisation Data: {data:?}");
        debug!(
            "Calculated Normalisation Factor for {:?}: {:.2}%",
            config.normalisation_type,
            normalisation_factor * 100.0
        );

        normalisation_factor
    }
}

impl Player {
    pub fn new<F>(
        config: PlayerConfig,
        session: Session,
        volume_getter: Box<dyn VolumeGetter + Send>,
        sink_builder: F,
    ) -> Arc<Self>
    where
        F: FnOnce() -> Box<dyn Sink> + Send + 'static,
    {
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();

        if config.normalisation {
            debug!("Normalisation Type: {:?}", config.normalisation_type);
            debug!(
                "Normalisation Pregain: {:.1} dB",
                config.normalisation_pregain_db
            );
            debug!(
                "Normalisation Threshold: {:.1} dBFS",
                config.normalisation_threshold_dbfs
            );
            debug!("Normalisation Method: {:?}", config.normalisation_method);

            if config.normalisation_method == NormalisationMethod::Dynamic {
                // as_millis() has rounding errors (truncates)
                debug!(
                    "Normalisation Attack: {:.0} ms",
                    coefficient_to_duration(config.normalisation_attack_cf).as_secs_f64() * 1000.
                );
                debug!(
                    "Normalisation Release: {:.0} ms",
                    coefficient_to_duration(config.normalisation_release_cf).as_secs_f64() * 1000.
                );
                debug!("Normalisation Knee: {} dB", config.normalisation_knee_db);
            }
        }

        let reads = Arc::new(std::sync::Mutex::new(PendingReads::default()));
        let decoder_reads = reads.clone();
        let handle = thread::spawn(move || {
            let player_id = PLAYER_COUNTER.fetch_add(1, Ordering::AcqRel);
            debug!("new Player [{player_id}]");

            let converter = Converter::new(config.ditherer);
            let normalisation_knee_factor = 1.0 / (8.0 * config.normalisation_knee_db);

            // TODO: it would be neat if we could watch for added or modified files in the
            // specified directories, and dynamically update the lookup. Currently, a new player
            // must be created for any new local files to be playable.
            let local_file_lookup =
                create_local_file_lookup(config.local_file_directories.as_slice());

            let internal = PlayerInternal {
                reads: decoder_reads,
                session,
                config,
                commands: cmd_rx,
                preparation: PreparationWorkers::default(),
                vorbis: VorbisPool::default(),

                state: PlayerState::Stopped,
                preload: PlayerPreload::None,
                sink: sink_builder(),
                packet_buffer: Vec::new(),
                sink_status: SinkStatus::Closed,
                sink_event_callback: None,
                volume_getter,
                event_senders: vec![],
                converter,

                normalisation_peaks: [0.0; 2],
                normalisation_integrators: [0.0; 2],
                normalisation_channel: 0,
                normalisation_knee_factor,

                auto_normalise_as_album: false,

                play_request_id_generator: SeqGenerator::new(0),
                last_progress_update: Instant::now(),

                local_file_lookup: Arc::new(local_file_lookup),
            };

            // Blocking seeks and writes stay on this dedicated thread. The
            // runtime still drives I/O and the bounded preparation workers.
            let runtime = tokio::runtime::Runtime::new().expect("Failed to create Tokio runtime");
            let _entered = runtime.enter();
            internal.run();

            debug!("PlayerInternal thread [{player_id}] finished.");
        });

        Arc::new(Self {
            reads,
            commands: Some(cmd_tx),
            thread_handle: Some(handle),
        })
    }

    pub fn is_invalid(&self) -> bool {
        if let Some(handle) = self.thread_handle.as_ref() {
            return handle.is_finished();
        }
        true
    }

    fn command(&self, cmd: PlayerCommand) {
        if let Some(commands) = self.commands.as_ref() {
            let mut reads = self.reads.lock().unwrap();
            let hint = matches!(cmd, PlayerCommand::Preload { .. });
            let next = match &cmd {
                PlayerCommand::Scrub(_, seek) => Some(seek.clone()),
                _ => None,
            };
            let replacement = match &cmd {
                PlayerCommand::Load { replacement, .. } => replacement.clone(),
                _ => None,
            };
            // A scrub applies to the selected track and cannot cancel its load.
            let replace = replacement.is_some() || matches!(cmd, PlayerCommand::StopReplacing);
            let supersedes = next.is_some() || replace || matches!(cmd, PlayerCommand::Stop);
            // Publish the successor before waking the old reader. It must be
            // visible when the player returns to polling commands.
            if let Err(e) = commands.send(cmd) {
                error!("Player Commands Error: {e}");
            } else if supersedes {
                reads.interrupt(replace);
            }
            // A predictive hint changes no transport state. A subsequent
            // click can still interrupt the seek that precedes the hint.
            if !hint {
                reads.last_seek = next;
                reads.replacement = replacement;
                reads.packet = None;
            }
        }
    }

    pub fn load(&self, track_id: SpotifyUri, start_playing: bool, position_ms: u32) {
        self.command(PlayerCommand::Load {
            replacement: None,
            track_id,
            play: start_playing,
            position_ms,
        });
    }

    /// Explicit user selection. Discard pending output from the previous
    /// track, even if the next track is preloaded. For gapless advance use load.
    pub fn load_replacing(&self, track_id: SpotifyUri, start_playing: bool, position_ms: u32) {
        self.command(PlayerCommand::Load {
            replacement: Some(Arc::default()),
            track_id,
            play: start_playing,
            position_ms,
        });
    }

    pub fn preload(&self, track_id: SpotifyUri) {
        self.command(PlayerCommand::Preload { track_id });
    }

    pub fn play(&self) {
        self.command(PlayerCommand::Play)
    }

    pub fn pause(&self) {
        self.command(PlayerCommand::Pause)
    }

    pub fn stop(&self) {
        self.command(PlayerCommand::Stop)
    }

    /// Cut queued audio for an explicit stop or manual provider switch.
    /// Use stop() after natural completion to drain the final samples.
    pub fn stop_replacing(&self) {
        self.command(PlayerCommand::StopReplacing)
    }

    pub fn seek(&self, position_ms: u32) {
        self.command(PlayerCommand::Seek(position_ms));
    }

    /// Seek for an interactive scrubber. A newer consecutive scrub or an
    /// explicit track replacement can supersede a pending position, even
    /// across predictive preload hints.
    pub fn seek_latest(&self, position_ms: u32) {
        self.command(PlayerCommand::Scrub(position_ms, Arc::default()));
    }

    pub fn set_session(&self, session: Session) {
        self.command(PlayerCommand::SetSession(session));
    }

    pub fn get_player_event_channel(&self) -> PlayerEventChannel {
        let (event_sender, event_receiver) = mpsc::unbounded_channel();
        self.command(PlayerCommand::AddEventSender(event_sender));
        event_receiver
    }

    pub async fn await_end_of_track(&self) {
        let mut channel = self.get_player_event_channel();
        while let Some(event) = channel.recv().await {
            if matches!(
                event,
                PlayerEvent::EndOfTrack { .. } | PlayerEvent::Stopped { .. }
            ) {
                return;
            }
        }
    }

    pub fn set_sink_event_callback(&self, callback: Option<SinkEventCallback>) {
        self.command(PlayerCommand::SetSinkEventCallback(callback));
    }

    pub fn emit_volume_changed_event(&self, volume: u16) {
        self.command(PlayerCommand::EmitVolumeChangedEvent(volume));
    }

    pub fn set_auto_normalise_as_album(&self, setting: bool) {
        self.command(PlayerCommand::SetAutoNormaliseAsAlbum(setting));
    }

    pub fn emit_filter_explicit_content_changed_event(&self, filter: bool) {
        self.command(PlayerCommand::EmitFilterExplicitContentChangedEvent(filter));
    }

    pub fn emit_session_connected_event(&self, connection_id: String, user_name: String) {
        self.command(PlayerCommand::EmitSessionConnectedEvent {
            connection_id,
            user_name,
        });
    }

    pub fn emit_session_disconnected_event(&self, connection_id: String, user_name: String) {
        self.command(PlayerCommand::EmitSessionDisconnectedEvent {
            connection_id,
            user_name,
        });
    }

    pub fn emit_session_client_changed_event(
        &self,
        client_id: String,
        client_name: String,
        client_brand_name: String,
        client_model_name: String,
    ) {
        self.command(PlayerCommand::EmitSessionClientChangedEvent {
            client_id,
            client_name,
            client_brand_name,
            client_model_name,
        });
    }

    pub fn emit_shuffle_changed_event(&self, shuffle: bool) {
        self.command(PlayerCommand::EmitShuffleChangedEvent(shuffle));
    }

    pub fn emit_repeat_changed_event(&self, context: bool, track: bool) {
        self.command(PlayerCommand::EmitRepeatChangedEvent { context, track });
    }

    pub fn emit_auto_play_changed_event(&self, auto_play: bool) {
        self.command(PlayerCommand::EmitAutoPlayChangedEvent(auto_play));
    }
}

impl Drop for Player {
    fn drop(&mut self) {
        debug!("Shutting down player thread ...");
        self.commands = None;
        self.reads.lock().unwrap().interrupt(true);
        if let Some(handle) = self.thread_handle.take() {
            if let Err(e) = handle.join() {
                error!("Player thread Error: {e:?}");
            }
        }
    }
}

struct PlayerLoadedTrackData {
    decoder: Decoder,
    normalisation_data: NormalisationData,
    stream_loader_controller: StreamLoaderController,
    audio_item: AudioItem,
    bytes_per_second: usize,
    duration_ms: u32,
    stream_position_ms: u32,
    is_explicit: bool,
}

// The preparation worker owns the only decoder and cursor. The player can
// change the starting position until the worker commits the seek result.
#[derive(Clone)]
struct StartPosition(Arc<std::sync::Mutex<PositionState>>);

enum PositionState {
    Pending(u32),
    Seeking(u32, StreamLoaderController),
    Fixed(u32),
}

impl StartPosition {
    fn new(position_ms: u32) -> Self {
        Self(Arc::new(std::sync::Mutex::new(PositionState::Pending(
            position_ms,
        ))))
    }

    fn retarget(&self, position_ms: u32) -> bool {
        let mut state = self.0.lock().unwrap();
        match &*state {
            PositionState::Fixed(target) => return *target == position_ms,
            PositionState::Seeking(target, stream) => {
                if *target == position_ms {
                    return true;
                }
                stream.interrupt_reads(true);
            }
            PositionState::Pending(_) => (),
        }
        *state = PositionState::Pending(position_ms);
        true
    }

    fn fix_position(&self) -> u32 {
        let mut state = self.0.lock().unwrap();
        let PositionState::Pending(target) = *state else {
            unreachable!()
        };
        *state = PositionState::Fixed(target);
        target
    }

    fn seek<T>(&self, stream: &StreamLoaderController, mut seek: impl FnMut(u32) -> T) -> T {
        let mut state = self.0.lock().unwrap();
        loop {
            let PositionState::Pending(target) = *state else {
                unreachable!()
            };
            *state = PositionState::Seeking(target, stream.clone());
            drop(state);
            let result = seek(target);
            state = self.0.lock().unwrap();
            // Even A -> B -> A must retry if the first read was interrupted.
            if matches!(*state, PositionState::Seeking(..)) {
                *state = PositionState::Fixed(target);
                return result;
            }
            stream.interrupt_reads(false);
        }
    }
}

type TrackLoader = Pin<Box<dyn FusedFuture<Output = Result<PlayerLoadedTrackData, ()>> + Send>>;

enum PlayerPreload {
    None,
    Loading {
        track_id: SpotifyUri,
        start: StartPosition,
        loader: TrackLoader,
    },
    Ready {
        track_id: SpotifyUri,
        loaded_track: Box<PlayerLoadedTrackData>,
    },
}

type Decoder = Box<dyn AudioDecoder + Send>;

enum PlayerState {
    Stopped,
    Loading {
        track_id: SpotifyUri,
        play_request_id: u64,
        start_playback: bool,
        start: Option<StartPosition>,
        loader: TrackLoader,
    },
    Paused {
        track_id: SpotifyUri,
        play_request_id: u64,
        decoder: Decoder,
        audio_item: AudioItem,
        normalisation_data: NormalisationData,
        normalisation_factor: f64,
        stream_loader_controller: StreamLoaderController,
        bytes_per_second: usize,
        duration_ms: u32,
        stream_position_ms: u32,
        suggested_to_preload_next_track: bool,
        is_explicit: bool,
    },
    Playing {
        track_id: SpotifyUri,
        play_request_id: u64,
        decoder: Decoder,
        normalisation_data: NormalisationData,
        audio_item: AudioItem,
        normalisation_factor: f64,
        stream_loader_controller: StreamLoaderController,
        bytes_per_second: usize,
        duration_ms: u32,
        stream_position_ms: u32,
        reported_nominal_start_time: Option<Instant>,
        suggested_to_preload_next_track: bool,
        is_explicit: bool,
    },
    EndOfTrack {
        track_id: SpotifyUri,
        play_request_id: u64,
        loaded_track: PlayerLoadedTrackData,
    },
    Invalid,
}

impl PlayerState {
    fn covers_preload(&self, uri: &SpotifyUri) -> bool {
        match self {
            Self::Playing { track_id, .. }
            | Self::Paused { track_id, .. }
            | Self::EndOfTrack { track_id, .. } => track_id == uri,
            // A failed open stays in Loading until the next command. Allow a retry.
            Self::Loading {
                track_id,
                loader,
                start,
                ..
            } => track_id == uri && start.is_some() && !loader.is_terminated(),
            Self::Stopped | Self::Invalid => false,
        }
    }

    fn reuse_loading(&mut self, uri: &SpotifyUri, position: u32, request: u64, play: bool) -> bool {
        if let Self::Loading {
            track_id,
            start,
            play_request_id,
            start_playback,
            loader,
        } = self
        {
            if track_id == uri
                && !loader.is_terminated()
                && start
                    .as_ref()
                    .is_some_and(|target| target.retarget(position))
            {
                *play_request_id = request;
                *start_playback = play;
                return true;
            }
        }
        false
    }

    fn is_playing(&self) -> bool {
        use self::PlayerState::*;
        match *self {
            Stopped | EndOfTrack { .. } | Paused { .. } | Loading { .. } => false,
            Playing { .. } => true,
            Invalid => panic!("PlayerState::is_playing in invalid state"),
        }
    }

    #[allow(dead_code)]
    fn is_stopped(&self) -> bool {
        use self::PlayerState::*;
        matches!(self, Stopped)
    }

    #[allow(dead_code)]
    fn is_loading(&self) -> bool {
        use self::PlayerState::*;
        matches!(self, Loading { .. })
    }

    fn decoder(&mut self) -> Option<&mut Decoder> {
        use self::PlayerState::*;
        match *self {
            Stopped | EndOfTrack { .. } | Loading { .. } => None,
            Paused {
                ref mut decoder, ..
            }
            | Playing {
                ref mut decoder, ..
            } => Some(decoder),
            Invalid => panic!("PlayerState::decoder in invalid state"),
        }
    }

    fn playing_to_end_of_track(&mut self) {
        use self::PlayerState::*;
        let new_state = mem::replace(self, Invalid);
        match new_state {
            Playing {
                track_id,
                play_request_id,
                decoder,
                duration_ms,
                bytes_per_second,
                normalisation_data,
                stream_loader_controller,
                stream_position_ms,
                is_explicit,
                audio_item,
                ..
            } => {
                *self = EndOfTrack {
                    track_id,
                    play_request_id,
                    loaded_track: PlayerLoadedTrackData {
                        decoder,
                        normalisation_data,
                        stream_loader_controller,
                        audio_item,
                        bytes_per_second,
                        duration_ms,
                        stream_position_ms,
                        is_explicit,
                    },
                };
            }
            _ => panic!("Called playing_to_end_of_track in non-playing state: {new_state:?}"),
        }
    }

    fn paused_to_playing(&mut self) {
        use self::PlayerState::*;
        let new_state = mem::replace(self, Invalid);
        match new_state {
            Paused {
                track_id,
                play_request_id,
                decoder,
                audio_item,
                normalisation_data,
                normalisation_factor,
                stream_loader_controller,
                duration_ms,
                bytes_per_second,
                stream_position_ms,
                suggested_to_preload_next_track,
                is_explicit,
            } => {
                *self = Playing {
                    track_id,
                    play_request_id,
                    decoder,
                    audio_item,
                    normalisation_data,
                    normalisation_factor,
                    stream_loader_controller,
                    duration_ms,
                    bytes_per_second,
                    stream_position_ms,
                    reported_nominal_start_time: Instant::now()
                        .checked_sub(Duration::from_millis(stream_position_ms as u64)),
                    suggested_to_preload_next_track,
                    is_explicit,
                };
            }
            _ => panic!("PlayerState::paused_to_playing in invalid state: {new_state:?}"),
        }
    }

    fn playing_to_paused(&mut self) {
        use self::PlayerState::*;
        let new_state = mem::replace(self, Invalid);
        match new_state {
            Playing {
                track_id,
                play_request_id,
                decoder,
                audio_item,
                normalisation_data,
                normalisation_factor,
                stream_loader_controller,
                duration_ms,
                bytes_per_second,
                stream_position_ms,
                suggested_to_preload_next_track,
                is_explicit,
                ..
            } => {
                *self = Paused {
                    track_id,
                    play_request_id,
                    decoder,
                    audio_item,
                    normalisation_data,
                    normalisation_factor,
                    stream_loader_controller,
                    duration_ms,
                    bytes_per_second,
                    stream_position_ms,
                    suggested_to_preload_next_track,
                    is_explicit,
                };
            }
            _ => panic!("PlayerState::playing_to_paused in invalid state: {new_state:?}"),
        }
    }
}

enum LoadKind {
    Playback,
    Preload,
}

// Use the private player runtime's reusable blocking threads for synchronous
// decoder work. Reserve separate capacity so preloading cannot queue ahead of
// a user selection. Idle threads are reclaimed by the runtime.
struct PreparationWorkers {
    playback: Arc<Semaphore>,
    preload: Arc<Semaphore>,
}

impl Default for PreparationWorkers {
    fn default() -> Self {
        Self {
            // A superseded synchronous seek or file read may still be
            // unwinding when the next selection arrives.
            playback: Arc::new(Semaphore::new(2)),
            preload: Arc::new(Semaphore::new(1)),
        }
    }
}

impl PreparationWorkers {
    fn submit<T: Send + 'static, F: Future<Output = Option<T>>>(
        &self,
        kind: LoadKind,
        make_load: impl FnOnce() -> F + Send + 'static,
    ) -> impl Future<Output = Result<T, ()>> + Send + 'static {
        let lane = match kind {
            LoadKind::Playback => self.playback.clone(),
            LoadKind::Preload => self.preload.clone(),
        };
        async move {
            // Waiting lives in the cancellable player future, never in the
            // blocking pool queue. An obsolete waiting selection just drops.
            let permit = lane.acquire_owned().await.map_err(|_| ())?;
            let (tx, rx) = oneshot::channel();
            tokio::task::spawn_blocking(move || {
                let _permit = permit;
                // Keep the large decoder future off the player thread and
                // avoid building it at all for superseded selections.
                if !tx.is_closed() {
                    tokio::runtime::Handle::current().block_on(run_pending_load(tx, make_load()));
                }
            });
            rx.await.map_err(|_| ())
        }
    }
}

// A promoted preload keeps the same receiver. Replacing it drops the entire
// async load, including any alternative metadata lookups or audio-key wait.
// Cancellation wins if the result and receiver closure are ready together.
async fn run_pending_load<T>(mut tx: oneshot::Sender<T>, load: impl Future<Output = Option<T>>) {
    let data = tokio::select! {
        biased;
        _ = tx.closed() => return,
        data = load => data,
    };
    if let Some(data) = data {
        let _ = tx.send(data);
    }
}

// Synchronous decoder reads cannot yield to the select above. The result
// future also owns a guard that wakes these reads until successful handoff.
struct PendingStream(Option<oneshot::Receiver<StreamLoaderController>>);

impl PendingStream {
    fn handoff(&mut self) {
        self.0.take();
    }
}

impl Drop for PendingStream {
    fn drop(&mut self) {
        if let Some(rx) = &mut self.0 {
            // Close before draining so a racing sender either fails or leaves
            // its controller here for us to stop.
            rx.close();
            if let Ok(controller) = rx.try_recv() {
                controller.close();
            }
        }
    }
}

struct PlayerTrackLoader {
    probe_tail: bool,
    vorbis: VorbisPool,
    stream_tx: Option<oneshot::Sender<StreamLoaderController>>,
    session: Session,
    config: PlayerConfig,
    local_file_lookup: Arc<LocalFileLookup>,
}

// File selection has already established both identities. Opening a stream
// and obtaining its key can progress independently on the loader runtime.
async fn prepare_audio<T>(
    open: impl Future<Output = Result<T, Error>>,
    request_key: impl Future<Output = Result<AudioKey, Error>>,
) -> Result<(T, Option<AudioKey>), Error> {
    // Poll the file first so an immediate open failure sends no packet.
    // An asynchronous open failure drops our key subscription. A key failure
    // alone is recoverable because some files are unencrypted.
    let (file, key) = tokio::try_join!(biased; open, async { Ok(request_key.await) })?;
    let key = match key {
        Ok(key) => Some(key),
        Err(e) => {
            warn!("Unable to load key, continuing without decryption: {e}");
            None
        }
    };
    Ok((file, key))
}

// Without a key, avoid probing an entire stream of ciphertext for MP3 frames.
// Inspect the payload after removing Spotify's custom Ogg page.
fn plausible_plaintext(file: &mut (impl Read + Seek), format: AudioFileFormat) -> io::Result<bool> {
    let mut header = [0; 4];
    file.read_exact(&mut header)?;
    file.rewind()?;
    if AudioFiles::is_ogg_vorbis(format) {
        return Ok(&header == b"OggS");
    }
    if AudioFiles::is_mp3(format) {
        return Ok(header.starts_with(b"ID3")
            || (header[0] == 0xff
                && header[1] & 0xe6 == 0xe2
                && header[1] & 0x18 != 0x08
                && header[2] & 0xf0 != 0xf0
                && header[2] & 0x0c != 0x0c));
    }
    Ok(true)
}

// The unencrypted fallback can fail on perfectly valid ciphertext when
// the key service is unavailable. Retrying the download cannot fix that.
fn retry_cached_decode(is_cached: bool, key_available: bool) -> bool {
    is_cached && key_available
}

impl PlayerTrackLoader {
    async fn find_available_alternative(&self, audio_item: AudioItem) -> Option<AudioItem> {
        if let Err(e) = audio_item.availability {
            error!("Track is unavailable: {e}");
            None
        } else if !audio_item.files.is_empty() {
            Some(audio_item)
        } else if let Some(alternatives) = audio_item.alternatives {
            let Tracks(alternatives_vec) = alternatives; // required to make `into_iter` able to move

            let alternatives: FuturesUnordered<_> = alternatives_vec
                .into_iter()
                .map(|alt_id| AudioItem::get_file(&self.session, alt_id))
                .collect();

            alternatives
                .filter_map(|x| future::ready(x.ok()))
                .filter(|x| future::ready(x.availability.is_ok()))
                .next()
                .await
        } else {
            error!("Track should be available, but no alternatives found.");
            None
        }
    }

    fn stream_data_rate(&self, format: AudioFileFormat) -> Option<usize> {
        let kbps = match format {
            AudioFileFormat::OGG_VORBIS_96 => 12.,
            AudioFileFormat::OGG_VORBIS_160 => 20.,
            AudioFileFormat::OGG_VORBIS_320 => 40.,
            AudioFileFormat::MP3_256 => 32.,
            AudioFileFormat::MP3_320 => 40.,
            AudioFileFormat::MP3_160 => 20.,
            AudioFileFormat::MP3_96 => 12.,
            AudioFileFormat::MP3_160_ENC => 20.,
            AudioFileFormat::AAC_24 => 3.,
            AudioFileFormat::AAC_48 => 6.,
            AudioFileFormat::AAC_160 => 20.,
            AudioFileFormat::AAC_320 => 40.,
            AudioFileFormat::MP4_128 => 16.,
            AudioFileFormat::OTHER5 => 40.,
            AudioFileFormat::FLAC_FLAC => 112., // assume 900 kbit/s on average
            AudioFileFormat::XHE_AAC_12 => 1.5,
            AudioFileFormat::XHE_AAC_16 => 2.,
            AudioFileFormat::XHE_AAC_24 => 3.,
            AudioFileFormat::FLAC_FLAC_24BIT => 3.,
        };
        let data_rate: f32 = kbps * 1024.;
        Some(data_rate.ceil() as usize)
    }

    async fn load_track(
        &mut self,
        track_uri: SpotifyUri,
        start: StartPosition,
    ) -> Option<PlayerLoadedTrackData> {
        match track_uri {
            SpotifyUri::Track { .. } | SpotifyUri::Episode { .. } => {
                self.load_remote_track(track_uri, start).await
            }
            SpotifyUri::Local { .. } => self.load_local_track(track_uri, start).await,
            _ => {
                error!("Cannot handle load of track with URI: <{track_uri}>",);
                None
            }
        }
    }

    async fn load_remote_track(
        &mut self,
        track_uri: SpotifyUri,
        start: StartPosition,
    ) -> Option<PlayerLoadedTrackData> {
        let started = Instant::now();
        let track_id: SpotifyId = match (&track_uri).try_into() {
            Ok(id) => id,
            Err(_) => {
                warn!("<{track_uri}> could not be converted to a base62 ID");
                return None;
            }
        };

        let audio_item = match AudioItem::get_file(&self.session, track_uri).await {
            Ok(audio) => match self.find_available_alternative(audio).await {
                Some(audio) => audio,
                None => {
                    warn!(
                        "spotify:track:<{}> is not available",
                        track_id.to_base62().unwrap_or_default()
                    );
                    return None;
                }
            },
            Err(e) => {
                error!("Unable to load audio item: {e:?}");
                return None;
            }
        };

        info!(
            "Loading <{}> with Spotify URI <{}>",
            audio_item.name, audio_item.uri
        );

        // (Most) podcasts seem to support only 96 kbps Ogg Vorbis, so fall back to it
        let formats = match self.config.bitrate {
            Bitrate::Bitrate96 => [
                AudioFileFormat::OGG_VORBIS_96,
                AudioFileFormat::MP3_96,
                AudioFileFormat::OGG_VORBIS_160,
                AudioFileFormat::MP3_160,
                AudioFileFormat::MP3_256,
                AudioFileFormat::OGG_VORBIS_320,
                AudioFileFormat::MP3_320,
            ],
            Bitrate::Bitrate160 => [
                AudioFileFormat::OGG_VORBIS_160,
                AudioFileFormat::MP3_160,
                AudioFileFormat::OGG_VORBIS_96,
                AudioFileFormat::MP3_96,
                AudioFileFormat::MP3_256,
                AudioFileFormat::OGG_VORBIS_320,
                AudioFileFormat::MP3_320,
            ],
            Bitrate::Bitrate320 => [
                AudioFileFormat::OGG_VORBIS_320,
                AudioFileFormat::MP3_320,
                AudioFileFormat::MP3_256,
                AudioFileFormat::OGG_VORBIS_160,
                AudioFileFormat::MP3_160,
                AudioFileFormat::OGG_VORBIS_96,
                AudioFileFormat::MP3_96,
            ],
        };

        let (format, file_id) =
            match formats
                .iter()
                .find_map(|format| match audio_item.files.get(format) {
                    Some(&file_id) => Some((*format, file_id)),
                    _ => None,
                }) {
                Some(t) => t,
                None => {
                    warn!(
                        "<{}> is not available in any supported format",
                        audio_item.name
                    );
                    return None;
                }
            };

        let bytes_per_second = self.stream_data_rate(format)?;

        let open = || async {
            let file = AudioFile::open(&self.session, file_id, bytes_per_second).await?;
            // The Ogg decoder probes one maximum-size page at EOF. On
            // slower opens overlap that request with the prefix and key.
            // Never wait for this threshold or speculate on preload hints.
            if self.probe_tail
                && !self.config.passthrough
                && AudioFiles::is_ogg_vorbis(format)
                && started.elapsed() >= Duration::from_millis(80)
            {
                // Fixed header, lacing values and payload.
                file.prefetch_tail(27 + 255 + 255 * 255);
            }
            Ok::<_, Error>(file)
        };
        let prepared =
            prepare_audio(open(), self.session.audio_key().request(track_id, file_id)).await;
        let (mut encrypted_file, key) = match prepared {
            Ok(prepared) => prepared,
            Err(e) => {
                error!("Unable to load encrypted file: {e:?}");
                return None;
            }
        };

        // A corrupt cache entry can require a fresh copy of exactly this file.
        // Keep the key local to this load and restart decryption from byte zero.
        loop {
            let is_cached = encrypted_file.is_cached();

            let stream_loader_controller = encrypted_file.get_stream_loader_controller().ok()?;
            // A cached decode may retry from the network. Keep the sender
            // available until the first actual stream is opened.
            if !is_cached {
                self.stream_tx
                    .take()?
                    .send(stream_loader_controller.clone())
                    .ok()?;
            }

            let key_available = key.is_some();
            let mut decrypted_file = AudioDecrypt::new(key, encrypted_file);

            let is_ogg_vorbis = AudioFiles::is_ogg_vorbis(format);
            let (offset, mut normalisation_data) = if is_ogg_vorbis {
                // Spotify stores normalisation data in a custom Ogg packet instead of Vorbis comments.
                let normalisation_data =
                    NormalisationData::parse_from_ogg(&mut decrypted_file).ok();
                (SPOTIFY_OGG_HEADER_END, normalisation_data)
            } else {
                (0, None)
            };

            let mut audio_file = match Subfile::new(
                decrypted_file,
                offset,
                stream_loader_controller.len() as u64,
            ) {
                Ok(audio_file) => audio_file,
                Err(e) => {
                    error!("PlayerTrackLoader::load_track error opening subfile: {e}");
                    return None;
                }
            };

            if !key_available {
                match plausible_plaintext(&mut audio_file, format) {
                    Ok(true) => (),
                    Ok(false) => {
                        warn!("No audio key and no recognizable {format:?} header");
                        return None;
                    }
                    Err(e) => {
                        warn!("Unable to inspect audio header without a key: {e}");
                        return None;
                    }
                }
            }

            let mut symphonia_decoder = |audio_file, format| {
                SymphoniaDecoder::open(audio_file, format, is_ogg_vorbis.then_some(&self.vorbis))
                    .map(|mut decoder| {
                        // For formats other that Vorbis, we'll try getting normalisation data from
                        // ReplayGain metadata fields, if present.
                        if normalisation_data.is_none() {
                            normalisation_data = decoder.normalisation_data();
                        }
                        Box::new(decoder) as Decoder
                    })
            };

            let mut hint = Hint::new();
            if let Some(mime_type) = AudioFiles::mime_type(format) {
                hint.mime_type(mime_type);
            }

            #[cfg(feature = "passthrough-decoder")]
            let decoder_type = if self.config.passthrough {
                PassthroughDecoder::new(audio_file, format).map(|x| Box::new(x) as Decoder)
            } else {
                symphonia_decoder(audio_file, hint)
            };

            #[cfg(not(feature = "passthrough-decoder"))]
            let decoder_type = { symphonia_decoder(audio_file, hint) };

            let normalisation_data = normalisation_data.unwrap_or_else(|| {
                warn!("Unable to get normalisation data, continuing with defaults.");
                NormalisationData::default()
            });

            let mut decoder = match decoder_type {
                Ok(decoder) => decoder,
                Err(e) if retry_cached_decode(is_cached, key_available) => {
                    warn!("Unable to read cached audio file: {e}. Trying to download it.");

                    match self.session.cache() {
                        Some(cache) => {
                            if cache.remove_file(file_id).is_err() {
                                error!("Error removing file from cache");
                                return None;
                            }
                        }
                        None => {
                            error!("If the audio file is cached, a cache should exist");
                            return None;
                        }
                    }

                    encrypted_file = match open().await {
                        Ok(file) => file,
                        Err(e) => {
                            error!("Unable to reopen encrypted file: {e:?}");
                            return None;
                        }
                    };
                    continue;
                }
                Err(e) => {
                    error!("Unable to read audio file: {e}");
                    return None;
                }
            };

            let duration_ms = audio_item.duration_ms;
            // Normalisation parsing may have moved the cursor even when
            // starting from zero. Keep invalid starts at the beginning.
            let mut seek = |position_ms| {
                let position_ms = if position_ms > duration_ms {
                    warn!(
                        "Invalid start position of {position_ms} ms exceeds track's duration of {duration_ms} ms, starting track from the beginning"
                    );
                    0
                } else {
                    position_ms
                };
                decoder.seek(position_ms)
            };
            let result = if is_cached || self.config.passthrough {
                seek(start.fix_position())
            } else {
                start.seek(&stream_loader_controller, seek)
            };
            let stream_position_ms = match result {
                Ok(new_position_ms) => new_position_ms,
                Err(e) => {
                    error!("PlayerTrackLoader::load_track error seeking to starting position: {e}");
                    return None;
                }
            };

            let is_explicit = audio_item.is_explicit;

            info!("<{}> ({} ms) loaded", audio_item.name, duration_ms);

            return Some(PlayerLoadedTrackData {
                decoder,
                normalisation_data,
                stream_loader_controller,
                audio_item,
                bytes_per_second,
                duration_ms,
                stream_position_ms,
                is_explicit,
            });
        }
    }

    async fn load_local_track(
        &self,
        track_uri: SpotifyUri,
        start: StartPosition,
    ) -> Option<PlayerLoadedTrackData> {
        info!("Loading local file with Spotify URI <{}>", track_uri);

        let SpotifyUri::Local { duration, .. } = track_uri else {
            error!("Unable to determine track duration for local file: not a local file URI");
            return None;
        };

        let entry = self.local_file_lookup.get(&track_uri);

        let Some(path) = entry else {
            error!("Unable to find file path for local file <{track_uri}>");
            return None;
        };

        let src = match File::open(path) {
            Ok(src) => src,
            Err(e) => {
                error!("Failed to open local file: {e}");
                return None;
            }
        };

        let mut hint = Hint::new();
        if let Some(file_extension) = path.extension().and_then(|e| e.to_str()) {
            hint.with_extension(file_extension);
        }

        let decoder = match SymphoniaDecoder::new(src, hint) {
            Ok(decoder) => decoder,
            Err(e) => {
                error!("Error decoding local file: {e}");
                return None;
            }
        };

        let mut decoder = Box::new(decoder);
        let normalisation_data = decoder.normalisation_data().unwrap_or_else(|| {
            warn!("Unable to get normalisation data, continuing with defaults.");
            NormalisationData::default()
        });

        let local_file_metadata = decoder.local_file_metadata().unwrap_or_default();

        let position_ms = start.fix_position();
        let stream_position_ms = match decoder.seek(position_ms) {
            Ok(new_position_ms) => new_position_ms,
            Err(e) => {
                error!(
                    "PlayerTrackLoader::load_local_track error seeking to starting position {position_ms}: {e}"
                );
                return None;
            }
        };

        let file_size = fs::metadata(path).ok()?.len();
        let bytes_per_second = (file_size / duration.as_secs()) as usize;

        let stream_loader_controller = StreamLoaderController::from_local_file(file_size);

        let name = local_file_metadata.name.unwrap_or_default();

        info!("Loaded <{name}> from path <{}>", path.display());

        Some(PlayerLoadedTrackData {
            decoder,
            normalisation_data,
            stream_loader_controller,
            bytes_per_second,
            duration_ms: duration.as_millis() as u32,
            stream_position_ms,
            is_explicit: false,
            audio_item: AudioItem {
                duration_ms: duration.as_millis() as u32,
                uri: track_uri.to_uri().unwrap_or_default(),
                track_id: track_uri,
                files: Default::default(),
                name,
                // We can't get a CoverImage.URL for the track image, applications will have to parse the file metadata themselves using unique_fields.path
                covers: vec![],
                language: local_file_metadata
                    .language
                    .map(|val| vec![val])
                    .unwrap_or_default(),
                is_explicit: false,
                availability: Ok(()),
                alternatives: None,
                unique_fields: UniqueFields::Local {
                    artists: local_file_metadata.artists,
                    album: local_file_metadata.album,
                    album_artists: local_file_metadata.album_artists,
                    number: local_file_metadata.number,
                    disc_number: local_file_metadata.disc_number,
                    path: path.to_path_buf(),
                },
            },
        })
    }
}

// A single pending notification covers all commands and completed loads.
// Keep the token even when the wake races with the player going to sleep.
struct PlayerWake {
    thread: thread::Thread,
    notified: AtomicBool,
}

impl PlayerWake {
    fn current() -> Arc<Self> {
        Arc::new(Self {
            thread: thread::current(),
            notified: AtomicBool::new(false),
        })
    }

    fn wait(&self, timeout: Option<Duration>) {
        // Sink or decoder code may itself park the thread. Keep our own
        // notification bit so consuming the OS token cannot lose a command.
        if !self.notified.swap(false, Ordering::Acquire) {
            match timeout {
                Some(duration) => thread::park_timeout(duration),
                None => thread::park(),
            }
            // Poll all sources again, including on timeout or spurious wake.
            self.notified.swap(false, Ordering::Acquire);
        }
    }
}

impl std::task::Wake for PlayerWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        // Also called by audio callbacks. Never send through a channel,
        // allocate, or take an application lock here.
        if !self.notified.swap(true, Ordering::Release) {
            self.thread.unpark();
        }
    }
}

// Look ahead by one command only on pause. Never wait for a possible
// resume. The caller handles the saved command on the next iteration.
fn poll_command(
    commands: &mut mpsc::UnboundedReceiver<PlayerCommand>,
    next: &mut Option<PlayerCommand>,
    cx: &mut Context<'_>,
) -> Poll<Option<PlayerCommand>> {
    let command = next
        .take()
        .map_or_else(|| commands.poll_recv(cx), |cmd| Poll::Ready(Some(cmd)));
    if matches!(command, Poll::Ready(Some(PlayerCommand::Pause))) {
        if let Poll::Ready(candidate) = commands.poll_recv(cx) {
            *next = candidate;
        }
    }
    command
}

impl PlayerInternal {
    fn run(mut self) {
        let player = PlayerWake::current();
        let waker = std::task::Waker::from(player.clone());
        let mut cx = Context::from_waker(&waker);
        while self.poll(&mut cx).is_pending() {
            if let PlayerState::Playing {
                duration_ms,
                stream_position_ms,
                ..
            } = &self.state
            {
                // Report remaining decoder input, excluding audio already
                // at the sink. The sink owns its device buffering policy.
                let remaining = (*duration_ms != 0).then(|| {
                    Duration::from_millis(u64::from(
                        duration_ms.saturating_sub(*stream_position_ms),
                    ))
                });
                let timeout = self
                    .sink
                    .arm_drain(&waker, remaining)
                    .max(Duration::from_millis(1));
                player.wait(Some(timeout));
            } else {
                player.wait(None);
            }
        }
    }

    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let passthrough = self.config.passthrough;
        let mut next = None;

        loop {
            let mut all_futures_completed_or_not_ready = true;

            // process commands that were sent to us
            let cmd = match poll_command(&mut self.commands, &mut next, cx) {
                Poll::Ready(None) => return Poll::Ready(()), // client has disconnected - shut down.
                Poll::Ready(Some(cmd)) => {
                    all_futures_completed_or_not_ready = false;
                    Some(cmd)
                }
                _ => None,
            };

            if let Some(cmd) = cmd {
                let repoll = matches!(
                    cmd,
                    PlayerCommand::Scrub(..)
                        | PlayerCommand::Preload { .. }
                        | PlayerCommand::Load {
                            replacement: Some(_),
                            ..
                        }
                );
                // Keep both transport events, but avoid cycling a running
                // device if the very next command already resumes playback.
                if matches!(
                    (&cmd, &next),
                    (PlayerCommand::Pause, Some(PlayerCommand::Play))
                ) && self.state.is_playing()
                {
                    self.handle_pause(true);
                } else if let Err(e) = self.handle_command(cmd) {
                    error!("Error handling command: {e}");
                }
                // Re-poll commands before decoding an intermediate packet.
                if repoll {
                    continue;
                }
            }

            // Handle loading of a new track to play
            if let PlayerState::Loading {
                ref mut loader,
                ref track_id,
                start_playback,
                play_request_id,
                ..
            } = self.state
            {
                // The loader may be terminated if we are trying to load the same track
                // as before, and that track failed to open before.
                let track_id = track_id.clone();

                if !loader.as_mut().is_terminated() {
                    match loader.as_mut().poll(cx) {
                        Poll::Ready(Ok(loaded_track)) => {
                            self.start_playback(
                                track_id,
                                play_request_id,
                                loaded_track,
                                start_playback,
                            );
                            if let PlayerState::Loading { .. } = self.state {
                                panic!("The state wasn't changed by start_playback()");
                            }
                        }
                        Poll::Ready(Err(e)) => {
                            error!(
                                "Skipping to next track, unable to load track <{track_id:?}>: {e:?}"
                            );
                            self.send_event(PlayerEvent::Unavailable {
                                track_id,
                                play_request_id,
                            })
                        }
                        Poll::Pending => (),
                    }
                }
            }

            // handle pending preload requests.
            if let PlayerPreload::Loading {
                ref mut loader,
                ref track_id,
                ..
            } = self.preload
            {
                let track_id = track_id.clone();
                match loader.as_mut().poll(cx) {
                    Poll::Ready(Ok(loaded_track)) => {
                        self.send_event(PlayerEvent::Preloading {
                            track_id: track_id.clone(),
                        });
                        self.preload = PlayerPreload::Ready {
                            track_id,
                            loaded_track: Box::new(loaded_track),
                        };
                    }
                    Poll::Ready(Err(_)) => {
                        debug!("Unable to preload {track_id:?}");
                        self.preload = PlayerPreload::None;
                        // Let Spirc know that the track was unavailable.
                        if let PlayerState::Playing {
                            play_request_id, ..
                        }
                        | PlayerState::Paused {
                            play_request_id, ..
                        } = self.state
                        {
                            self.send_event(PlayerEvent::Unavailable {
                                track_id,
                                play_request_id,
                            });
                        }
                    }
                    Poll::Pending => (),
                }
            }

            // A full sink only blocks decoding. A pending command receiver
            // wakes this task immediately, independently of the drain timeout.
            if self.state.is_playing() && self.sink.is_full() {
                if !all_futures_completed_or_not_ready {
                    // poll_recv returned a command. Poll again to register a waker.
                    continue;
                }
                return Poll::Pending;
            }

            if self.state.is_playing() {
                self.ensure_sink_running();
                let player = &mut *self;

                if let PlayerState::Playing {
                    ref track_id,
                    play_request_id,
                    ref mut decoder,
                    normalisation_factor,
                    ref mut stream_position_ms,
                    ref mut reported_nominal_start_time,
                    ref stream_loader_controller,
                    ..
                } = player.state
                {
                    // Register only remote reads. Cache hits and local files
                    // keep the lock-free decoder path.
                    let remote = stream_loader_controller.has_download();
                    if remote {
                        let mut reads = player.reads.lock().unwrap();
                        if !player.commands.is_empty()
                            || player.commands.is_closed()
                            || next.is_some()
                        {
                            continue;
                        }
                        reads.last_seek = None;
                        reads.replacement = None;
                        reads.packet = Some(stream_loader_controller.clone());
                    }
                    let result = decoder.next_packet_with_buffer(&mut player.packet_buffer);
                    if remote {
                        let mut reads = player.reads.lock().unwrap();
                        reads.packet = None;
                        if mem::take(&mut reads.interrupted) {
                            stream_loader_controller.interrupt_reads(false);
                            // A replacement is queued. Neither a partial packet
                            // nor an interrupted read is an end-of-track event.
                            continue;
                        }
                    }
                    let track_id = track_id.clone();
                    match result {
                        Ok(result) => {
                            if let Some((ref packet_position, ref packet)) = result {
                                let new_stream_position_ms = packet_position.position_ms;
                                let expected_position_ms = std::mem::replace(
                                    &mut *stream_position_ms,
                                    new_stream_position_ms,
                                );

                                if !passthrough {
                                    match packet.samples() {
                                        Ok(_) => {
                                            let new_stream_position = Duration::from_millis(
                                                new_stream_position_ms as u64,
                                            );

                                            let now = Instant::now();

                                            // Only notify if we're skipped some packets *or* we are behind.
                                            // If we're ahead it's probably due to a buffer of the backend
                                            // and we're actually in time.
                                            let notify_about_position =
                                                match *reported_nominal_start_time {
                                                    None => true,
                                                    Some(reported_nominal_start_time) => {
                                                        let mut notify = false;

                                                        if packet_position.skipped {
                                                            if let Some(ahead) = new_stream_position
                                                                .checked_sub(Duration::from_millis(
                                                                    expected_position_ms as u64,
                                                                ))
                                                            {
                                                                notify |=
                                                                    ahead >= Duration::from_secs(1)
                                                            }
                                                        }

                                                        if let Some(lag) = now
                                                            .checked_duration_since(
                                                                reported_nominal_start_time,
                                                            )
                                                        {
                                                            if let Some(lag) =
                                                                lag.checked_sub(new_stream_position)
                                                            {
                                                                notify |=
                                                                    lag >= Duration::from_secs(1)
                                                            }
                                                        }

                                                        notify
                                                    }
                                                };

                                            if notify_about_position {
                                                *reported_nominal_start_time =
                                                    now.checked_sub(new_stream_position);
                                                self.send_event(PlayerEvent::PositionCorrection {
                                                    play_request_id,
                                                    track_id: track_id.clone(),
                                                    position_ms: new_stream_position_ms,
                                                });
                                            }

                                            if let Some(interval) =
                                                self.config.position_update_interval
                                            {
                                                let last_progress_update_since_ms =
                                                    now.duration_since(self.last_progress_update);

                                                if last_progress_update_since_ms > interval {
                                                    self.last_progress_update = now;
                                                    self.send_event(PlayerEvent::PositionChanged {
                                                        play_request_id,
                                                        track_id,
                                                        position_ms: new_stream_position_ms,
                                                    });
                                                }
                                            }
                                        }
                                        Err(e) => {
                                            error!(
                                                "Skipping to next track, unable to decode samples for track <{track_id:?}>: {e:?}"
                                            );
                                            self.send_event(PlayerEvent::EndOfTrack {
                                                track_id,
                                                play_request_id,
                                            })
                                        }
                                    }
                                }
                            }

                            self.handle_packet(result, normalisation_factor);
                        }
                        Err(e) => {
                            error!(
                                "Skipping to next track, unable to get next packet for track <{track_id:?}>: {e:?}"
                            );
                            self.send_event(PlayerEvent::EndOfTrack {
                                track_id,
                                play_request_id,
                            })
                        }
                    }
                } else {
                    panic!("PlayerInternal poll: Invalid PlayerState");
                };
            }

            if let PlayerState::Playing {
                ref track_id,
                play_request_id,
                duration_ms,
                stream_position_ms,
                ref mut stream_loader_controller,
                ref mut suggested_to_preload_next_track,
                ..
            }
            | PlayerState::Paused {
                ref track_id,
                play_request_id,
                duration_ms,
                stream_position_ms,
                ref mut stream_loader_controller,
                ref mut suggested_to_preload_next_track,
                ..
            } = self.state
            {
                let track_id = track_id.clone();

                if (!*suggested_to_preload_next_track)
                    && ((duration_ms as i64 - stream_position_ms as i64)
                        < PRELOAD_NEXT_TRACK_BEFORE_END_DURATION_MS as i64)
                    && stream_loader_controller.range_to_end_available()
                {
                    *suggested_to_preload_next_track = true;
                    self.send_event(PlayerEvent::TimeToPreloadNextTrack {
                        track_id,
                        play_request_id,
                    });
                }
            }

            if (!self.state.is_playing()) && all_futures_completed_or_not_ready {
                return Poll::Pending;
            }
        }
    }
}

impl PlayerInternal {
    fn ensure_sink_running(&mut self) {
        if self.sink_status != SinkStatus::Running {
            trace!("== Starting sink ==");
            if let Some(callback) = &mut self.sink_event_callback {
                callback(SinkStatus::Running);
            }
            match self.sink.start() {
                Ok(()) => self.sink_status = SinkStatus::Running,
                Err(e) => {
                    error!("{e}");
                    self.handle_pause(false);
                }
            }
        }
    }

    fn ensure_sink_stopped(&mut self, reason: SinkStop) {
        let temporarily = matches!(reason, SinkStop::Reopen);
        match self.sink_status {
            SinkStatus::Running => {
                trace!("== Stopping sink ==");
                let result = match reason {
                    SinkStop::Pause => self.sink.pause(),
                    SinkStop::Stop | SinkStop::Reopen => self.sink.stop(),
                };
                match result {
                    Ok(()) => {
                        self.sink_status = if temporarily {
                            SinkStatus::TemporarilyClosed
                        } else {
                            SinkStatus::Closed
                        };
                        if let Some(callback) = &mut self.sink_event_callback {
                            callback(self.sink_status);
                        }
                    }
                    Err(e) => panic!("Failed to stop audio sink: {e}"),
                }
            }
            SinkStatus::TemporarilyClosed => {
                if !temporarily {
                    self.sink_status = SinkStatus::Closed;
                    if let Some(callback) = &mut self.sink_event_callback {
                        callback(SinkStatus::Closed);
                    }
                }
            }
            SinkStatus::Closed => (),
        }
    }

    fn handle_player_stop(&mut self) {
        // Explicit stop also ends speculative work, even if the only
        // pending item was a preload. Pause and automatic loads retain it.
        self.preload = PlayerPreload::None;
        match self.state {
            PlayerState::Playing {
                ref track_id,
                play_request_id,
                ..
            }
            | PlayerState::Paused {
                ref track_id,
                play_request_id,
                ..
            }
            | PlayerState::EndOfTrack {
                ref track_id,
                play_request_id,
                ..
            }
            | PlayerState::Loading {
                ref track_id,
                play_request_id,
                ..
            } => {
                let track_id = track_id.clone();

                self.ensure_sink_stopped(SinkStop::Stop);
                self.send_event(PlayerEvent::Stopped {
                    track_id,
                    play_request_id,
                });
                self.packet_buffer = Vec::new();
                self.state = PlayerState::Stopped;
                self.vorbis = VorbisPool::default();
            }
            PlayerState::Stopped => (),
            PlayerState::Invalid => {
                panic!("PlayerInternal::handle_player_stop in invalid state")
            }
        }
    }

    fn handle_play(&mut self) {
        match self.state {
            PlayerState::Paused {
                ref track_id,
                play_request_id,
                stream_position_ms,
                ref stream_loader_controller,
                ..
            } => {
                let track_id = track_id.clone();

                stream_loader_controller.set_paused(false);
                stream_loader_controller.prime_playback();
                self.state.paused_to_playing();
                self.send_event(PlayerEvent::Playing {
                    track_id,
                    play_request_id,
                    position_ms: stream_position_ms,
                });
                self.ensure_sink_running();
            }
            PlayerState::Loading {
                ref mut start_playback,
                ..
            } => {
                *start_playback = true;
            }
            _ => error!("Player::play called from invalid state: {:?}", self.state),
        }
    }

    fn handle_pause(&mut self, resume_queued: bool) {
        match self.state {
            PlayerState::Paused { .. } => self.ensure_sink_stopped(SinkStop::Pause),
            PlayerState::Playing {
                ref track_id,
                play_request_id,
                stream_position_ms,
                ref stream_loader_controller,
                ..
            } => {
                let track_id = track_id.clone();

                // Keep the current download and any requested buffer. Once
                // those finish, pause automatic backfill until play resumes.
                if !resume_queued {
                    stream_loader_controller.set_paused(true);
                }
                self.state.playing_to_paused();

                if !resume_queued {
                    self.ensure_sink_stopped(SinkStop::Pause);
                }
                self.send_event(PlayerEvent::Paused {
                    track_id,
                    play_request_id,
                    position_ms: stream_position_ms,
                });
            }
            PlayerState::Loading {
                ref mut start_playback,
                ..
            } => {
                *start_playback = false;
                // A gapless transition can leave the previous sink running.
                // Pausing here must still restart the device on the next play.
                self.ensure_sink_stopped(SinkStop::Pause);
            }
            PlayerState::EndOfTrack { .. } => self.ensure_sink_stopped(SinkStop::Pause),
            _ => error!("Player::pause called from invalid state: {:?}", self.state),
        }
    }

    fn handle_packet(
        &mut self,
        packet: Option<(AudioPacketPosition, AudioPacket)>,
        normalisation_factor: f64,
    ) {
        match packet {
            Some((_, mut packet)) => {
                if !packet.is_empty() {
                    if let AudioPacket::Samples(ref mut data) = packet {
                        // Get the volume for the packet. In the case of hardware volume control
                        // this will always be 1.0 (no change).
                        let volume = self.volume_getter.attenuation_factor();

                        // For the basic normalisation method, a normalisation factor of 1.0
                        // indicates that there is nothing to normalise (all samples should pass
                        // unaltered). For the dynamic method, there may still be peaks that we
                        // want to shave off.
                        //
                        // No matter the case we apply volume attenuation last if there is any.
                        match (self.config.normalisation, self.config.normalisation_method) {
                            (false, _) => {
                                if volume < 1.0 {
                                    for sample in data.iter_mut() {
                                        *sample *= volume;
                                    }
                                }
                            }
                            (true, NormalisationMethod::Dynamic) => {
                                // zero-cost shorthands
                                let threshold_db = self.config.normalisation_threshold_dbfs;
                                let knee_db = self.config.normalisation_knee_db;
                                let attack_cf = self.config.normalisation_attack_cf;
                                let release_cf = self.config.normalisation_release_cf;

                                for sample in data.iter_mut() {
                                    // Feedforward limiter in the log domain
                                    // After: Giannoulis, D., Massberg, M., & Reiss, J.D. (2012).
                                    // Digital Dynamic Range Compressor Design—A Tutorial and
                                    // Analysis. Journal of The Audio Engineering Society, 60,
                                    // 399-408.

                                    // This implementation assumes audio is stereo.

                                    // step 0: apply gain stage
                                    *sample *= normalisation_factor;

                                    // step 1-4: half-wave rectification and conversion into dB, and
                                    // gain computer with soft knee and subtractor
                                    let limiter_db = {
                                        // Add slight DC offset. Some samples are silence, which is
                                        // -inf dB and gets the limiter stuck. Adding a small
                                        // positive offset prevents this.
                                        *sample += f64::MIN_POSITIVE;

                                        let bias_db = ratio_to_db(sample.abs()) - threshold_db;
                                        let knee_boundary_db = bias_db * 2.0;
                                        if knee_boundary_db < -knee_db {
                                            0.0
                                        } else if knee_boundary_db.abs() <= knee_db {
                                            let term = knee_boundary_db + knee_db;
                                            term * term * self.normalisation_knee_factor
                                        } else {
                                            bias_db
                                        }
                                    };

                                    // track left/right channel
                                    let channel = self.normalisation_channel;
                                    self.normalisation_channel ^= 1;

                                    // step 5: smooth, decoupled peak detector for each channel
                                    // Use direct references to reduce repeated array indexing
                                    let integrator = &mut self.normalisation_integrators[channel];
                                    let peak = &mut self.normalisation_peaks[channel];

                                    *integrator = f64::max(
                                        limiter_db,
                                        release_cf * *integrator + (1.0 - release_cf) * limiter_db,
                                    );
                                    *peak = attack_cf * *peak + (1.0 - attack_cf) * *integrator;

                                    // steps 6-8: conversion into level and multiplication into gain
                                    // stage. Find maximum peak across both channels to couple the
                                    // gain and maintain stereo imaging.
                                    let max_peak = f64::max(
                                        self.normalisation_peaks[0],
                                        self.normalisation_peaks[1],
                                    );
                                    *sample *= db_to_ratio(-max_peak) * volume;
                                }
                            }
                            (true, NormalisationMethod::Basic) => {
                                if normalisation_factor < 1.0 || volume < 1.0 {
                                    for sample in data.iter_mut() {
                                        *sample *= normalisation_factor * volume;
                                    }
                                }
                            }
                        }
                    }

                    match self.sink.write_reusable(packet, &mut self.converter) {
                        Ok(Some(mut samples)) => {
                            samples.clear();
                            self.packet_buffer = samples;
                        }
                        Ok(None) => (),
                        Err(e) => {
                            error!("{e}");
                            self.handle_pause(false);
                        }
                    }
                } else if let AudioPacket::Samples(samples) = packet {
                    // Vorbis can begin with an empty priming packet.
                    self.packet_buffer = samples;
                }
            }

            None => {
                self.state.playing_to_end_of_track();
                if let PlayerState::EndOfTrack {
                    ref track_id,
                    play_request_id,
                    ..
                } = self.state
                {
                    self.send_event(PlayerEvent::EndOfTrack {
                        track_id: track_id.clone(),
                        play_request_id,
                    })
                } else {
                    panic!("PlayerInternal handle_packet: Invalid PlayerState");
                }
            }
        }
    }

    fn start_playback(
        &mut self,
        track_id: SpotifyUri,
        play_request_id: u64,
        loaded_track: PlayerLoadedTrackData,
        start_playback: bool,
    ) {
        // A preload can sit unused for minutes. Keep its probe ranges,
        // but only let the selected item start background read-ahead.
        loaded_track
            .stream_loader_controller
            .set_paused(!start_playback);
        loaded_track.stream_loader_controller.set_stream_mode();
        let audio_item = Box::new(loaded_track.audio_item.clone());

        self.send_event(PlayerEvent::TrackChanged { audio_item });

        let position_ms = loaded_track.stream_position_ms;

        let mut config = self.config.clone();
        if config.normalisation_type == NormalisationType::Auto {
            if self.auto_normalise_as_album {
                config.normalisation_type = NormalisationType::Album;
            } else {
                config.normalisation_type = NormalisationType::Track;
            }
        };
        let normalisation_factor =
            NormalisationData::get_factor(&config, loaded_track.normalisation_data);

        if start_playback {
            loaded_track.stream_loader_controller.prime_playback();
            self.ensure_sink_running();
            self.send_event(PlayerEvent::Playing {
                track_id: track_id.clone(),
                play_request_id,
                position_ms,
            });

            self.state = PlayerState::Playing {
                track_id,
                play_request_id,
                decoder: loaded_track.decoder,
                audio_item: loaded_track.audio_item,
                normalisation_data: loaded_track.normalisation_data,
                normalisation_factor,
                stream_loader_controller: loaded_track.stream_loader_controller,
                duration_ms: loaded_track.duration_ms,
                bytes_per_second: loaded_track.bytes_per_second,
                stream_position_ms: loaded_track.stream_position_ms,
                reported_nominal_start_time: Instant::now()
                    .checked_sub(Duration::from_millis(position_ms as u64)),
                suggested_to_preload_next_track: false,
                is_explicit: loaded_track.is_explicit,
            };
        } else {
            self.ensure_sink_stopped(SinkStop::Stop);

            self.state = PlayerState::Paused {
                track_id: track_id.clone(),
                play_request_id,
                decoder: loaded_track.decoder,
                audio_item: loaded_track.audio_item,
                normalisation_data: loaded_track.normalisation_data,
                normalisation_factor,
                stream_loader_controller: loaded_track.stream_loader_controller,
                duration_ms: loaded_track.duration_ms,
                bytes_per_second: loaded_track.bytes_per_second,
                stream_position_ms: loaded_track.stream_position_ms,
                suggested_to_preload_next_track: false,
                is_explicit: loaded_track.is_explicit,
            };

            self.send_event(PlayerEvent::Paused {
                track_id,
                play_request_id,
                position_ms,
            });
        }
    }

    fn handle_command_load(
        &mut self,
        track_id: SpotifyUri,
        play_request_id_option: Option<u64>,
        replacement: Option<&ReadCancellation>,
        play: bool,
        position_ms: u32,
    ) -> PlayerResult {
        let play_request_id = play_request_id_option.unwrap_or_else(|| {
            // A seek while loading continues the same selection. Re-announcing
            // its ID could consume the next queued selection in FIFO clients.
            let play_request_id = self.play_request_id_generator.get();
            self.send_event(PlayerEvent::PlayRequestIdChanged { play_request_id });
            play_request_id
        });

        // Consumers match request IDs to intents in FIFO order, even when
        // they have already replaced this selection. Skip only the work.
        if replacement.is_some_and(|load| load.cancelled.load(Ordering::Acquire)) {
            return Ok(());
        }
        let reposition = |decoder: &mut Decoder,
                          stream: &StreamLoaderController|
         -> Result<Option<u32>, Error> {
            if replacement.is_some_and(|load| !load.begin(Some(stream))) {
                return Ok(None);
            }
            let result = decoder.seek(position_ms);
            if replacement.is_some_and(ReadCancellation::finish) {
                return Ok(None);
            }
            Ok(Some(result?))
        };

        if !self.config.gapless {
            self.ensure_sink_stopped(if play {
                SinkStop::Reopen
            } else {
                SinkStop::Stop
            });
        }

        if matches!(self.state, PlayerState::Invalid) {
            return Err(Error::internal(format!(
                "Player::handle_command_load called from invalid state: {:?}",
                self.state
            )));
        }

        // Now we check at different positions whether we already have a pre-loaded version
        // of this track somewhere. If so, use it and return.

        // Check if there's a matching loaded track in the EndOfTrack player state.
        // This is the case if we're repeating the same track again.
        if let PlayerState::EndOfTrack {
            track_id: previous_track_id,
            loaded_track,
            ..
        } = &mut self.state
        {
            if *previous_track_id == track_id {
                // Leave a usable state in place if the reposition is interrupted.
                if replacement.is_some() || position_ms != loaded_track.stream_position_ms {
                    let Some(at) = reposition(
                        &mut loaded_track.decoder,
                        &loaded_track.stream_loader_controller,
                    )?
                    else {
                        return Ok(());
                    };
                    loaded_track.stream_position_ms = at;
                }
                let loaded_track = match mem::replace(&mut self.state, PlayerState::Invalid) {
                    PlayerState::EndOfTrack { loaded_track, .. } => loaded_track,
                    _ => {
                        return Err(Error::internal(format!(
                            "PlayerInternal::handle_command_load repeating the same track: invalid state: {:?}",
                            self.state
                        )));
                    }
                };

                self.preload = PlayerPreload::None;
                self.start_playback(track_id, play_request_id, loaded_track, play);
                if let PlayerState::Invalid = self.state {
                    return Err(Error::internal(format!(
                        "PlayerInternal::handle_command_load repeating the same track: start_playback() did not transition to valid player state: {:?}",
                        self.state
                    )));
                }
                return Ok(());
            }
        }

        // Check if we are already playing the track. If so, just do a seek and update our info.
        if let PlayerState::Playing {
            track_id: ref current_track_id,
            ref mut stream_position_ms,
            ref mut decoder,
            ref stream_loader_controller,
            ..
        }
        | PlayerState::Paused {
            track_id: ref current_track_id,
            ref mut stream_position_ms,
            ref mut decoder,
            ref stream_loader_controller,
            ..
        } = self.state
        {
            if *current_track_id == track_id {
                // we can use the current decoder. Ensure it's at the correct position.
                // An interrupted scrub can leave the decoder away from its
                // last reported position. Explicit replay must reposition.
                if replacement.is_some() || position_ms != *stream_position_ms {
                    let Some(at) = reposition(decoder, stream_loader_controller)? else {
                        return Ok(());
                    };
                    *stream_position_ms = at;
                }

                // Move the info from the current state into a PlayerLoadedTrackData so we can use
                // the usual code path to start playback.
                let old_state = mem::replace(&mut self.state, PlayerState::Invalid);

                if let PlayerState::Playing {
                    stream_position_ms,
                    decoder,
                    audio_item,
                    stream_loader_controller,
                    bytes_per_second,
                    duration_ms,
                    normalisation_data,
                    is_explicit,
                    ..
                }
                | PlayerState::Paused {
                    stream_position_ms,
                    decoder,
                    audio_item,
                    stream_loader_controller,
                    bytes_per_second,
                    duration_ms,
                    normalisation_data,
                    is_explicit,
                    ..
                } = old_state
                {
                    let loaded_track = PlayerLoadedTrackData {
                        decoder,
                        normalisation_data,
                        stream_loader_controller,
                        audio_item,
                        bytes_per_second,
                        duration_ms,
                        stream_position_ms,
                        is_explicit,
                    };

                    self.preload = PlayerPreload::None;
                    self.start_playback(track_id, play_request_id, loaded_track, play);

                    if let PlayerState::Invalid = self.state {
                        return Err(Error::internal(format!(
                            "PlayerInternal::handle_command_load already playing this track: start_playback() did not transition to valid player state: {:?}",
                            self.state
                        )));
                    }

                    return Ok(());
                } else {
                    return Err(Error::internal(format!(
                        "PlayerInternal::handle_command_load already playing this track: invalid state: {:?}",
                        self.state
                    )));
                }
            }
        }

        // Check if the requested track has been preloaded already. If so use the preloaded data.
        if let PlayerPreload::Ready {
            track_id: loaded_track_id,
            ..
        } = &self.preload
        {
            if track_id == *loaded_track_id {
                let preload = std::mem::replace(&mut self.preload, PlayerPreload::None);
                if let PlayerPreload::Ready {
                    track_id,
                    mut loaded_track,
                } = preload
                {
                    if position_ms != loaded_track.stream_position_ms {
                        let Some(at) = reposition(
                            &mut loaded_track.decoder,
                            &loaded_track.stream_loader_controller,
                        )?
                        else {
                            return Ok(());
                        };
                        loaded_track.stream_position_ms = at;
                    }
                    self.start_playback(track_id, play_request_id, *loaded_track, play);
                    return Ok(());
                } else {
                    return Err(Error::internal(format!(
                        "PlayerInternal::handle_command_loading preloaded track: invalid state: {:?}",
                        self.state
                    )));
                }
            }
        }

        self.send_event(PlayerEvent::Loading {
            track_id: track_id.clone(),
            play_request_id,
            position_ms,
        });

        // Preserve the selection event even if the worker can be reused.
        if self
            .state
            .reuse_loading(&track_id, position_ms, play_request_id, play)
        {
            self.preload = PlayerPreload::None;
            return Ok(());
        }

        let (loader, start) = match mem::replace(&mut self.preload, PlayerPreload::None) {
            PlayerPreload::Loading {
                track_id: pending,
                start,
                loader,
            } if pending == track_id && start.retarget(position_ms) => (loader, start),
            _ => self.load_track(track_id.clone(), position_ms, LoadKind::Playback),
        };

        // Set ourselves to a loading state.
        self.state = PlayerState::Loading {
            track_id,
            play_request_id,
            start_playback: play,
            start: Some(start),
            loader,
        };

        Ok(())
    }

    fn handle_command_preload(&mut self, track_id: SpotifyUri) {
        debug!("Preloading track");
        if let PlayerPreload::Loading {
            track_id: pending, ..
        }
        | PlayerPreload::Ready {
            track_id: pending, ..
        } = &self.preload
        {
            if pending == &track_id {
                return;
            }
            self.preload = PlayerPreload::None;
        }

        if !self.state.covers_preload(&track_id) {
            let (loader, start) = self.load_track(track_id.clone(), 0, LoadKind::Preload);
            self.preload = PlayerPreload::Loading {
                track_id,
                start,
                loader,
            }
        }
    }

    fn handle_command_seek(
        &mut self,
        position_ms: u32,
        scrub: Option<&ReadCancellation>,
    ) -> PlayerResult {
        // Serialize the cut with writes. Discarding from the caller after
        // enqueueing the command could also erase the first post-seek PCM.
        if matches!(
            self.state,
            PlayerState::Playing { .. } | PlayerState::Paused { .. } | PlayerState::Loading { .. }
        ) {
            self.sink.discard_pending();
        }

        // Retarget pending preparation if possible, otherwise replace it.
        if let PlayerState::Loading {
            ref track_id,
            play_request_id,
            start_playback,
            ..
        } = self.state
        {
            return self.handle_command_load(
                track_id.clone(),
                Some(play_request_id),
                None,
                start_playback,
                position_ms,
            );
        }

        if let Some(decoder) = self.state.decoder() {
            let result = decoder.seek(position_ms);
            if scrub.is_some_and(|s| s.cancelled.load(Ordering::Acquire)) {
                return Ok(());
            }
            match result {
                Ok(new_position_ms) => {
                    if let PlayerState::Playing {
                        ref mut stream_position_ms,
                        ref track_id,
                        play_request_id,
                        ..
                    }
                    | PlayerState::Paused {
                        ref mut stream_position_ms,
                        ref track_id,
                        play_request_id,
                        ..
                    } = self.state
                    {
                        *stream_position_ms = new_position_ms;

                        self.send_event(PlayerEvent::Seeked {
                            play_request_id,
                            track_id: track_id.clone(),
                            position_ms: new_position_ms,
                        });
                    }
                }
                Err(e) => error!("PlayerInternal::handle_command_seek error: {e}"),
            }
        } else {
            error!("Player::seek called from invalid state: {:?}", self.state);
        }

        // ensure we have a bit of a buffer of downloaded data
        self.preload_data_before_playback()?;

        if let PlayerState::Playing {
            ref mut reported_nominal_start_time,
            ..
        } = self.state
        {
            *reported_nominal_start_time =
                Instant::now().checked_sub(Duration::from_millis(position_ms as u64));
        }

        Ok(())
    }

    fn handle_command(&mut self, cmd: PlayerCommand) -> PlayerResult {
        debug!("command={cmd:?}");
        match cmd {
            PlayerCommand::Load {
                replacement,
                track_id,
                play,
                position_ms,
            } => {
                if replacement.is_some() {
                    self.sink.discard_pending();
                }
                self.handle_command_load(
                    track_id,
                    None,
                    replacement.as_deref(),
                    play,
                    position_ms,
                )?;
            }

            PlayerCommand::Preload { track_id } => self.handle_command_preload(track_id),

            PlayerCommand::Seek(position_ms) => self.handle_command_seek(position_ms, None)?,
            PlayerCommand::Scrub(position, seek) => {
                let stream = match &self.state {
                    PlayerState::Playing {
                        stream_loader_controller,
                        ..
                    }
                    | PlayerState::Paused {
                        stream_loader_controller,
                        ..
                    } => Some(stream_loader_controller),
                    _ => None,
                };
                if seek.begin(stream) {
                    let result = self.handle_command_seek(position, Some(&seek));
                    if !seek.finish() {
                        result?;
                    }
                }
            }

            PlayerCommand::Play => self.handle_play(),

            PlayerCommand::Pause => self.handle_pause(false),

            PlayerCommand::Stop => self.handle_player_stop(),
            PlayerCommand::StopReplacing => {
                self.sink.discard_pending();
                self.ensure_sink_stopped(SinkStop::Pause);
                self.handle_player_stop();
            }

            PlayerCommand::SetSession(session) => {
                // Never promote work started with the previous credentials.
                self.preload = PlayerPreload::None;
                if let PlayerState::Loading { start, .. } = &mut self.state {
                    *start = None;
                }
                self.session = session;
            }

            PlayerCommand::AddEventSender(sender) => self.event_senders.push(sender),

            PlayerCommand::SetSinkEventCallback(callback) => self.sink_event_callback = callback,

            PlayerCommand::EmitVolumeChangedEvent(volume) => {
                self.send_event(PlayerEvent::VolumeChanged { volume })
            }

            PlayerCommand::EmitRepeatChangedEvent { context, track } => {
                self.send_event(PlayerEvent::RepeatChanged { context, track })
            }

            PlayerCommand::EmitShuffleChangedEvent(shuffle) => {
                self.send_event(PlayerEvent::ShuffleChanged { shuffle })
            }

            PlayerCommand::EmitAutoPlayChangedEvent(auto_play) => {
                self.send_event(PlayerEvent::AutoPlayChanged { auto_play })
            }

            PlayerCommand::EmitSessionClientChangedEvent {
                client_id,
                client_name,
                client_brand_name,
                client_model_name,
            } => self.send_event(PlayerEvent::SessionClientChanged {
                client_id,
                client_name,
                client_brand_name,
                client_model_name,
            }),

            PlayerCommand::EmitSessionConnectedEvent {
                connection_id,
                user_name,
            } => self.send_event(PlayerEvent::SessionConnected {
                connection_id,
                user_name,
            }),

            PlayerCommand::EmitSessionDisconnectedEvent {
                connection_id,
                user_name,
            } => self.send_event(PlayerEvent::SessionDisconnected {
                connection_id,
                user_name,
            }),

            PlayerCommand::SetAutoNormaliseAsAlbum(setting) => {
                self.auto_normalise_as_album = setting
            }

            PlayerCommand::EmitFilterExplicitContentChangedEvent(filter) => {
                self.send_event(PlayerEvent::FilterExplicitContentChanged { filter });

                if filter {
                    if let PlayerState::Playing {
                        ref track_id,
                        play_request_id,
                        is_explicit,
                        ..
                    }
                    | PlayerState::Paused {
                        ref track_id,
                        play_request_id,
                        is_explicit,
                        ..
                    } = self.state
                    {
                        let track_id = track_id.clone();

                        if is_explicit {
                            warn!(
                                "Currently loaded track is explicit, which client setting forbids -- skipping to next track."
                            );
                            self.send_event(PlayerEvent::EndOfTrack {
                                track_id,
                                play_request_id,
                            })
                        }
                    }
                }
            }
        };

        Ok(())
    }

    fn send_event(&mut self, event: PlayerEvent) {
        self.event_senders
            .retain(|sender| sender.send(event.clone()).is_ok());
    }

    fn load_track(
        &mut self,
        spotify_uri: SpotifyUri,
        position_ms: u32,
        kind: LoadKind,
    ) -> (TrackLoader, StartPosition) {
        let (stream_tx, stream_rx) = oneshot::channel();
        let mut pending = PendingStream(Some(stream_rx));
        let mut loader = PlayerTrackLoader {
            // Replacing a pending load is the strongest indication that
            // another skip might arrive before the decoder needs its tail.
            probe_tail: matches!(kind, LoadKind::Playback)
                && !matches!(self.state, PlayerState::Loading { .. }),
            vorbis: self.vorbis.clone(),
            stream_tx: Some(stream_tx),
            session: self.session.clone(),
            config: self.config.clone(),
            local_file_lookup: self.local_file_lookup.clone(),
        };

        let start = StartPosition::new(position_ms);
        let target = start.clone();
        let result = self.preparation.submit(kind, move || async move {
            loader.load_track(spotify_uri, target).await
        });
        let future = async move {
            let data = result.await?;
            pending.handoff();
            Ok(data)
        }
        .fuse();
        (Box::pin(future), start)
    }

    fn preload_data_before_playback(&mut self) -> PlayerResult {
        if let PlayerState::Playing {
            bytes_per_second,
            ref mut stream_loader_controller,
            ..
        } = self.state
        {
            // Resume after the short buffer is ready while the rest downloads.
            let params = AudioFetchParams::get();
            let bytes =
                |duration: Duration| (duration.as_secs_f32() * bytes_per_second as f32) as usize;
            stream_loader_controller.fetch_next_and_wait(
                bytes(params.read_ahead_during_playback),
                bytes(params.read_ahead_before_playback),
            )
        } else {
            Ok(())
        }
    }
}

impl fmt::Debug for PlayerCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PlayerCommand::Load {
                track_id,
                play,
                position_ms,
                ..
            } => f
                .debug_tuple("Load")
                .field(&track_id)
                .field(&play)
                .field(&position_ms)
                .finish(),
            PlayerCommand::Preload { track_id } => {
                f.debug_tuple("Preload").field(&track_id).finish()
            }
            PlayerCommand::Play => f.debug_tuple("Play").finish(),
            PlayerCommand::Pause => f.debug_tuple("Pause").finish(),
            PlayerCommand::Stop => f.debug_tuple("Stop").finish(),
            PlayerCommand::StopReplacing => f.debug_tuple("StopReplacing").finish(),
            PlayerCommand::Scrub(position, _) => f.debug_tuple("Scrub").field(&position).finish(),
            PlayerCommand::Seek(position) => f.debug_tuple("Seek").field(&position).finish(),
            PlayerCommand::SetSession(_) => f.debug_tuple("SetSession").finish(),
            PlayerCommand::AddEventSender(_) => f.debug_tuple("AddEventSender").finish(),
            PlayerCommand::SetSinkEventCallback(_) => {
                f.debug_tuple("SetSinkEventCallback").finish()
            }
            PlayerCommand::EmitVolumeChangedEvent(volume) => f
                .debug_tuple("EmitVolumeChangedEvent")
                .field(&volume)
                .finish(),
            PlayerCommand::SetAutoNormaliseAsAlbum(setting) => f
                .debug_tuple("SetAutoNormaliseAsAlbum")
                .field(&setting)
                .finish(),
            PlayerCommand::EmitFilterExplicitContentChangedEvent(filter) => f
                .debug_tuple("EmitFilterExplicitContentChangedEvent")
                .field(&filter)
                .finish(),
            PlayerCommand::EmitSessionConnectedEvent {
                connection_id,
                user_name,
            } => f
                .debug_tuple("EmitSessionConnectedEvent")
                .field(&connection_id)
                .field(&user_name)
                .finish(),
            PlayerCommand::EmitSessionDisconnectedEvent {
                connection_id,
                user_name,
            } => f
                .debug_tuple("EmitSessionDisconnectedEvent")
                .field(&connection_id)
                .field(&user_name)
                .finish(),
            PlayerCommand::EmitSessionClientChangedEvent {
                client_id,
                client_name,
                client_brand_name,
                client_model_name,
            } => f
                .debug_tuple("EmitSessionClientChangedEvent")
                .field(&client_id)
                .field(&client_name)
                .field(&client_brand_name)
                .field(&client_model_name)
                .finish(),
            PlayerCommand::EmitShuffleChangedEvent(shuffle) => f
                .debug_tuple("EmitShuffleChangedEvent")
                .field(&shuffle)
                .finish(),
            PlayerCommand::EmitRepeatChangedEvent { context, track } => f
                .debug_tuple("EmitRepeatChangedEvent")
                .field(&context)
                .field(&track)
                .finish(),
            PlayerCommand::EmitAutoPlayChangedEvent(auto_play) => f
                .debug_tuple("EmitAutoPlayChangedEvent")
                .field(&auto_play)
                .finish(),
        }
    }
}

impl fmt::Debug for PlayerState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        use PlayerState::*;
        match self {
            Stopped => f.debug_struct("Stopped").finish(),
            Loading {
                track_id,
                play_request_id,
                ..
            } => f
                .debug_struct("Loading")
                .field("track_id", &track_id)
                .field("play_request_id", &play_request_id)
                .finish(),
            Paused {
                track_id,
                play_request_id,
                ..
            } => f
                .debug_struct("Paused")
                .field("track_id", &track_id)
                .field("play_request_id", &play_request_id)
                .finish(),
            Playing {
                track_id,
                play_request_id,
                ..
            } => f
                .debug_struct("Playing")
                .field("track_id", &track_id)
                .field("play_request_id", &play_request_id)
                .finish(),
            EndOfTrack {
                track_id,
                play_request_id,
                ..
            } => f
                .debug_struct("EndOfTrack")
                .field("track_id", &track_id)
                .field("play_request_id", &play_request_id)
                .finish(),
            Invalid => f.debug_struct("Invalid").finish(),
        }
    }
}

struct Subfile<T: Read + Seek> {
    stream: T,
    offset: u64,
    length: u64,
    position: u64,
}

impl<T: Read + Seek> Subfile<T> {
    pub fn new(mut stream: T, offset: u64, length: u64) -> Result<Subfile<T>, io::Error> {
        let target = SeekFrom::Start(offset);
        stream.seek(target)?;

        Ok(Subfile {
            stream,
            offset,
            // The decoder sees only the payload. Treat a truncated header
            // as an empty stream so the cached decode retry still runs.
            length: length.saturating_sub(offset),
            position: 0,
        })
    }
}

impl<T: Read + Seek> Read for Subfile<T> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let read = self.stream.read(buf)?;
        self.position += read as u64;
        Ok(read)
    }
}

impl<T: Read + Seek> Seek for Subfile<T> {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        let target = match pos {
            SeekFrom::Start(position) => Some(position),
            SeekFrom::End(delta) => self.length.checked_add_signed(delta),
            SeekFrom::Current(delta) => self.position.checked_add_signed(delta),
        }
        .and_then(|position| self.offset.checked_add(position))
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid payload seek"))?;

        self.position = self
            .stream
            .seek(SeekFrom::Start(target))?
            .checked_sub(self.offset)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "seek before payload"))?;
        Ok(self.position)
    }
}

impl<R> MediaSource for Subfile<R>
where
    R: Read + Seek + Send + Sync,
{
    fn is_seekable(&self) -> bool {
        true
    }

    fn byte_len(&self) -> Option<u64> {
        Some(self.length)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn changing_a_start_keeps_only_the_latest_seek_and_seals_the_result() {
        let start = StartPosition::new(0);
        let stream = StreamLoaderController::from_local_file(100);
        assert!(start.retarget(10));
        let mut attempts = Vec::new();
        let result = start.seek(&stream, |target| {
            attempts.push(target);
            match attempts.len() {
                1 => {
                    assert!(start.retarget(20));
                    assert!(start.retarget(30));
                    Err("interrupted")
                }
                2 => {
                    // An interrupted seek can also return a stale success.
                    assert!(start.retarget(40));
                    assert!(start.retarget(30));
                    Ok(0)
                }
                _ => {
                    assert!(start.retarget(target));
                    Ok(target)
                }
            }
        });
        assert_eq!(attempts, [10, 30, 30]);
        assert_eq!(result, Ok(30));
        assert!(start.retarget(30));
        assert!(!start.retarget(40));
    }

    #[test]
    fn start_position_does_not_hide_real_seek_errors_or_retarget_local_reads() {
        let start = StartPosition::new(123);
        let stream = StreamLoaderController::from_local_file(100);
        assert_eq!(
            start.seek(&stream, |_| Err::<(), _>("bad media")),
            Err("bad media")
        );
        assert!(!start.retarget(456));

        let local = StartPosition::new(123);
        assert!(local.retarget(456));
        assert_eq!(local.fix_position(), 456);
        assert!(!local.retarget(789));
    }

    #[tokio::test]
    async fn seeking_while_opening_does_not_announce_another_selection() {
        struct SilentSink;
        impl Sink for SilentSink {
            fn write(
                &mut self,
                _: AudioPacket,
                _: &mut Converter,
            ) -> crate::audio_backend::SinkResult<()> {
                panic!("missing local files cannot play")
            }
        }

        // Queue both commands before the player polls the loader. The local
        // URI needs neither a network connection nor a fixture on disk.
        let (ready, wait) = std::sync::mpsc::channel();
        let player = Player::new(
            PlayerConfig::default(),
            Session::new(Default::default(), None),
            Box::new(crate::mixer::NoOpVolume),
            move || {
                wait.recv_timeout(Duration::from_secs(5)).unwrap();
                Box::new(SilentSink)
            },
        );
        let mut events = player.get_player_event_channel();
        let uri = SpotifyUri::from_uri("spotify:local:artist:album:missing:100").unwrap();
        player.load_replacing(uri.clone(), true, 0);
        player.seek_latest(1234);
        player.load(uri, false, 0);
        ready.send(()).unwrap();

        let mut ids = Vec::new();
        let mut loads = Vec::new();
        while loads.len() < 3 {
            let event = tokio::time::timeout(Duration::from_secs(5), events.recv())
                .await
                .unwrap()
                .unwrap();
            match event {
                PlayerEvent::PlayRequestIdChanged { play_request_id } => ids.push(play_request_id),
                PlayerEvent::Loading {
                    play_request_id,
                    position_ms,
                    ..
                } => loads.push((play_request_id, position_ms)),
                _ => (),
            }
        }
        assert_eq!(ids.len(), 2);
        assert_ne!(ids[0], ids[1]);
        assert_eq!(loads, [(ids[0], 0), (ids[0], 1234), (ids[1], 0)]);
    }

    #[test]
    fn repeated_selection_keeps_live_preparation_but_updates_the_intent() {
        let uri = SpotifyUri::from_uri("spotify:track:0000000000000000000001").unwrap();
        let other = SpotifyUri::from_uri("spotify:track:0000000000000000000002").unwrap();
        let mut state = PlayerState::Loading {
            track_id: uri.clone(),
            play_request_id: 1,
            start_playback: false,
            start: Some(StartPosition::new(42)),
            loader: Box::pin(async { Err(()) }.fuse()),
        };
        assert!(state.covers_preload(&uri));
        assert!(!state.covers_preload(&other));
        assert!(!state.reuse_loading(&other, 42, 2, true));
        assert!(state.reuse_loading(&uri, 0, 2, true));
        assert!(state.reuse_loading(&uri, 42, 3, true));
        let PlayerState::Loading {
            play_request_id: 3,
            start_playback: true,
            loader,
            ..
        } = &mut state
        else {
            panic!("lost the latest intent")
        };
        assert!(matches!(loader.as_mut().now_or_never(), Some(Err(()))));
        assert!(!state.covers_preload(&uri));
        assert!(!state.reuse_loading(&uri, 42, 4, false));
    }

    #[test]
    fn subfile_positions_exclude_the_spotify_header() -> io::Result<()> {
        let mut file = Subfile::new(io::Cursor::new(b"hdrmusic"), 3, 8)?;
        assert_eq!(file.byte_len(), Some(5));
        let mut buf = [0; 2];
        file.read_exact(&mut buf)?;
        assert_eq!(&buf, b"mu");
        assert_eq!(file.seek(SeekFrom::Current(-1))?, 1);
        for invalid in [
            SeekFrom::Current(-2),
            SeekFrom::End(-6),
            SeekFrom::Start(u64::MAX),
        ] {
            assert_eq!(
                file.seek(invalid).unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
        }
        file.read_exact(&mut buf)?;
        assert_eq!(&buf, b"us");
        assert_eq!(file.seek(SeekFrom::End(-2))?, 3);
        file.read_exact(&mut buf)?;
        assert_eq!(&buf, b"ic");
        assert_eq!(file.seek(SeekFrom::End(1))?, 6);
        file.rewind()?;
        assert_eq!(file.read(&mut buf)?, 2);
        assert_eq!(&buf, b"mu");
        Ok(())
    }

    #[test]
    fn truncated_spotify_header_exposes_an_empty_payload() -> io::Result<()> {
        let mut file = Subfile::new(io::Cursor::new(b"hd"), 3, 2)?;
        assert_eq!(file.byte_len(), Some(0));
        assert_eq!(file.seek(SeekFrom::End(0))?, 0);
        assert_eq!(file.read(&mut [0])?, 0);
        Ok(())
    }

    #[tokio::test]
    async fn a_blocked_preload_cannot_delay_playback_or_run_superseded_work() {
        let workers = PreparationWorkers::default();
        let (ready, started) = oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        let preload = tokio::spawn(workers.submit(LoadKind::Preload, move || async move {
            ready.send(()).unwrap();
            blocked.recv_timeout(Duration::from_secs(5)).unwrap();
            Some(7)
        }));
        started.await.unwrap();
        let (sent, mut received) = oneshot::channel();
        let stale = workers.submit(LoadKind::Preload, move || async move {
            let _ = sent.send(());
            Some(0)
        });
        assert!(stale.now_or_never().is_none());
        let play = workers.submit(LoadKind::Playback, move || async { Some(42) });
        let result = tokio::time::timeout(Duration::from_secs(2), play).await;
        release.send(()).unwrap();
        assert_eq!(result.unwrap(), Ok(42));
        assert_eq!(preload.await.unwrap(), Ok(7));
        assert!(matches!(
            received.try_recv(),
            Err(oneshot::error::TryRecvError::Closed)
        ));
    }

    #[tokio::test]
    async fn replacing_an_active_load_releases_its_worker() {
        let workers = PreparationWorkers::default();
        let (ready, started) = oneshot::channel();
        let (mut tx, rx) = oneshot::channel::<u32>();
        let mut loading = Box::pin(workers.submit(LoadKind::Playback, move || async move {
            ready.send(()).unwrap();
            rx.await.ok()
        }));
        assert!(loading.as_mut().now_or_never().is_none());
        started.await.unwrap();
        drop(loading);
        let play = workers.submit(LoadKind::Playback, move || async { Some(9) });
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), play)
                .await
                .unwrap(),
            Ok(9)
        );
        tokio::time::timeout(Duration::from_secs(2), tx.closed())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn an_unwinding_selection_cannot_hold_up_its_replacement() {
        let workers = PreparationWorkers::default();
        let (ready, started) = oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        let mut loading = Box::pin(workers.submit(LoadKind::Playback, move || async move {
            ready.send(()).unwrap();
            blocked.recv_timeout(Duration::from_secs(5)).unwrap();
            Some(1)
        }));
        assert!(loading.as_mut().now_or_never().is_none());
        started.await.unwrap();
        drop(loading);
        let replacement = workers.submit(LoadKind::Playback, move || async { Some(2) });
        let result = tokio::time::timeout(Duration::from_secs(2), replacement).await;
        release.send(()).unwrap();
        assert_eq!(result.unwrap(), Ok(2));
    }

    #[tokio::test]
    async fn key_and_stream_make_progress_together() {
        let (tx, rx) = oneshot::channel();
        let key = AudioKey([1; 16]);
        let open = async { rx.await.map_err(Error::from) };
        let request = async {
            tx.send(42).unwrap();
            Ok(key)
        };
        let result =
            tokio::time::timeout(Duration::from_secs(1), prepare_audio(open, request)).await;
        assert_eq!(result.unwrap().unwrap(), (42, Some(key)));
    }

    #[tokio::test]
    async fn failed_open_drops_the_pending_key_subscription() {
        let (ready, started) = oneshot::channel();
        let (reply, waiting) = oneshot::channel();
        let open = async {
            started.await.unwrap();
            Err::<(), _>(Error::unavailable("stream failed"))
        };
        let request = async {
            ready.send(()).unwrap();
            waiting.await.map_err(Error::from)
        };
        let result =
            tokio::time::timeout(Duration::from_secs(1), prepare_audio(open, request)).await;
        assert!(result.unwrap().is_err());
        assert!(reply.is_closed());
    }

    #[test]
    fn plaintext_probe_checks_the_payload_and_rewinds_it() {
        use AudioFileFormat::{MP3_320, OGG_VORBIS_160};
        for (format, header, expected) in [
            (OGG_VORBIS_160, *b"OggS", true),
            (MP3_320, *b"ID3a", true),
            (MP3_320, [0xff, 0xfb, 0x90, 0x00], true),
            (MP3_320, [0xff; 4], false),
            (OGG_VORBIS_160, [0x42; 4], false),
            (MP3_320, [0x42; 4], false),
        ] {
            let data = [b"prefix".as_slice(), &header].concat();
            let mut file = Subfile::new(io::Cursor::new(data), 6, 10).unwrap();
            assert_eq!(plausible_plaintext(&mut file, format).unwrap(), expected);
            assert_eq!(file.stream_position().unwrap(), 0);
        }
    }

    #[tokio::test]
    async fn preparation_keeps_the_plaintext_fallback_and_short_circuits_open_errors() {
        let fallback = prepare_audio(async { Ok(42) }, async {
            Err(Error::unavailable("no key"))
        })
        .await;
        assert_eq!(fallback.unwrap(), (42, None));
        let failed = prepare_audio(
            async { Err::<(), _>(Error::unavailable("no file")) },
            async { panic!("key request started after open failed") },
        )
        .await;
        assert!(failed.is_err());
    }

    #[tokio::test]
    async fn replacing_a_load_drops_all_in_flight_lookups() {
        let (result, receiver) = oneshot::channel::<()>();
        let (tx, rx) = oneshot::channel::<()>();
        let (alt_tx, alt_rx) = oneshot::channel::<()>();
        let (ready, started) = oneshot::channel();
        let worker = tokio::spawn(run_pending_load(result, async move {
            let mut alternatives: FuturesUnordered<_> = [rx, alt_rx].into_iter().collect();
            ready.send(()).unwrap();
            alternatives.next().await?.ok()
        }));
        started.await.unwrap();
        drop(receiver);
        tokio::time::timeout(Duration::from_secs(1), worker)
            .await
            .unwrap()
            .unwrap();
        assert!(tx.is_closed() && alt_tx.is_closed());
    }

    #[tokio::test]
    async fn discarded_loads_skip_work_and_promoted_loads_deliver() {
        let (tx, rx) = oneshot::channel::<()>();
        drop(rx);
        run_pending_load(tx, async { panic!("unexpected load") }).await;
        let (tx, preload) = oneshot::channel();
        let playing = Box::pin(preload);
        run_pending_load(tx, async { Some(42) }).await;
        assert_eq!(playing.await.unwrap(), 42);
    }

    #[test]
    fn pending_preload_survives_promotion_and_cancels_on_replacement() {
        let (tx, rx) = oneshot::channel();
        let preload = PendingStream(Some(rx));
        let playing = Box::new(preload);
        assert!(!tx.is_closed());
        drop(playing);
        assert!(tx.is_closed());

        let (tx, rx) = oneshot::channel();
        let mut pending = PendingStream(Some(rx));
        assert!(tx.send(StreamLoaderController::from_local_file(16)).is_ok());
        pending.handoff();
        assert!(pending.0.is_none());
    }

    #[test]
    fn pause_looks_ahead_without_skipping_intervening_commands() {
        use PlayerCommand::*;
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let mut next = None;
        for cmd in [Pause, Seek(42), Play, Pause, Play, Pause, Stop, Pause] {
            tx.send(cmd).unwrap();
        }
        for (expected, resume) in [
            (Pause, false),
            (Seek(42), false),
            (Play, false),
            (Pause, true),
            (Play, false),
            (Pause, false),
            (Stop, false),
            (Pause, false),
        ] {
            let Poll::Ready(Some(command)) = poll_command(&mut rx, &mut next, &mut cx) else {
                panic!("missing command");
            };
            assert_eq!(
                std::mem::discriminant(&command),
                std::mem::discriminant(&expected)
            );
            assert_eq!(matches!(next, Some(Play)), resume);
        }
        assert!(poll_command(&mut rx, &mut next, &mut cx).is_pending());
        drop(tx);
        assert!(matches!(
            poll_command(&mut rx, &mut next, &mut cx),
            Poll::Ready(None)
        ));
    }

    #[test]
    fn commands_coalesce_and_wake_the_player_even_before_it_waits() {
        let player = PlayerWake::current();
        let waker = std::task::Waker::from(player.clone());
        let mut cx = Context::from_waker(&waker);
        let (send, mut commands) = mpsc::unbounded_channel();
        assert!(commands.poll_recv(&mut cx).is_pending());
        send.send(PlayerCommand::Pause).unwrap();
        waker.wake_by_ref();
        assert!(player.notified.load(Ordering::Acquire));
        // An unrelated park can consume the thread token before the wait.
        thread::park_timeout(Duration::from_millis(10));
        player.wait(Some(Duration::from_millis(10)));
        assert!(!player.notified.load(Ordering::Acquire));
        assert!(matches!(
            commands.poll_recv(&mut cx),
            Poll::Ready(Some(PlayerCommand::Pause))
        ));
        assert!(commands.poll_recv(&mut cx).is_pending());
        drop(send);
        assert!(player.notified.load(Ordering::Acquire));
        assert!(matches!(commands.poll_recv(&mut cx), Poll::Ready(None)));
    }

    #[test]
    fn output_can_wake_a_parked_player_without_waiting_for_the_watchdog() {
        let (tx, rx) = std::sync::mpsc::channel();
        let worker = thread::spawn(move || {
            let player = PlayerWake::current();
            let waker = std::task::Waker::from(player.clone());
            let start = Instant::now();
            tx.send(waker).unwrap();
            player.wait(Some(Duration::from_secs(5)));
            start.elapsed()
        });
        let waker = rx.recv().unwrap();
        waker.wake_by_ref();
        assert!(worker.join().unwrap() < Duration::from_secs(3));
        // Device teardown may deliver a final wake after the player exits.
        waker.wake_by_ref();
    }

    #[test]
    fn failed_decode_can_only_evict_a_cache_hit_with_a_key() {
        assert!(!retry_cached_decode(true, false));
        assert!(retry_cached_decode(true, true));
        assert!(!retry_cached_decode(false, true));
        assert!(!retry_cached_decode(false, false));
    }

    #[test]
    fn interactive_seeks_cross_hints_but_respect_transport_barriers() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let player = Player {
            reads: Default::default(),
            commands: Some(tx),
            thread_handle: None,
        };
        let uri = SpotifyUri::from_uri("spotify:track:0000000000000000000001").unwrap();
        player.seek_latest(1);
        player.seek_latest(2);
        player.pause();
        player.seek_latest(3);
        player.load(uri.clone(), true, 0);
        player.seek_latest(4);
        player.preload(uri.clone());
        player.load_replacing(uri, true, 0);
        player.seek_latest(5);
        player.stop();
        let mut positions = Vec::new();
        while let Ok(cmd) = rx.try_recv() {
            if let PlayerCommand::Scrub(position, seek) = cmd {
                positions.push((position, seek.cancelled.load(Ordering::Acquire)));
            }
        }
        assert_eq!(
            positions,
            [(1, true), (2, false), (3, false), (4, true), (5, true)]
        );
    }

    #[test]
    fn replacements_cancel_replays_but_scrubs_use_the_new_selection() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let player = Player {
            reads: Default::default(),
            commands: Some(tx),
            thread_handle: None,
        };
        let uri = SpotifyUri::from_uri("spotify:track:0000000000000000000001").unwrap();
        player.load_replacing(uri.clone(), true, 1000);
        player.preload(uri.clone());
        player.load_replacing(uri.clone(), true, 2000);
        player.seek_latest(3000);
        player.load_replacing(uri.clone(), true, 4000);
        player.load(uri.clone(), true, 0);
        player.load_replacing(uri, true, 5000);
        player.stop_replacing();
        let mut cancelled = vec![];
        while let Ok(cmd) = rx.try_recv() {
            if let PlayerCommand::Load {
                replacement: Some(token),
                ..
            } = cmd
            {
                cancelled.push(token.cancelled.load(Ordering::Acquire));
            }
        }
        assert_eq!(cancelled, [true, false, false, true]);
    }

    #[test]
    fn stalled_packets_follow_transport_order() {
        let (tx, _rx) = mpsc::unbounded_channel();
        let player = Player {
            reads: Default::default(),
            commands: Some(tx),
            thread_handle: None,
        };
        let uri = SpotifyUri::from_uri("spotify:track:0000000000000000000001").unwrap();
        let register = || {
            player.reads.lock().unwrap().packet = Some(StreamLoaderController::from_local_file(16));
        };
        register();
        player.preload(uri.clone());
        assert!(!player.reads.lock().unwrap().interrupted);
        player.load_replacing(uri.clone(), true, 0);
        assert!(mem::take(&mut player.reads.lock().unwrap().interrupted));
        register();
        player.pause();
        player.seek_latest(1);
        assert!(!player.reads.lock().unwrap().interrupted);
        register();
        player.seek_latest(2);
        assert!(player.reads.lock().unwrap().interrupted);
    }

    #[test]
    fn only_explicit_replacement_discards_the_output_tail() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let player = Player {
            reads: Default::default(),
            commands: Some(tx),
            thread_handle: None,
        };
        let uri = SpotifyUri::from_uri("spotify:track:0000000000000000000001").unwrap();
        player.load(uri.clone(), true, 0);
        player.load_replacing(uri.clone(), true, 0);
        player.load(uri, true, 0);
        for expected in [false, true, false] {
            let PlayerCommand::Load { replacement, .. } = rx.try_recv().unwrap() else {
                panic!("expected a load");
            };
            assert_eq!(replacement.is_some(), expected);
        }
    }
}
