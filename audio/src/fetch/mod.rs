mod receive;

use std::{
    cmp::min,
    fs,
    io::{self, Read, Seek, SeekFrom},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    sync::{Condvar, Mutex},
    time::Duration,
};

use futures_util::{StreamExt, TryFutureExt, future::IntoStream};
use hyper::{Response, StatusCode, body::Incoming, header::CONTENT_RANGE};
use hyper_util::client::legacy::ResponseFuture;

use tempfile::NamedTempFile;
use thiserror::Error;
use tokio::sync::{mpsc, oneshot};

use librespot_core::{Error, FileId, Session, cdn_url::CdnUrl};

use self::receive::audio_file_fetch;

use crate::range_set::{Range, RangeSet};

pub type AudioFileResult = Result<(), librespot_core::Error>;

const DOWNLOAD_STATUS_POISON_MSG: &str = "audio download status mutex should not be poisoned";

#[derive(Error, Debug)]
pub enum AudioFileError {
    #[error("other end of channel disconnected")]
    Channel,
    #[error("required header not found")]
    Header,
    #[error("streamer received no data")]
    NoData,
    #[error("no output available")]
    Output,
    #[error("invalid status code {0}")]
    StatusCode(StatusCode),
    #[error("wait timeout exceeded")]
    WaitTimeout,
}

impl From<AudioFileError> for Error {
    fn from(err: AudioFileError) -> Self {
        match err {
            AudioFileError::Channel => Error::aborted(err),
            AudioFileError::Header => Error::unavailable(err),
            AudioFileError::NoData => Error::unavailable(err),
            AudioFileError::Output => Error::aborted(err),
            AudioFileError::StatusCode(_) => Error::failed_precondition(err),
            AudioFileError::WaitTimeout => Error::deadline_exceeded(err),
        }
    }
}

#[derive(Clone)]
pub struct AudioFetchParams {
    /// The minimum size of a block that is requested from the Spotify servers in one request.
    /// This is the block size that is typically requested while doing a `seek()` on a file.
    /// The Symphonia decoder requires this to be a power of 2 and > 32 kB.
    /// Note: smaller requests can happen if part of the block is downloaded already.
    pub minimum_download_size: usize,

    /// The minimum network throughput that we expect. Together with the minimum download size,
    /// this will determine the time we will wait for a response.
    pub minimum_throughput: usize,

    /// The ping time that is used for calculations before a ping time was actually measured.
    pub initial_ping_time_estimate: Duration,

    /// If the measured ping time to the Spotify server is larger than this value, it is capped
    /// to avoid run-away block sizes and pre-fetching.
    pub maximum_assumed_ping_time: Duration,

    /// Before playback starts, this many seconds of data must be present.
    /// Note: the calculations are done using the nominal bitrate of the file. The actual amount
    /// of audio data may be larger or smaller.
    pub read_ahead_before_playback: Duration,

    /// While playing back, this many seconds of data ahead of the current read position are
    /// requested.
    /// Note: the calculations are done using the nominal bitrate of the file. The actual amount
    /// of audio data may be larger or smaller.
    pub read_ahead_during_playback: Duration,

    /// If the amount of data that is pending (requested but not received) is less than a certain amount,
    /// data is pre-fetched in addition to the read ahead settings above. The threshold for requesting more
    /// data is calculated as `<pending bytes> < PREFETCH_THRESHOLD_FACTOR * <ping time> * <nominal data rate>`
    pub prefetch_threshold_factor: f32,

    /// The time we will wait to obtain status updates on downloading.
    pub download_timeout: Duration,
}

impl Default for AudioFetchParams {
    fn default() -> Self {
        let minimum_download_size = 64 * 1024;
        let minimum_throughput = 8 * 1024;
        Self {
            minimum_download_size,
            minimum_throughput,
            initial_ping_time_estimate: Duration::from_millis(500),
            maximum_assumed_ping_time: Duration::from_millis(1500),
            read_ahead_before_playback: Duration::from_secs(1),
            read_ahead_during_playback: Duration::from_secs(5),
            prefetch_threshold_factor: 4.0,
            download_timeout: Duration::from_secs(
                (minimum_download_size / minimum_throughput) as u64,
            ),
        }
    }
}

static AUDIO_FETCH_PARAMS: OnceLock<AudioFetchParams> = OnceLock::new();

impl AudioFetchParams {
    pub fn set(params: AudioFetchParams) -> Result<(), AudioFetchParams> {
        AUDIO_FETCH_PARAMS.set(params)
    }

    pub fn get() -> &'static AudioFetchParams {
        AUDIO_FETCH_PARAMS.get_or_init(AudioFetchParams::default)
    }
}

pub enum AudioFile {
    Cached(fs::File),
    Streaming(AudioFileStreaming),
}

#[derive(Debug)]
pub struct StreamingRequest {
    streamer: IntoStream<ResponseFuture>,
    initial_response: Option<Response<Incoming>>,
    offset: usize,
    length: usize,
}

#[derive(Debug)]
pub enum StreamLoaderCommand {
    Prioritize(usize),
    Buffer { window: Range, wait: usize },
    Fetch(Range), // signal the stream loader to fetch a range of the file
    Close,        // terminate and don't load any more data
}

#[derive(Clone)]
pub struct StreamLoaderController {
    channel_tx: Option<mpsc::UnboundedSender<StreamLoaderCommand>>,
    stream_shared: Option<Arc<AudioFileShared>>,
    file_size: usize,
}

impl StreamLoaderController {
    pub fn len(&self) -> usize {
        self.file_size
    }

    pub fn is_empty(&self) -> bool {
        self.file_size == 0
    }

    pub fn range_available(&self, range: Range) -> bool {
        if let Some(ref shared) = self.stream_shared {
            let download_status = shared
                .download_status
                .lock()
                .expect(DOWNLOAD_STATUS_POISON_MSG);

            range.length
                <= download_status
                    .downloaded
                    .contained_length_from_value(range.start)
        } else {
            range.length <= self.len().saturating_sub(range.start)
        }
    }

    pub fn range_to_end_available(&self) -> bool {
        match self.stream_shared {
            Some(ref shared) => {
                let read_position = shared.read_position();
                self.range_available(Range::new(
                    read_position,
                    self.len().saturating_sub(read_position),
                ))
            }
            None => true,
        }
    }

    pub fn ping_time(&self) -> Option<Duration> {
        self.stream_shared.as_ref().map(|shared| shared.ping_time())
    }

    fn send_stream_loader_command(&self, command: StreamLoaderCommand) {
        if let Some(ref channel) = self.channel_tx {
            // Ignore the error in case the channel has been closed already.
            // This means that the file was completely downloaded.
            let _ = channel.send(command);
        }
    }

    pub fn fetch(&self, range: Range) {
        // signal the stream loader to fetch a range of the file
        self.send_stream_loader_command(StreamLoaderCommand::Fetch(range));
    }

    pub fn fetch_blocking(&self, range: Range) -> AudioFileResult {
        self.fetch_and_wait(range, range.length)
    }

    fn fetch_and_wait(&self, mut range: Range, wait: usize) -> AudioFileResult {
        range.length = range
            .length
            .max(wait)
            .min(self.len().saturating_sub(range.start));
        if range.length == 0 {
            return Ok(());
        }

        if let Some(ref shared) = self.stream_shared {
            let mut download_status = shared
                .download_status
                .lock()
                .expect(DOWNLOAD_STATUS_POISON_MSG);
            if download_status.interrupted {
                return Err(AudioFileError::Channel.into());
            }
            let wait = wait.min(range.length);
            if download_status
                .downloaded
                .contained_length_from_value(range.start)
                < wait
            {
                // The cursor can be cached while the rest of the resume buffer
                // is queued behind an unrelated download.
                self.send_stream_loader_command(StreamLoaderCommand::Buffer {
                    window: range,
                    wait,
                });
            } else if download_status
                .requested
                .contained_length_from_value(range.start)
                < range.length
            {
                self.fetch(range);
            }
            range.length = wait;
            let download_timeout = AudioFetchParams::get().download_timeout;
            let mut failures = download_status.failures;
            let mut retried = false;

            while range.length
                > download_status
                    .downloaded
                    .contained_length_from_value(range.start)
            {
                if download_status.closed || download_status.interrupted {
                    return Err(AudioFileError::Channel.into());
                }
                let (new_download_status, wait_result) = shared
                    .cond
                    .wait_timeout(download_status, download_timeout)
                    .expect(DOWNLOAD_STATUS_POISON_MSG);

                download_status = new_download_status;
                if wait_result.timed_out() {
                    return Err(AudioFileError::WaitTimeout.into());
                }

                if failures != download_status.failures {
                    failures = download_status.failures;
                    if range.length
                        > download_status
                            .requested
                            .contained_length_from_value(range.start)
                    {
                        if retried {
                            return Err(Error::unavailable("audio range retry failed"));
                        }
                        retried = true;
                        self.send_stream_loader_command(StreamLoaderCommand::Buffer {
                            window: range,
                            wait,
                        });
                    }
                }
            }
        }

        Ok(())
    }

    pub fn fetch_next_and_wait(
        &self,
        request_length: usize,
        wait_length: usize,
    ) -> AudioFileResult {
        match self.stream_shared {
            Some(ref shared) => self.fetch_and_wait(
                Range::new(shared.read_position(), request_length),
                wait_length,
            ),
            None => Ok(()),
        }
    }

    pub fn set_random_access_mode(&self) {
        // optimise download strategy for random access
        if let Some(ref shared) = self.stream_shared {
            shared.set_download_streaming(false)
        }
    }

    pub fn set_stream_mode(&self) {
        // optimise download strategy for streaming
        if let Some(ref shared) = self.stream_shared {
            shared.set_download_streaming(true)
        }
    }

    /// Pause only autonomous backfill. Keep the normal read window
    /// for a manual seek so the decoder has a buffer when play resumes.
    pub fn set_paused(&self, paused: bool) {
        if let Some(shared) = &self.stream_shared {
            shared.paused.store(paused, Ordering::Release);
        }
    }

    /// A buffered Ogg page can play for a while before the next Read.
    /// On slow links start fetching during that interval, only once the
    /// user selects the track. On fast links avoid an extra request for
    /// tracks the user immediately skips.
    pub fn prime_playback(&self) {
        let Some(shared) = &self.stream_shared else {
            return;
        };
        let params = AudioFetchParams::get();
        let measured = shared.ping_time_ms.load(Ordering::Acquire);
        if measured == 0 {
            return;
        }
        let runway = params.prefetch_threshold_factor * measured as f32 / 1000.0;
        let startup = params.read_ahead_before_playback.as_secs_f32();
        if runway < startup {
            // Below twice the nominal bitrate, replenishing one second of
            // audio takes over half a second even if the first byte was quick.
            let throughput = shared.throughput();
            if throughput == 0 || throughput >= shared.bytes_per_second.saturating_mul(2) {
                return;
            }
            // Lower bitrates can have several seconds left in the prefix.
            // In that case the next decoder read can start the window.
            let buffered = (startup * shared.bytes_per_second as f32) as usize;
            if self.range_available(Range::new(shared.read_position(), buffered)) {
                return;
            }
        }
        let bytes =
            params.read_ahead_during_playback.as_secs_f32() * shared.bytes_per_second as f32;
        let _ = self.fetch_next_and_wait(bytes as usize, 0);
    }

    /// Local files and cache hits never wait on the download scheduler.
    pub fn has_download(&self) -> bool {
        self.stream_shared.is_some()
    }

    /// Interrupt decoder waits during a superseded read. The player clears
    /// this before reusing the same stream. Keep completed ranges and permit
    /// downloads to continue until the next position is known.
    pub fn interrupt_reads(&self, interrupted: bool) {
        if let Some(shared) = &self.stream_shared {
            let mut status = shared
                .download_status
                .lock()
                .expect(DOWNLOAD_STATUS_POISON_MSG);
            status.interrupted = interrupted;
            if interrupted {
                shared.cond.notify_all();
            }
        }
    }

    pub fn close(&self) {
        // terminate stream loading and don't load any more data for this file.
        if let Some(shared) = &self.stream_shared {
            shared.close_download();
        }
        self.send_stream_loader_command(StreamLoaderCommand::Close);
    }

    pub fn from_local_file(file_size: u64) -> Self {
        Self {
            channel_tx: None,
            stream_shared: None,
            file_size: file_size as usize,
        }
    }
}

pub struct AudioFileStreaming {
    probe: ProbeWindow,
    read_file: fs::File,
    position: u64,
    stream_loader_command_tx: mpsc::UnboundedSender<StreamLoaderCommand>,
    shared: Arc<AudioFileShared>,
}

// A random-access decoder probes several disjoint positions before
// choosing one. Learn the largest contiguous read between those seeks.
// Keep this hint local to the reader, independent of the codec and CDN.
#[derive(Default)]
struct ProbeWindow {
    start: u64,
    largest: usize,
}

impl ProbeWindow {
    fn reposition(&mut self, from: u64, to: u64, streaming: bool) {
        self.largest = if streaming {
            0
        } else {
            self.largest.max(from.saturating_sub(self.start) as usize)
        };
        self.start = to;
    }

    fn request(&self, shared: &AudioFileShared, minimum: usize) -> usize {
        if self.largest < minimum || minimum == 0 {
            return 0;
        }
        // A small speculative tail can save a round trip when probes
        // straddle a range boundary. Skip it on bandwidth-limited links.
        let in_flight = shared.throughput() as f32 * shared.ping_time().as_secs_f32();
        if in_flight < minimum as f32 * 0.375 {
            return 0;
        }
        self.largest
            .saturating_add(minimum / 4)
            .min(minimum.saturating_mul(2))
    }
}

struct AudioFileDownloadStatus {
    // Includes downloaded bytes. Only the unreceived suffix is removed on error.
    requested: RangeSet,
    failures: u64,
    closed: bool,
    interrupted: bool,
    downloaded: RangeSet,
}

impl AudioFileDownloadStatus {
    fn opening(initial: Range) -> Self {
        // The HTTP response is already open. Publish the reservation before
        // handing out the reader, even if the download task hasn't run yet.
        let mut requested = RangeSet::new();
        requested.add_range(&initial);
        Self {
            requested,
            downloaded: RangeSet::new(),
            failures: 0,
            closed: false,
            interrupted: false,
        }
    }
}

struct AudioFileShared {
    cdn_url: String,
    file_size: usize,
    bytes_per_second: usize,
    cond: Condvar,
    download_status: Mutex<AudioFileDownloadStatus>,
    download_streaming: AtomicBool,
    paused: AtomicBool,
    ping_time_ms: AtomicUsize,
    read_position: AtomicUsize,
    throughput: AtomicUsize,
}

impl AudioFileShared {
    fn close_download(&self) {
        let mut status = self
            .download_status
            .lock()
            .expect(DOWNLOAD_STATUS_POISON_MSG);
        status.closed = true;
        self.cond.notify_all();
    }

    fn is_download_streaming(&self) -> bool {
        self.download_streaming.load(Ordering::Acquire)
    }

    fn can_backfill(&self) -> bool {
        self.is_download_streaming() && !self.paused.load(Ordering::Acquire)
    }

    fn set_download_streaming(&self, streaming: bool) {
        self.download_streaming.store(streaming, Ordering::Release)
    }

    fn ping_time(&self) -> Duration {
        let ping_time_ms = self.ping_time_ms.load(Ordering::Acquire);
        if ping_time_ms > 0 {
            Duration::from_millis(ping_time_ms as u64)
        } else {
            AudioFetchParams::get().initial_ping_time_estimate
        }
    }

    fn set_ping_time(&self, duration: Duration) {
        self.ping_time_ms
            .store(duration.as_millis() as usize, Ordering::Release)
    }

    fn throughput(&self) -> usize {
        self.throughput.load(Ordering::Acquire)
    }

    fn set_throughput(&self, throughput: usize) {
        self.throughput.store(throughput, Ordering::Release)
    }

    fn read_position(&self) -> usize {
        self.read_position.load(Ordering::Acquire)
    }

    fn set_read_position(&self, position: u64) {
        self.read_position
            .store(position as usize, Ordering::Release)
    }
}

impl AudioFile {
    pub async fn open(
        session: &Session,
        file_id: FileId,
        bytes_per_second: usize,
    ) -> Result<AudioFile, Error> {
        if let Some(file) = session.cache().and_then(|cache| cache.file(file_id)) {
            debug!("File {file_id} already in cache");
            return Ok(AudioFile::Cached(file));
        }

        debug!("Downloading file {file_id}");

        let (complete_tx, complete_rx) = oneshot::channel();

        let streaming =
            AudioFileStreaming::open(session.clone(), file_id, complete_tx, bytes_per_second);

        if let Some(cache) = session.cache().cloned() {
            session.spawn(complete_rx.map_ok(move |file| {
                // Even the fallback copy and eviction must not block a runtime worker.
                tokio::task::spawn_blocking(move || {
                    if cache.file_path(file_id).is_some() {
                        match cache.save_download(file_id, file) {
                            Ok(path) => debug!("File {file_id} cached to {path:?}"),
                            Err(e) => error!("Error caching file {file_id}: {e}"),
                        }
                    }
                });
            }));
        } else {
            // The fetcher expects a live receiver even when caching is disabled.
            session.spawn(complete_rx);
        }

        Ok(AudioFile::Streaming(streaming.await?))
    }

    /// Hint that the decoder will probe the end of a newly opened file.
    /// Skip cache hits and short files where this overlaps the opening range.
    pub fn prefetch_tail(&self, bytes: usize) {
        let Self::Streaming(stream) = self else {
            return;
        };
        let Some(start) = stream.shared.file_size.checked_sub(bytes) else {
            return;
        };
        if bytes > 0 && start >= AudioFetchParams::get().minimum_download_size {
            let _ = stream
                .stream_loader_command_tx
                .send(StreamLoaderCommand::Fetch(Range::new(start, bytes)));
        }
    }

    pub fn get_stream_loader_controller(&self) -> Result<StreamLoaderController, Error> {
        let controller = match self {
            AudioFile::Streaming(stream) => StreamLoaderController {
                channel_tx: Some(stream.stream_loader_command_tx.clone()),
                stream_shared: Some(stream.shared.clone()),
                file_size: stream.shared.file_size,
            },
            AudioFile::Cached(file) => StreamLoaderController {
                channel_tx: None,
                stream_shared: None,
                file_size: file.metadata()?.len() as usize,
            },
        };

        Ok(controller)
    }

    pub fn is_cached(&self) -> bool {
        matches!(self, AudioFile::Cached { .. })
    }
}

fn content_range(headers: &hyper::HeaderMap) -> Result<(Range, usize), Error> {
    let value = headers
        .get(CONTENT_RANGE)
        .ok_or(AudioFileError::Header)?
        .to_str()?;
    let (unit, bounds) = value.split_once(' ').ok_or(AudioFileError::Header)?;
    let (span, total) = bounds.split_once('/').ok_or(AudioFileError::Header)?;
    let (start, end) = span.split_once('-').ok_or(AudioFileError::Header)?;
    let (start, end, total) = (
        start.parse::<usize>()?,
        end.parse::<usize>()?,
        total.parse::<usize>()?,
    );
    if !unit.eq_ignore_ascii_case("bytes") || start > end || end >= total {
        return Err(Error::data_loss("invalid audio content range"));
    }
    Ok((Range::new(start, end - start + 1), total))
}

impl AudioFileStreaming {
    pub async fn open(
        session: Session,
        file_id: FileId,
        complete_tx: oneshot::Sender<NamedTempFile>,
        bytes_per_second: usize,
    ) -> Result<AudioFileStreaming, Error> {
        let cdn_url = CdnUrl::new(file_id).resolve_audio(&session).await?;

        let minimum_download_size = AudioFetchParams::get().minimum_download_size;

        let mut response_streamer_url = None;
        let urls = cdn_url.try_get_urls()?;
        for url in &urls {
            // When the audio file is really small, this `download_size` may turn out to be
            // larger than the audio file we're going to stream later on. This is OK; requesting
            // `Content-Range` > `Content-Length` will return the complete file with status code
            // 206 Partial Content.
            let mut streamer =
                session
                    .spclient()
                    .stream_from_cdn(*url, 0, minimum_download_size)?;

            // Get the first chunk with the headers to get the file size.
            // The remainder of that chunk with possibly also a response body is then
            // further processed in `audio_file_fetch`.
            let streamer_result = tokio::time::timeout(Duration::from_secs(10), streamer.next())
                .await
                .map_err(|_| AudioFileError::WaitTimeout.into())
                .and_then(|x| x.ok_or_else(|| AudioFileError::NoData.into()))
                .and_then(|x| x.map_err(Error::from));

            match streamer_result {
                Ok(r) => {
                    response_streamer_url = Some((r, streamer, url));
                    break;
                }
                Err(e) => warn!("Fetching {url} failed with error {e:?}, trying next"),
            }
        }

        let Some((response, streamer, url)) = response_streamer_url else {
            return Err(Error::unavailable(format!(
                "{} URLs failed, none left to try",
                urls.len()
            )));
        };

        trace!("Streaming from {url}");

        let code = response.status();
        if code != StatusCode::PARTIAL_CONTENT {
            debug!("Opening audio file expected partial content but got: {code}");
            return Err(AudioFileError::StatusCode(code).into());
        }

        let (initial, file_size) = content_range(response.headers())?;
        if initial.start != 0 || initial.length > minimum_download_size {
            return Err(Error::data_loss("unexpected initial audio range"));
        }

        let initial_request = StreamingRequest {
            streamer,
            initial_response: Some(response),
            offset: 0,
            length: initial.length,
        };

        let shared = Arc::new(AudioFileShared {
            cdn_url: url.to_string(),
            file_size,
            bytes_per_second,
            cond: Condvar::new(),
            download_status: Mutex::new(AudioFileDownloadStatus::opening(initial)),
            paused: AtomicBool::new(false),
            download_streaming: AtomicBool::new(false),
            ping_time_ms: AtomicUsize::new(0),
            read_position: AtomicUsize::new(0),
            throughput: AtomicUsize::new(0),
        });

        let write_file = NamedTempFile::new_in(session.config().tmp_dir.clone())?;
        write_file.as_file().set_len(file_size as u64)?;

        let read_file = write_file.reopen()?;

        let (stream_loader_command_tx, stream_loader_command_rx) =
            mpsc::unbounded_channel::<StreamLoaderCommand>();

        session.spawn(audio_file_fetch(
            session.clone(),
            shared.clone(),
            initial_request,
            write_file,
            stream_loader_command_rx,
            complete_tx,
        ));

        Ok(AudioFileStreaming {
            read_file,
            position: 0,
            probe: ProbeWindow::default(),
            stream_loader_command_tx,
            shared,
        })
    }
}

impl Read for AudioFileStreaming {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        let offset = self.position as usize;

        if offset >= self.shared.file_size {
            return Ok(0);
        }

        let length = min(output.len(), self.shared.file_size - offset);
        if length == 0 {
            return Ok(0);
        }

        let params = AudioFetchParams::get();
        let streaming = self.shared.is_download_streaming();
        let mut length_to_request = if streaming {
            let read_ahead_during_playback = params.read_ahead_during_playback;
            let length_to_request = length
                + (read_ahead_during_playback.as_secs_f32() * self.shared.bytes_per_second as f32)
                    as usize;

            // Due to the read-ahead stuff, we potentially request more than the actual request demanded.
            min(length_to_request, self.shared.file_size - offset)
        } else {
            length
        };

        let mut download_status = self
            .shared
            .download_status
            .lock()
            .expect(DOWNLOAD_STATUS_POISON_MSG);

        if download_status.interrupted {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                AudioFileError::Channel,
            ));
        }
        // The loader splits around any disjoint requests under its own lock.
        // Sequential decoder reads usually need no work at all.
        let covered = download_status
            .requested
            .contained_length_from_value(offset);
        // Enlarge only the first missing request after a jump. Preserve
        // covered prefixes, in-flight reservations and the caller's read size.
        if !streaming && covered == 0 && self.position == self.probe.start {
            let hint = self
                .probe
                .request(&self.shared, params.minimum_download_size);
            length_to_request = length.max(hint).min(self.shared.file_size - offset);
        }
        if !download_status.downloaded.contains(offset) {
            // A sequential read may reach a gap behind older prefetches.
            // Promote an existing reservation without extending it.
            let command = if covered >= length_to_request {
                StreamLoaderCommand::Prioritize(offset)
            } else {
                StreamLoaderCommand::Buffer {
                    window: Range::new(offset, length_to_request),
                    wait: 1,
                }
            };
            self.stream_loader_command_tx
                .send(command)
                .map_err(|err| io::Error::new(io::ErrorKind::BrokenPipe, err))?;
        } else if covered < length_to_request {
            self.stream_loader_command_tx
                .send(StreamLoaderCommand::Fetch(Range::new(
                    offset + covered,
                    length_to_request - covered,
                )))
                .map_err(|err| io::Error::new(io::ErrorKind::BrokenPipe, err))?;
        }

        let download_timeout = AudioFetchParams::get().download_timeout;
        let mut failures = download_status.failures;
        let mut retried = false;
        while !download_status.downloaded.contains(offset) {
            if download_status.closed || download_status.interrupted {
                // Interrupted would make read_exact retry forever.
                return Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    AudioFileError::Channel,
                ));
            }
            let (new_download_status, wait_result) = self
                .shared
                .cond
                .wait_timeout(download_status, download_timeout)
                .expect(DOWNLOAD_STATUS_POISON_MSG);

            download_status = new_download_status;
            if wait_result.timed_out() {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    Error::deadline_exceeded(AudioFileError::WaitTimeout),
                ));
            }
            // Only retry a released range. Ordinary progress notifications may
            // arrive before our original command reaches the loader.
            if failures != download_status.failures {
                failures = download_status.failures;
                if !download_status.requested.contains(offset) {
                    if retried {
                        return Err(io::Error::other("audio range retry failed"));
                    }
                    retried = true;
                    self.stream_loader_command_tx
                        .send(StreamLoaderCommand::Buffer {
                            window: Range::new(offset, length_to_request),
                            wait: 1,
                        })
                        .map_err(|err| io::Error::new(io::ErrorKind::BrokenPipe, err))?;
                }
            }
        }
        let available_length = download_status
            .downloaded
            .contained_length_from_value(offset);

        drop(download_status);

        let read_len = min(length, available_length);
        let read_len = self.read_file.read(&mut output[..read_len])?;

        self.position += read_len as u64;
        self.shared.set_read_position(self.position);

        Ok(read_len)
    }
}

impl Seek for AudioFileStreaming {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        // If we are already at this position, we don't need to switch download mode.
        // These checks and locks are less expensive than interrupting streaming.
        let current_position = self.position;
        let requested_pos = match pos {
            SeekFrom::Start(pos) => Some(pos),
            SeekFrom::End(pos) => (self.shared.file_size as u64).checked_add_signed(pos),
            SeekFrom::Current(pos) => current_position.checked_add_signed(pos),
        }
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid stream seek"))?;
        if requested_pos == current_position {
            return Ok(current_position);
        }

        // Again if we have already downloaded this part.
        let available = self
            .shared
            .download_status
            .lock()
            .expect(DOWNLOAD_STATUS_POISON_MSG)
            .downloaded
            .contains(requested_pos as usize);

        let mut was_streaming = false;
        if !available {
            // Ensure random access mode if we need to download this part.
            // Checking whether we are streaming now is a micro-optimization
            // to save an atomic load.
            was_streaming = self.shared.is_download_streaming();
            if was_streaming {
                self.shared.set_download_streaming(false);
            }
        }

        let result = self.read_file.seek(pos);
        if let Ok(position) = result {
            self.probe.reposition(
                current_position,
                position,
                was_streaming || self.shared.is_download_streaming(),
            );
            self.position = position;
            self.shared.set_read_position(position);
            if !available && position < self.shared.file_size as u64 {
                let _ = self
                    .stream_loader_command_tx
                    .send(StreamLoaderCommand::Prioritize(position as usize));
            }
        }

        if !available && was_streaming {
            self.shared.set_download_streaming(true);
        }

        result
    }
}

impl Read for AudioFile {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        match *self {
            AudioFile::Cached(ref mut file) => file.read(output),
            AudioFile::Streaming(ref mut file) => file.read(output),
        }
    }
}

impl Seek for AudioFile {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        match *self {
            AudioFile::Cached(ref mut file) => file.seek(pos),
            AudioFile::Streaming(ref mut file) => file.seek(pos),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    pub(super) fn stream(file: &NamedTempFile, size: usize) -> AudioFileStreaming {
        let mut downloaded = RangeSet::new();
        downloaded.add_range(&Range::new(0, size));
        AudioFileStreaming {
            read_file: file.reopen().unwrap(),
            position: 0,
            probe: ProbeWindow::default(),
            stream_loader_command_tx: mpsc::unbounded_channel().0,
            shared: Arc::new(AudioFileShared {
                cdn_url: String::new(),
                file_size: size,
                bytes_per_second: 20000,
                cond: Condvar::new(),
                download_status: Mutex::new(AudioFileDownloadStatus {
                    failures: 0,
                    closed: false,
                    interrupted: false,
                    requested: downloaded.clone(),
                    downloaded,
                }),
                paused: AtomicBool::new(false),
                download_streaming: AtomicBool::new(true),
                ping_time_ms: AtomicUsize::new(0),
                read_position: AtomicUsize::new(0),
                throughput: AtomicUsize::new(0),
            }),
        }
    }

    #[test]
    fn opening_reserves_only_the_advertised_prefix_without_publishing_audio() {
        let status = AudioFileDownloadStatus::opening(Range::new(0, 4096));
        assert_eq!(
            status.requested.contained_length_from_value(144),
            4096 - 144
        );
        assert!(!status.requested.contains(4096));
        assert!(!status.downloaded.contains(144));
    }

    #[test]
    fn content_ranges_require_valid_inclusive_bounds() {
        let mut headers = hyper::HeaderMap::new();
        for invalid in [
            "bytes 2-1/3",
            "bytes 0-3/3",
            "bytes 0-1",
            "bytes /",
            "bytes 0-18446744073709551615/1",
        ] {
            headers.insert(CONTENT_RANGE, invalid.parse().unwrap());
            assert!(content_range(&headers).is_err());
        }
        headers.insert(CONTENT_RANGE, "bytes 5-7/8".parse().unwrap());
        let (span, total) = content_range(&headers).unwrap();
        assert_eq!((span.start, span.length, total), (5, 3, 8));
    }

    #[test]
    fn closing_a_stream_wakes_a_blocked_reader_and_prevents_new_waits() {
        let mut reader = stream(&NamedTempFile::new().unwrap(), 64);
        let (tx, mut rx) = mpsc::unbounded_channel();
        reader.stream_loader_command_tx = tx;
        {
            let mut status = reader.shared.download_status.lock().unwrap();
            status.requested = RangeSet::new();
            status.downloaded = RangeSet::new();
        }
        let mut audio = AudioFile::Streaming(reader);
        let ctl = audio.get_stream_loader_controller().unwrap();
        let worker = std::thread::spawn(move || audio.read_exact(&mut [0; 4]));
        assert!(matches!(
            rx.blocking_recv(),
            Some(StreamLoaderCommand::Buffer { wait: 1, .. })
        ));
        ctl.close();
        assert_eq!(
            worker.join().unwrap().unwrap_err().kind(),
            io::ErrorKind::BrokenPipe
        );
        assert!(ctl.fetch_next_and_wait(64, 4).is_err());
    }

    #[test]
    fn superseding_a_seek_wakes_reader_and_resume_waits_without_closing_the_stream() {
        let mut file = NamedTempFile::new().unwrap();
        file.write_all(b"abcd").unwrap();
        let mut reader = stream(&file, 4);
        let (tx, mut rx) = mpsc::unbounded_channel();
        reader.stream_loader_command_tx = tx;
        let shared = reader.shared.clone();
        let range = Range::new(0, 4);
        shared
            .download_status
            .lock()
            .unwrap()
            .downloaded
            .subtract_range(&range);
        let mut audio = AudioFile::Streaming(reader);
        let ctl = audio.get_stream_loader_controller().unwrap();
        let blocked = std::thread::spawn(move || {
            assert_eq!(
                audio.read_exact(&mut [0; 4]).unwrap_err().kind(),
                io::ErrorKind::BrokenPipe
            );
            audio
        });
        assert!(matches!(
            rx.blocking_recv(),
            Some(StreamLoaderCommand::Prioritize(0))
        ));
        ctl.interrupt_reads(true);
        let mut audio = blocked.join().unwrap();
        ctl.interrupt_reads(false);

        let resume = ctl.clone();
        let waiting = std::thread::spawn(move || resume.fetch_next_and_wait(4, 4));
        assert!(matches!(
            rx.blocking_recv(),
            Some(StreamLoaderCommand::Buffer { wait: 4, .. })
        ));
        ctl.interrupt_reads(true);
        assert!(waiting.join().unwrap().is_err());
        assert!(ctl.fetch_next_and_wait(4, 4).is_err());
        ctl.interrupt_reads(false);
        shared
            .download_status
            .lock()
            .unwrap()
            .downloaded
            .add_range(&range);
        ctl.fetch_next_and_wait(4, 4).unwrap();
        let mut buf = [0; 4];
        audio.read_exact(&mut buf).unwrap();
        assert_eq!(&buf, b"abcd");
    }

    #[test]
    fn a_sequential_read_prioritizes_the_first_missing_byte_even_when_reserved() {
        let mut file = NamedTempFile::new().unwrap();
        file.write_all(b"abcd").unwrap();
        let mut reader = stream(&file, 4);
        let (tx, mut rx) = mpsc::unbounded_channel();
        reader.stream_loader_command_tx = tx;
        let shared = reader.shared.clone();
        let tail = Range::new(2, 2);
        shared
            .download_status
            .lock()
            .unwrap()
            .downloaded
            .subtract_range(&tail);
        let worker = std::thread::spawn(move || {
            let mut buf = [0; 4];
            reader.read_exact(&mut buf).unwrap();
            buf
        });
        assert!(matches!(
            rx.blocking_recv(),
            Some(StreamLoaderCommand::Prioritize(2))
        ));
        shared
            .download_status
            .lock()
            .unwrap()
            .downloaded
            .add_range(&tail);
        shared.cond.notify_all();
        assert_eq!(worker.join().unwrap(), *b"abcd");
    }

    #[test]
    fn interrupted_reads_retry_only_the_missing_suffix_once() {
        for recover in [true, false] {
            let mut file = NamedTempFile::new().unwrap();
            file.write_all(b"abcd").unwrap();
            let mut reader = stream(&file, 4);
            reader.seek(SeekFrom::Start(2)).unwrap();
            let (tx, mut rx) = mpsc::unbounded_channel();
            reader.stream_loader_command_tx = tx;
            let shared = reader.shared.clone();
            let tail = Range::new(2, 2);
            {
                let mut status = shared.download_status.lock().unwrap();
                status.downloaded.subtract_range(&tail);
                status.requested.subtract_range(&tail);
            }
            let worker = std::thread::spawn(move || {
                for attempt in 0..2 {
                    let Some(StreamLoaderCommand::Buffer {
                        window: range,
                        wait: 1,
                    }) = rx.blocking_recv()
                    else {
                        panic!("expected range request")
                    };
                    assert_eq!((range.start, range.length), (2, 2));
                    let mut status = shared.download_status.lock().unwrap();
                    if recover && attempt == 1 {
                        status.requested.add_range(&range);
                        status.downloaded.add_range(&range);
                    } else {
                        status.failures += 1;
                    }
                    shared.cond.notify_all();
                }
                assert!(rx.blocking_recv().is_none());
            });
            let mut buf = [0; 2];
            let result = reader.read_exact(&mut buf);
            drop(reader);
            worker.join().unwrap();
            assert_eq!(result.is_ok(), recover);
            if recover {
                assert_eq!(&buf, b"cd");
            }
        }
    }

    #[test]
    fn tail_hint_is_disjoint_from_the_opening_request() {
        let file = NamedTempFile::new().unwrap();
        let mut reader = stream(&file, 128_000);
        let (tx, mut rx) = mpsc::unbounded_channel();
        reader.stream_loader_command_tx = tx;
        let audio = AudioFile::Streaming(reader);
        for bytes in [0, 65_307, 128_001, usize::MAX] {
            audio.prefetch_tail(bytes);
        }
        assert!(rx.try_recv().is_err());
        audio.prefetch_tail(60_000);
        let Ok(StreamLoaderCommand::Fetch(window)) = rx.try_recv() else {
            panic!("missing tail request")
        };
        assert_eq!((window.start, window.end()), (68_000, 128_000));
    }

    #[test]
    fn larger_probes_require_both_read_history_and_bandwidth() {
        let reader = stream(&NamedTempFile::new().unwrap(), 600_000);
        let shared = &reader.shared;
        let mut hint = ProbeWindow::default();
        let block = 65_536;
        shared.set_ping_time(Duration::from_millis(100));
        shared.set_throughput(800_000);
        hint.reposition(65_307, 500_000, false);
        assert_eq!(hint.request(shared, block), 0);
        hint.reposition(573_728, 100_000, false);
        assert_eq!(hint.request(shared, block), 90_112);
        shared.set_throughput(100_000);
        assert_eq!(hint.request(shared, block), 0);
        shared.set_throughput(800_000);
        hint.reposition(400_000, 200_000, false);
        assert_eq!(hint.request(shared, block), block * 2);
        hint.reposition(280_000, 20_000, true);
        assert_eq!(hint.request(shared, block), 0);
    }

    #[test]
    fn learned_probe_stops_at_eof_and_leaves_an_existing_reservation_alone() {
        let file = NamedTempFile::new().unwrap();
        file.as_file().set_len(200_000).unwrap();
        for reserved in [true, false] {
            let mut reader = stream(&file, 200_000);
            let shared = reader.shared.clone();
            shared.set_download_streaming(false);
            shared.set_ping_time(Duration::from_millis(100));
            shared.set_throughput(800_000);
            let tail = Range::new(125_000, 75_000);
            {
                let mut status = shared.download_status.lock().unwrap();
                status.downloaded.subtract_range(&tail);
                if !reserved {
                    status.requested.subtract_range(&tail);
                }
            }
            reader.read_exact(&mut vec![0; 73_728]).unwrap();
            reader.seek(SeekFrom::Start(125_000)).unwrap();
            let (tx, mut rx) = mpsc::unbounded_channel();
            reader.stream_loader_command_tx = tx;
            let worker = std::thread::spawn(move || {
                match rx.blocking_recv().unwrap() {
                    StreamLoaderCommand::Prioritize(125_000) if reserved => (),
                    StreamLoaderCommand::Buffer { window, wait: 1 } if !reserved => {
                        assert_eq!((window.start, window.length), (tail.start, tail.length));
                    }
                    other => panic!("unexpected command {other:?}"),
                }
                let mut status = shared.download_status.lock().unwrap();
                status.requested.add_range(&tail);
                status.downloaded.add_range(&tail);
                shared.cond.notify_all();
            });
            assert_eq!(reader.read(&mut [0; 8]).unwrap(), 8);
            worker.join().unwrap();
        }
    }

    #[test]
    fn paused_stream_skips_backfill_but_keeps_its_explicit_buffer() {
        let file = NamedTempFile::new().unwrap();
        let mut reader = stream(&file, 600_000);
        let (tx, mut rx) = mpsc::unbounded_channel();
        reader.stream_loader_command_tx = tx;
        let shared = reader.shared.clone();
        *shared.download_status.lock().unwrap() =
            AudioFileDownloadStatus::opening(Range::new(0, 65_536));
        let mut audio = AudioFile::Streaming(reader);
        let ctl = audio.get_stream_loader_controller().unwrap();
        assert!(shared.can_backfill());
        ctl.set_paused(true);
        assert!(!shared.can_backfill());

        // Seeking temporarily changes the download strategy. It must
        // neither resume backfill nor suppress an explicit read-ahead.
        audio.seek(SeekFrom::Start(200_000)).unwrap();
        assert!(shared.is_download_streaming());
        assert!(!shared.can_backfill());
        assert!(matches!(
            rx.try_recv(),
            Ok(StreamLoaderCommand::Prioritize(200_000))
        ));
        ctl.fetch_next_and_wait(100_000, 0).unwrap();
        let Ok(StreamLoaderCommand::Fetch(window)) = rx.try_recv() else {
            panic!("missing buffer request");
        };
        assert_eq!((window.start, window.length), (200_000, 100_000));
        ctl.set_paused(false);
        assert!(shared.can_backfill());
        ctl.set_random_access_mode();
        assert!(!shared.can_backfill());
    }

    #[test]
    fn only_prime_selected_streams_when_latency_consumes_the_startup_buffer() {
        let mut reader = stream(&NamedTempFile::new().unwrap(), 600_000);
        let (tx, mut rx) = mpsc::unbounded_channel();
        reader.stream_loader_command_tx = tx;
        let shared = reader.shared.clone();
        shared.download_status.lock().unwrap().requested = RangeSet::new();
        let ctl = AudioFile::Streaming(reader)
            .get_stream_loader_controller()
            .unwrap();
        ctl.prime_playback();
        shared.set_ping_time(Duration::from_millis(35));
        ctl.prime_playback();
        assert!(rx.try_recv().is_err());
        shared.set_ping_time(Duration::from_millis(300));
        ctl.prime_playback();
        assert!(matches!(rx.try_recv(), Ok(StreamLoaderCommand::Fetch(_))));
    }

    #[test]
    fn prime_slow_transfers_before_the_buffered_page_runs_out() {
        let mut reader = stream(&NamedTempFile::new().unwrap(), 600_000);
        let (tx, mut rx) = mpsc::unbounded_channel();
        reader.stream_loader_command_tx = tx;
        let shared = reader.shared.clone();
        {
            let mut status = shared.download_status.lock().unwrap();
            status.requested = RangeSet::new();
            status.downloaded = RangeSet::new();
        }
        let ctl = AudioFile::Streaming(reader)
            .get_stream_loader_controller()
            .unwrap();

        shared.set_throughput(35_000);
        ctl.prime_playback(); // Still missing the response time.
        shared.set_ping_time(Duration::from_millis(180));
        for rate in [0, 200_000, 2 * shared.bytes_per_second] {
            shared.set_throughput(rate);
            ctl.prime_playback();
        }
        assert!(rx.try_recv().is_err());

        shared.set_throughput(35_000);
        {
            let mut status = shared.download_status.lock().unwrap();
            let prefix = Range::new(0, shared.bytes_per_second);
            status.requested.add_range(&prefix);
            status.downloaded.add_range(&prefix);
        }
        ctl.prime_playback();
        assert!(rx.try_recv().is_err());
        shared.set_read_position(1);
        ctl.prime_playback();
        let Ok(StreamLoaderCommand::Fetch(window)) = rx.try_recv() else {
            panic!("slow transfer did not request a playback window");
        };
        assert_eq!((window.start, window.length), (1, 100_000));
    }

    #[test]
    fn seek_requests_one_window_and_waits_only_for_the_prefix() {
        let mut reader = stream(&NamedTempFile::new().unwrap(), 600_000);
        let (tx, mut rx) = mpsc::unbounded_channel();
        reader.stream_loader_command_tx = tx;
        {
            let mut status = reader.shared.download_status.lock().unwrap();
            let tail = Range::new(20_000, 580_000);
            status.downloaded.subtract_range(&tail);
            status.requested.subtract_range(&tail);
        }
        let ctl = AudioFile::Streaming(reader)
            .get_stream_loader_controller()
            .unwrap();
        ctl.fetch_next_and_wait(600_000, 20_000).unwrap();
        let StreamLoaderCommand::Fetch(range) = rx.try_recv().unwrap() else {
            panic!("expected fetch")
        };
        assert_eq!((range.start, range.length), (0, 600_000));
        ctl.fetch_next_and_wait(0, 20_000).unwrap();
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn reads_follow_the_reader_even_when_the_writer_seeks() -> io::Result<()> {
        let mut writer = NamedTempFile::new()?;
        writer.write_all(b"abcdefgh")?;
        let mut reader = stream(&writer, 8);
        let mut buf = [0; 3];
        reader.read_exact(&mut buf)?;
        assert_eq!(&buf, b"abc");
        writer.seek(SeekFrom::Start(6))?;
        writer.write_all(b"GH")?;
        reader.read_exact(&mut buf)?;
        assert_eq!(&buf, b"def");
        assert_eq!(reader.read(&mut buf)?, 2);
        assert_eq!(&buf[..2], b"GH");
        assert_eq!(reader.read(&mut buf)?, 0);
        reader.seek(SeekFrom::Current(-4))?;
        reader.read_exact(&mut buf)?;
        assert_eq!(&buf, b"efG");
        assert_eq!(reader.seek(SeekFrom::End(-1))?, 7);
        assert_eq!(reader.seek(SeekFrom::End(0))?, 8);
        assert!(reader.seek(SeekFrom::Current(-9)).is_err());
        assert_eq!(reader.seek(SeekFrom::End(1))?, 9);
        assert_eq!(reader.read(&mut buf)?, 0);
        reader.rewind()?;
        reader.read_exact(&mut buf)?;
        assert_eq!(&buf, b"abc");
        Ok(())
    }
}

#[test]
#[ignore = "isolated completed download benchmark"]
fn measure_cache_publish() {
    use librespot_core::cache::Cache;
    use std::io::Write;
    use std::time::Instant;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("cache");
    let cache = Cache::new(None, None, Some(&root), Some(64 << 20)).unwrap();
    for mib in [1, 8, 32] {
        let bytes = vec![0x53; mib << 20];
        let mut times = vec![];
        for i in 0..13 {
            let mut tmp = NamedTempFile::new_in(dir.path()).unwrap();
            tmp.write_all(&bytes).unwrap();
            tmp.rewind().unwrap();
            let reader = tmp.reopen().unwrap();
            let id = FileId([i; 20]);
            let now = Instant::now();
            let path = cache.save_download(id, tmp).unwrap();
            times.push(now.elapsed().as_micros());
            assert_eq!(reader.metadata().unwrap().len(), bytes.len() as u64);
            assert_eq!(fs::read(path).unwrap(), bytes);
            cache.remove_file(id).unwrap();
        }
        times.sort_unstable();
        eprintln!("publish {mib} median_us={} max_us={}", times[6], times[12]);
    }
}
