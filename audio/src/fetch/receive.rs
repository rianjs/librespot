use std::{
    cmp::{max, min},
    collections::VecDeque,
    io::{Seek, SeekFrom, Write},
    sync::Arc,
    time::{Duration, Instant},
};

use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use http_body_util::BodyExt;
use hyper::StatusCode;
use tempfile::NamedTempFile;
use tokio::sync::{mpsc, oneshot};

use librespot_core::{Error, http_client::HttpClient, session::Session};

use crate::range_set::Range;

use super::{
    AudioFetchParams, AudioFileError, AudioFileResult, AudioFileShared, StreamLoaderCommand,
    StreamingRequest,
};

struct PartialFileData {
    offset: usize,
    data: Bytes,
}

enum ReceivedData {
    Throughput(usize),
    ResponseTime(Duration),
    Data(PartialFileData),
    Finished(Result<Option<Range>, Error>),
}

const ONE_SECOND: Duration = Duration::from_secs(1);
const DOWNLOAD_STATUS_POISON_MSG: &str = "audio download status mutex should not be poisoned";

async fn receive_data(
    shared: Arc<AudioFileShared>,
    file_data_tx: mpsc::Sender<ReceivedData>,
    request: StreamingRequest,
    interrupt: oneshot::Receiver<()>,
) -> AudioFileResult {
    // Cancel queued requests, headers, backoff and body reads on track changes.
    tokio::select! {
        biased;
        _ = file_data_tx.closed() => Ok(()),
        result = download(shared, &file_data_tx, request, interrupt) => {
            // FIFO ordering puts the completion after every accepted chunk.
            file_data_tx.send(ReceivedData::Finished(result)).await?;
            Ok(())
        },
    }
}

async fn receive_body(
    mut frames: impl futures_util::Stream<Item = Result<Bytes, hyper::Error>> + Unpin,
    tx: &mpsc::Sender<ReceivedData>,
    start: usize,
    length: usize,
    published: &mut usize,
) -> AudioFileResult {
    // Forward the first frame immediately, then batch small network fragments.
    // Keep the final batch until clean EOF so a failed response cannot seal the cache.
    let mut pending = BytesMut::new();
    // While the decoder has little runway, a slow response can take
    // longer than the entire PCM queue to fill a 64 KiB batch. Publish
    // available bytes on arrival, without scheduling a timer per request.
    const OPENING: usize = 192 * 1024;
    let mut last_publish = Instant::now();
    while let Some(frame) = frames.next().await {
        let mut frame = frame?;
        if frame.len() > length - *published - pending.len() {
            return Err(Error::data_loss("oversized audio range"));
        }
        while !frame.is_empty() {
            // An Ogg probe may need a whole page (up to 65,307 bytes)
            // plus decoder read-ahead. Don't make each step of a seek
            // wait for a bulk batch before the next probe can start.
            let target = if *published < 96 * 1024 {
                16 * 1024
            } else {
                64 * 1024
            };
            let count = frame.len().min(target - pending.len());
            let chunk = frame.split_to(count);
            let data = if pending.is_empty()
                && (*published == 0 || count == target)
                && *published + count < length
            {
                chunk
            } else {
                pending.extend_from_slice(&chunk);
                if *published + pending.len() == length {
                    continue;
                }
                if pending.len() < target
                    && (*published >= OPENING
                        || last_publish.elapsed() < Duration::from_millis(100))
                {
                    continue;
                }
                pending.split().freeze()
            };
            let offset = start + *published;
            let size = data.len();
            tx.send(ReceivedData::Data(PartialFileData { offset, data }))
                .await?;
            *published += size;
            if *published < OPENING {
                last_publish = Instant::now();
            }
        }
    }
    if *published + pending.len() != length {
        return Err(Error::data_loss("truncated audio range"));
    }
    if !pending.is_empty() {
        tx.send(ReceivedData::Data(PartialFileData {
            offset: start + *published,
            data: pending.freeze(),
        }))
        .await?;
        *published = length;
    }
    Ok(())
}

async fn download(
    shared: Arc<AudioFileShared>,
    file_data_tx: &mpsc::Sender<ReceivedData>,
    mut request: StreamingRequest,
    mut interrupt: oneshot::Receiver<()>,
) -> Result<Option<Range>, Error> {
    let mut actual_length = 0;

    let request_time = Instant::now();
    let mut measure_ping_time = true;
    let mut measure_throughput = true;

    let result: Result<_, Error> = 'response: {
        let response = match request.initial_response.take() {
            Some(data) => {
                // the request was already made outside of this function
                measure_ping_time = false;
                measure_throughput = false;

                data
            }
            None => match tokio::select! {
                response = request.streamer.next() => response,
                _ = &mut interrupt => return Ok(Some(Range::new(request.offset, request.length))),
            } {
                Some(Ok(response)) => response,
                Some(Err(e)) => break 'response Err(e.into()),
                None => break 'response Err(AudioFileError::NoData.into()),
            },
        };

        if measure_ping_time {
            let duration = Instant::now().duration_since(request_time);
            // may be zero if we are handling an initial response
            if duration.as_millis() > 0 {
                file_data_tx
                    .send(ReceivedData::ResponseTime(duration))
                    .await?;
            }
        }

        let code = response.status();
        if code != StatusCode::PARTIAL_CONTENT {
            if code == StatusCode::TOO_MANY_REQUESTS {
                if let Some(duration) = HttpClient::get_retry_after(response.headers()) {
                    warn!(
                        "Rate limiting, retrying in {} seconds...",
                        duration.as_secs()
                    );
                    // Seeks must also honor the server's backoff.
                    tokio::time::sleep(duration).await;
                }
            }

            break 'response Err(AudioFileError::StatusCode(code).into());
        }

        // Check the exact placement before exposing any prefix to the decoder.
        match super::content_range(response.headers()) {
            Ok((range, total))
                if range.start == request.offset
                    && range.length == request.length
                    && total == shared.file_size => {}
            _ => break 'response Err(Error::data_loss("unexpected audio content range")),
        }
        tokio::select! {
            result = receive_body(response.into_body().into_data_stream(),
                file_data_tx, request.offset, request.length, &mut actual_length) => result,
            _ = interrupt => return Ok(Some(Range::new(request.offset + actual_length,
                request.length - actual_length))),
        }
    };

    drop(request.streamer);

    if measure_throughput {
        let duration = Instant::now().duration_since(request_time).as_millis();
        if actual_length > 0 && duration > 0 {
            let throughput = ONE_SECOND.as_millis() as usize * actual_length / duration as usize;
            file_data_tx
                .send(ReceivedData::Throughput(throughput))
                .await?;
        }
    }

    let bytes_remaining = request.length - actual_length;
    if bytes_remaining > 0 {
        {
            let missing_range = Range::new(request.offset + actual_length, bytes_remaining);
            let mut download_status = shared
                .download_status
                .lock()
                .expect(DOWNLOAD_STATUS_POISON_MSG);
            download_status.requested.subtract_range(&missing_range);
            download_status.failures = download_status.failures.wrapping_add(1);
            shared.cond.notify_all();
        }
    }

    if let Err(e) = result {
        error!(
            "Streamer error requesting range {} +{}: {:?}",
            request.offset, request.length, e
        );
        return Err(e);
    }

    Ok(None)
}

#[derive(Default)]
struct DownloadQueue {
    pending: VecDeque<Range>,
    priority: Option<usize>,
    active: Option<Range>,
    interrupt: Option<oneshot::Sender<()>>,
}

impl DownloadQueue {
    // Split a distant seek out of a queued range. Preserve the skipped prefix
    // for later cache completion without downloading any published bytes twice.
    fn next(&mut self, minimum: usize, cursor: Option<usize>) -> Option<Range> {
        let demand = self.priority.and_then(|pos| {
            self.pending
                .iter()
                .position(|r| r.start <= pos && pos < r.end())
                .map(|index| (index, pos))
        });
        // After an explicit demand is satisfied, finish buffering the
        // new position before returning to pre-seek reservations.
        let selection = demand.or_else(|| {
            let pos = cursor?;
            self.pending
                .iter()
                .enumerate()
                .filter(|(_, r)| r.end() > pos)
                .min_by_key(|(_, r)| r.start)
                .map(|(index, _)| (index, pos))
        });
        let Some((index, pos)) = selection else {
            return self.pending.pop_front();
        };

        let range = self.pending.remove(index)?;
        if demand.is_some() {
            self.priority = None;
        }
        if pos > range.start && pos - range.start >= minimum {
            self.pending
                .push_back(Range::new(range.start, pos - range.start));
            return Some(Range::new(pos, range.end() - pos));
        }
        Some(range)
    }
}

struct AudioFileFetch {
    queue: DownloadQueue,
    session: Session,
    shared: Arc<AudioFileShared>,
    output: Option<NamedTempFile>,
    // The decoder reads through a separately reopened file handle.
    write_position: Option<usize>,

    file_data_tx: mpsc::Sender<ReceivedData>,
    complete_tx: Option<oneshot::Sender<NamedTempFile>>,
    network_response_times: Vec<Duration>,

    params: AudioFetchParams,
}

// Might be replaced by enum from std once stable
#[derive(PartialEq, Eq)]
enum ControlFlow {
    Break,
    Continue,
    SkipPrefetch,
}

impl Drop for AudioFileFetch {
    fn drop(&mut self) {
        // Include early exits such as request creation and disk write errors.
        self.shared.close_download();
    }
}

impl AudioFileFetch {
    fn start(&mut self, request: StreamingRequest) {
        let (tx, rx) = oneshot::channel();
        self.queue.active = Some(Range::new(request.offset, request.length));
        self.queue.interrupt = Some(tx);
        self.session.spawn(receive_data(
            self.shared.clone(),
            self.file_data_tx.clone(),
            request,
            rx,
        ));
    }

    fn dispatch(&mut self) -> AudioFileResult {
        if let Some(active) = self.queue.active {
            if let Some(pos) = self.queue.priority {
                if pos >= active.start
                    && pos < active.end()
                    && pos - active.start < self.params.minimum_download_size
                {
                    self.queue.priority = None;
                } else if (pos >= active.start && pos < active.end())
                    || self
                        .queue
                        .pending
                        .iter()
                        .any(|r| r.start <= pos && pos < r.end())
                {
                    if let Some(tx) = self.queue.interrupt.take() {
                        let _ = tx.send(());
                    }
                }
            }
        } else {
            let cursor = (self.queue.pending.len() > 1 && self.shared.is_download_streaming())
                .then(|| self.shared.read_position());
            let Some(range) = self.queue.next(self.params.minimum_download_size, cursor) else {
                return Ok(());
            };
            // Construct the HTTP request only when it wins the slot.
            let streamer = self.session.spclient().stream_from_cdn(
                &self.shared.cdn_url,
                range.start,
                range.length,
            )?;
            self.start(StreamingRequest {
                streamer,
                initial_response: None,
                offset: range.start,
                length: range.length,
            });
        }
        Ok(())
    }

    fn download_range(&mut self, offset: usize, mut length: usize, wait: usize) -> AudioFileResult {
        if length < self.params.minimum_download_size {
            length = self.params.minimum_download_size;
        }

        // If we are in streaming mode (so not seeking) then start downloading as large
        // of chunks as possible for better throughput and improved CPU usage, while
        // still being reasonably responsive (~1 second) in case we want to seek.
        if self.shared.is_download_streaming() {
            let throughput = self.shared.throughput();
            length = max(length, throughput);
        }

        if offset >= self.shared.file_size {
            return Ok(());
        }
        length = length.min(self.shared.file_size - offset);
        let window = Range::new(offset, length);

        let mut download_status = self
            .shared
            .download_status
            .lock()
            .expect(DOWNLOAD_STATUS_POISON_MSG);

        if wait > 0 {
            let ready = download_status
                .downloaded
                .contained_length_from_value(offset);
            if ready < wait {
                self.queue.priority = Some(offset + ready);
            }
        }
        // Every byte in the window was either requested already or is now
        // queued. Reserve it once, after borrowing the set to find holes.
        let pending = &mut self.queue.pending;
        let before = pending.len();
        pending.extend(download_status.requested.gaps(window));
        if pending.len() != before {
            download_status.requested.add_range(&window);
        }
        Ok(())
    }

    fn pre_fetch_more_data(&mut self, bytes: usize) -> AudioFileResult {
        let next = {
            let status = self
                .shared
                .download_status
                .lock()
                .expect(DOWNLOAD_STATUS_POISON_MSG);
            let size = self.shared.file_size;
            let pos = self.shared.read_position().min(size);
            // Prefer the next gap at or after the reader. Wrap only after
            // everything from there to EOF has been requested.
            let mut tail = status.requested.gaps(Range::new(pos, size - pos));
            tail.next()
                .or_else(|| status.requested.gaps(Range::new(0, pos)).next())
        };
        if let Some(range) = next {
            self.download_range(range.start, min(range.length, bytes), 0)?;
        }
        Ok(())
    }

    fn handle_file_data(&mut self, data: ReceivedData) -> Result<ControlFlow, Error> {
        match data {
            ReceivedData::Throughput(mut throughput) => {
                if throughput < self.params.minimum_throughput {
                    warn!(
                        "Throughput {} kbps lower than minimum {}, setting to minimum",
                        throughput / 1000,
                        self.params.minimum_throughput / 1000,
                    );
                    throughput = self.params.minimum_throughput;
                }

                let old_throughput = self.shared.throughput();
                let avg_throughput = if old_throughput > 0 {
                    (old_throughput + throughput) / 2
                } else {
                    throughput
                };

                // print when the new estimate deviates by more than 10% from the last
                if f32::abs((avg_throughput as f32 - old_throughput as f32) / old_throughput as f32)
                    > 0.1
                {
                    trace!(
                        "Throughput now estimated as: {} kbps",
                        avg_throughput / 1000
                    );
                }

                self.shared.set_throughput(avg_throughput);
            }
            ReceivedData::ResponseTime(mut response_time) => {
                if response_time > self.params.maximum_assumed_ping_time {
                    warn!(
                        "Time to first byte {} ms exceeds maximum {}, setting to maximum",
                        response_time.as_millis(),
                        self.params.maximum_assumed_ping_time.as_millis()
                    );
                    response_time = self.params.maximum_assumed_ping_time;
                }

                let old_ping_time_ms = self.shared.ping_time().as_millis();

                // prune old response times. Keep at most two so we can push a third.
                while self.network_response_times.len() >= 3 {
                    self.network_response_times.remove(0);
                }

                // record the response time
                self.network_response_times.push(response_time);

                // stats::median is experimental. So we calculate the median of up to three ourselves.
                let ping_time = {
                    match self.network_response_times.len() {
                        1 => self.network_response_times[0],
                        2 => (self.network_response_times[0] + self.network_response_times[1]) / 2,
                        3 => {
                            let mut times = self.network_response_times.clone();
                            times.sort_unstable();
                            times[1]
                        }
                        _ => unreachable!(),
                    }
                };

                // print when the new estimate deviates by more than 10% from the last
                if f32::abs(
                    (ping_time.as_millis() as f32 - old_ping_time_ms as f32)
                        / old_ping_time_ms as f32,
                ) > 0.1
                {
                    trace!(
                        "Time to first byte now estimated as: {} ms",
                        ping_time.as_millis()
                    );
                }

                // store our new estimate for everyone to see
                self.shared.set_ping_time(ping_time);
            }
            ReceivedData::Finished(remainder) => {
                self.queue.active = None;
                self.queue.interrupt = None;
                match remainder {
                    Ok(Some(range)) => self.queue.pending.push_back(range),
                    Ok(None) => {}
                    // Only a waiting reader should retry a failed range.
                    Err(_) => return Ok(ControlFlow::SkipPrefetch),
                }
            }
            ReceivedData::Data(data) => {
                if let Some(active) = self
                    .queue
                    .active
                    .as_mut()
                    .filter(|r| r.start == data.offset)
                {
                    active.start += data.data.len();
                    active.length -= data.data.len();
                }
                match self.output.as_mut() {
                    Some(output) => {
                        if self.write_position != Some(data.offset) {
                            output.seek(SeekFrom::Start(data.offset as u64))?;
                        }
                        output.write_all(data.data.as_ref())?;
                        self.write_position = Some(data.offset + data.data.len());
                    }
                    None => return Err(AudioFileError::Output.into()),
                }

                let received_range = Range::new(data.offset, data.data.len());

                let full = {
                    let mut download_status = self
                        .shared
                        .download_status
                        .lock()
                        .expect(DOWNLOAD_STATUS_POISON_MSG);
                    download_status.downloaded.add_range(&received_range);
                    self.shared.cond.notify_all();

                    download_status.downloaded.contained_length_from_value(0)
                        >= self.shared.file_size
                };

                if full {
                    self.finish()?;
                    return Ok(ControlFlow::Break);
                }
            }
        }

        Ok(ControlFlow::Continue)
    }

    fn handle_stream_loader_command(
        &mut self,
        cmd: StreamLoaderCommand,
    ) -> Result<ControlFlow, Error> {
        match cmd {
            StreamLoaderCommand::Prioritize(position) => self.queue.priority = Some(position),
            StreamLoaderCommand::Fetch(request) => {
                self.download_range(request.start, request.length, 0)?
            }
            StreamLoaderCommand::Buffer { window, wait } => {
                self.download_range(window.start, window.length, wait)?
            }
            StreamLoaderCommand::Close => return Ok(ControlFlow::Break),
        }

        Ok(ControlFlow::Continue)
    }

    fn finish(&mut self) -> AudioFileResult {
        let output = self.output.take();

        let complete_tx = self.complete_tx.take();

        if let Some(mut output) = output {
            output.rewind()?;
            if let Some(complete_tx) = complete_tx {
                complete_tx
                    .send(output)
                    .map_err(|_| AudioFileError::Channel)?;
            }
        }

        Ok(())
    }
}

pub(super) async fn audio_file_fetch(
    session: Session,
    shared: Arc<AudioFileShared>,
    initial_request: StreamingRequest,
    output: NamedTempFile,
    mut stream_loader_command_rx: mpsc::UnboundedReceiver<StreamLoaderCommand>,
    complete_tx: oneshot::Sender<NamedTempFile>,
) -> AudioFileResult {
    let (file_data_tx, mut file_data_rx) = mpsc::channel(4);

    let params = AudioFetchParams::get();

    let mut fetch = AudioFileFetch {
        queue: DownloadQueue::default(),
        session: session.clone(),
        shared,
        output: Some(output),
        write_position: None,

        file_data_tx,
        complete_tx: Some(complete_tx),
        network_response_times: Vec::with_capacity(3),

        params: params.clone(),
    };

    // The decoder often asks for the last Ogg page before the opening
    // response has finished. Keep that one bounded prefix alive alongside
    // the demand slot, instead of cancelling and re-requesting its suffix.
    // Both tasks use the same bounded writer and close with the reader.
    let (_opening, rx) = oneshot::channel();
    let writer = fetch.file_data_tx.clone();
    let shared = fetch.shared.clone();
    session.spawn(async move {
        tokio::select! {
            biased;
            _ = writer.closed() => (),
            _ = download(shared, &writer, initial_request, rx) => (),
        }
    });
    loop {
        let mut allow_prefetch = true;
        tokio::select! {
            cmd = stream_loader_command_rx.recv() => {
                match cmd {
                        Some(cmd) => {
                            if fetch.handle_stream_loader_command(cmd)? == ControlFlow::Break {
                                break;
                            }
                        }
                        None => break,
                    }
                }
            data = file_data_rx.recv() => {
                match data {
                    Some(data) => {
                        match fetch.handle_file_data(data)? {
                            ControlFlow::Break => break,
                            ControlFlow::SkipPrefetch => allow_prefetch = false,
                            ControlFlow::Continue => {}
                        }
                    }
                    None => break,
                }
            },
            else => (),
        }

        fetch.dispatch()?;
        if allow_prefetch && fetch.shared.can_backfill() && fetch.queue.active.is_none() {
            let bytes_pending: usize = {
                let download_status = fetch
                    .shared
                    .download_status
                    .lock()
                    .expect(DOWNLOAD_STATUS_POISON_MSG);

                download_status
                    .requested
                    .len()
                    .saturating_sub(download_status.downloaded.len())
            };

            let ping_time_seconds = fetch.shared.ping_time().as_secs_f32();
            let throughput = fetch.shared.throughput();

            let desired_pending_bytes = max(
                (params.prefetch_threshold_factor
                    * ping_time_seconds
                    * fetch.shared.bytes_per_second as f32) as usize,
                (ping_time_seconds * throughput as f32) as usize,
            );

            if bytes_pending < desired_pending_bytes {
                fetch.pre_fetch_more_data(desired_pending_bytes - bytes_pending)?;
                fetch.dispatch()?;
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::stream;

    #[tokio::test]
    async fn sequential_writes_resume_at_the_right_offset_after_a_seek() {
        use std::io::Read;
        let file = NamedTempFile::new().unwrap();
        let reader = super::super::tests::stream(&file, 8);
        reader.shared.download_status.lock().unwrap().downloaded =
            crate::range_set::RangeSet::new();
        let (tx, rx) = oneshot::channel();
        let mut fetch = AudioFileFetch {
            queue: DownloadQueue::default(),
            session: Session::new(Default::default(), None),
            shared: reader.shared,
            output: Some(file),
            write_position: None,
            file_data_tx: mpsc::channel(1).0,
            complete_tx: Some(tx),
            network_response_times: Vec::new(),
            params: AudioFetchParams::default(),
        };
        // Interleave opening bytes with the active tail probe. Only
        // that probe advances the cancellation/requeue cursor.
        fetch.queue.active = Some(Range::new(4, 4));
        for (offset, bytes, next) in [(4, b"ef", 6), (0, b"ab", 6), (2, b"cd", 6), (6, b"gh", 8)] {
            fetch
                .handle_file_data(ReceivedData::Data(PartialFileData {
                    offset,
                    data: Bytes::from_static(bytes),
                }))
                .unwrap();
            let active = fetch.queue.active.unwrap();
            assert_eq!((active.start, active.end()), (next, 8));
        }
        let mut contents = Vec::new();
        rx.await.unwrap().read_to_end(&mut contents).unwrap();
        assert_eq!(contents, b"abcdefgh");
    }

    #[tokio::test]
    async fn prefetch_follows_the_reader_then_backfills_without_duplicate_requests() {
        let file = NamedTempFile::new().unwrap();
        let reader = super::super::tests::stream(&file, 8 * 65536);
        {
            let mut status = reader.shared.download_status.lock().unwrap();
            status.downloaded = crate::range_set::RangeSet::new();
            status.requested.subtract_range(&Range::new(0, 65536));
            status
                .requested
                .subtract_range(&Range::new(3 * 65536, 65536));
            status
                .requested
                .subtract_range(&Range::new(5 * 65536, 65536));
        }
        reader.shared.set_read_position(2 * 65536);
        let mut fetch = AudioFileFetch {
            queue: DownloadQueue::default(),
            session: Session::new(Default::default(), None),
            shared: reader.shared,
            output: None,
            write_position: None,
            file_data_tx: mpsc::channel(1).0,
            complete_tx: None,
            network_response_times: Vec::new(),
            params: AudioFetchParams::default(),
        };
        fetch.pre_fetch_more_data(65536).unwrap();
        fetch.download_range(2 * 65536, 5 * 65536, 0).unwrap();
        fetch.pre_fetch_more_data(65536).unwrap();
        fetch.pre_fetch_more_data(65536).unwrap();
        let ranges: Vec<_> = fetch
            .queue
            .pending
            .iter()
            .map(|r| (r.start, r.length))
            .collect();
        assert_eq!(ranges, [(3 * 65536, 65536), (5 * 65536, 65536), (0, 65536)]);
    }

    #[tokio::test]
    async fn resume_promotes_the_gap_after_a_cached_prefix() {
        let file = NamedTempFile::new().unwrap();
        let reader = super::super::tests::stream(&file, 524_288);
        {
            let mut status = reader.shared.download_status.lock().unwrap();
            status
                .downloaded
                .subtract_range(&Range::new(65_536, 458_752));
        }
        let (tx, mut rx) = oneshot::channel();
        let mut fetch = AudioFileFetch {
            queue: DownloadQueue {
                pending: VecDeque::from([Range::new(65_536, 131_072)]),
                active: Some(Range::new(196_608, 327_680)),
                interrupt: Some(tx),
                priority: None,
            },
            session: Session::new(Default::default(), None),
            shared: reader.shared,
            output: None,
            write_position: None,
            file_data_tx: mpsc::channel(1).0,
            complete_tx: None,
            network_response_times: Vec::new(),
            params: AudioFetchParams::default(),
        };
        // A nearby target should leave the active connection alone.
        fetch.download_range(196_609, 65_536, 20_000).unwrap();
        fetch.dispatch().unwrap();
        assert!(matches!(
            rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        fetch.download_range(61_440, 65_536, 20_000).unwrap();
        fetch.dispatch().unwrap();
        assert!(rx.try_recv().is_ok());
        assert_eq!(fetch.queue.priority, Some(65_536));
        assert_eq!(fetch.queue.pending.len(), 1);
    }

    #[test]
    fn demand_then_playback_then_backfill_keeps_all_reserved_bytes() {
        let mut queue = DownloadQueue {
            pending: VecDeque::from([
                Range::new(0, 100),
                Range::new(900, 100),
                Range::new(300, 300),
                Range::new(700, 100),
            ]),
            priority: Some(10),
            ..Default::default()
        };
        for (start, length) in [(0, 100), (400, 200), (700, 100), (900, 100), (300, 100)] {
            let range = queue.next(64, Some(400)).unwrap();
            assert_eq!((range.start, range.length), (start, length));
        }
        assert!(queue.next(64, Some(400)).is_none());
    }

    #[test]
    fn seek_runs_before_backfill_and_preserves_the_unread_prefix() {
        let mut queue = DownloadQueue::default();
        queue.pending.push_back(Range::new(0, 64));
        queue.pending.push_back(Range::new(100, 400));
        queue.priority = Some(300);
        for (start, length) in [(300, 200), (0, 64), (100, 200)] {
            let range = queue.next(64, None).unwrap();
            assert_eq!((range.start, range.length), (start, length));
        }
        assert!(queue.next(64, None).is_none());
        queue.pending.push_back(Range::new(100, 400));
        queue.priority = Some(101);
        assert_eq!(queue.next(64, None).unwrap().length, 400);
        assert!(queue.next(64, None).is_none());
    }

    #[tokio::test]
    async fn slow_opening_publishes_partial_batches_but_not_the_final_byte_before_eof() {
        let frames = stream::iter([1, 2, 3, 4]).then(|byte| async move {
            if matches!(byte, 2 | 3) {
                tokio::time::sleep(Duration::from_millis(110)).await;
            }
            Ok(Bytes::from(vec![byte]))
        });
        let (tx, mut rx) = mpsc::channel(3);
        let mut published = 0;
        // The fourth byte invalidates the response. The third must still
        // be withheld even though it arrived after another long gap.
        assert!(
            receive_body(Box::pin(frames), &tx, 0, 3, &mut published)
                .await
                .is_err()
        );
        assert_eq!(published, 2);
        for offset in 0..2 {
            let ReceivedData::Data(part) = rx.try_recv().unwrap() else {
                panic!("missing data")
            };
            assert_eq!(part.offset, offset);
            assert_eq!(part.data.len(), 1);
        }
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn progressive_ranges_are_contiguous_and_bounded() {
        for fragment in [1, 8192, 65536, 200000] {
            let input: Vec<u8> = (0..200000).map(|i| i as u8).collect();
            let frames = stream::iter(
                input
                    .chunks(fragment)
                    .map(|slice| Ok(Bytes::copy_from_slice(slice))),
            );
            let (tx, mut rx) = mpsc::channel(1);
            let mut published = 0;
            let producer = async {
                receive_body(frames, &tx, 97, input.len(), &mut published)
                    .await
                    .unwrap();
                drop(tx);
            };
            let consumer = async {
                let mut received = 0;
                while let Some(ReceivedData::Data(part)) = rx.recv().await {
                    assert_eq!(part.offset, 97 + received);
                    assert!(part.data.len() <= 65536);
                    assert_eq!(&input[received..received + part.data.len()], &part.data[..]);
                    received += part.data.len();
                }
                assert_eq!(received, input.len());
            };
            tokio::join!(producer, consumer);
            assert_eq!(published, input.len());
        }
    }

    #[tokio::test]
    async fn incomplete_or_overlong_ranges_cannot_complete_the_cache() {
        for tail in [vec![], vec![2], vec![2, 3, 4], vec![2, 3, 4, 5]] {
            let (tx, mut rx) = mpsc::channel(4);
            let mut published = 0;
            let mut frames = vec![Ok(Bytes::from_static(&[1]))];
            frames.extend(tail.into_iter().map(|byte| Ok(Bytes::from(vec![byte]))));
            assert!(
                receive_body(stream::iter(frames), &tx, 0, 3, &mut published)
                    .await
                    .is_err()
            );
            assert_eq!(published, 1);
            assert!(matches!(rx.try_recv(), Ok(ReceivedData::Data(_))));
            assert!(rx.try_recv().is_err());
        }
    }
}
