//! Run with cargo run --release -p librespot-playback --example measure_decode -- file.ogg
//! Measures decoding and conversion to stereo f32 with local input in memory.
//! Excludes opening, the output device, and any network or authentication.
use std::{
    alloc::{GlobalAlloc, Layout, System},
    hint::black_box,
    io::Cursor,
    sync::atomic::{AtomicU64, Ordering::Relaxed},
    time::Instant,
};

use librespot_playback::decoder::{AudioDecoder, AudioPacket, SymphoniaDecoder};

struct CountingAllocator;
static CALLS: AtomicU64 = AtomicU64::new(0);
static BYTES: AtomicU64 = AtomicU64::new(0);

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

// SAFETY: requests are forwarded unchanged to System. The counters never allocate.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        CALLS.fetch_add(1, Relaxed);
        BYTES.fetch_add(layout.size() as u64, Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        CALLS.fetch_add(1, Relaxed);
        BYTES.fetch_add(layout.size() as u64, Relaxed);
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        CALLS.fetch_add(1, Relaxed);
        BYTES.fetch_add(new_size as u64, Relaxed);
        unsafe { System.realloc(ptr, layout, new_size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::args_os()
        .nth(1)
        .ok_or("expected a 44.1 kHz stereo file")?;
    let input = std::fs::read(path)?;
    println!("reuse,packets,samples,allocations,bytes,microseconds");
    for round in 0..12 {
        for reuse in [round % 2 != 0, round % 2 == 0] {
            let mut decoder =
                SymphoniaDecoder::new(Cursor::new(input.clone()), Default::default())?;
            let mut output = Vec::with_capacity(16384);
            let mut count = 0_u64;
            let mut total = 0;
            let calls = CALLS.load(Relaxed);
            let bytes = BYTES.load(Relaxed);
            let start = Instant::now();
            while let Some((_, packet)) = decoder.next_packet()? {
                let AudioPacket::Samples(samples) = packet else {
                    return Err("expected PCM".into());
                };
                output.clear();
                output.extend(samples.iter().map(|x| *x as f32));
                black_box(&output);
                count += 1;
                total += samples.len();
                if reuse {
                    decoder.recycle_samples(samples);
                }
            }
            let elapsed = start.elapsed().as_micros();
            let calls = CALLS.load(Relaxed) - calls;
            let bytes = BYTES.load(Relaxed) - bytes;
            if round > 0 {
                println!("{reuse},{count},{total},{calls},{bytes},{elapsed}");
            }
        }
    }
    Ok(())
}
