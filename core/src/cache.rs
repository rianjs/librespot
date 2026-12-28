use std::{
    cmp::Reverse,
    collections::HashSet,
    fs::{self, File},
    io::{self, Read, Seek, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, Weak},
    time::SystemTime,
};

use priority_queue::PriorityQueue;
use tempfile::NamedTempFile;
use thiserror::Error;

use crate::{Error, FileId, authentication::Credentials, error::ErrorKind};

const CACHE_LIMITER_POISON_MSG: &str = "cache limiter mutex should not be poisoned";

#[derive(Debug, Error)]
pub enum CacheError {
    #[error("audio cache location is not configured")]
    Path,
}

impl From<CacheError> for Error {
    fn from(err: CacheError) -> Self {
        Error::failed_precondition(err)
    }
}

/// Each path has one eviction record. Oldest access wins. When access
/// times tie, reclaim the larger file first.
struct SizeLimiter {
    queue: PriorityQueue<PathBuf, (Reverse<SystemTime>, u64)>,
    size_limit: u64,
    in_use: u64,
}

impl SizeLimiter {
    /// Creates a new instance with the given size limit.
    fn new(limit: u64) -> Self {
        Self {
            queue: PriorityQueue::new(),
            size_limit: limit,
            in_use: 0,
        }
    }

    /// Adds an entry to this data structure.
    ///
    /// If this file is already contained, it will be updated accordingly.
    fn add(&mut self, file: impl Into<PathBuf>, size: u64, accessed: SystemTime) {
        if let Some((_, old_size)) = self.queue.push(file.into(), (Reverse(accessed), size)) {
            self.in_use -= old_size;
        }
        self.in_use += size;
    }

    /// Returns true if the limit is exceeded.
    fn exceeds_limit(&self) -> bool {
        self.in_use > self.size_limit
    }

    /// Returns the least recently accessed file if the size of the cache exceeds
    /// the limit.
    ///
    /// The entry is removed from the data structure, but the caller is responsible
    /// to delete the file in the file system.
    fn pop_entry(&mut self) -> Option<(PathBuf, SystemTime, u64)> {
        if !self.exceeds_limit() {
            return None;
        }
        let (path, (Reverse(accessed), size)) = self.queue.pop()?;
        self.in_use -= size;
        Some((path, accessed, size))
    }

    /// Updates the timestamp of an existing element. Returns `true` if the item did exist.
    fn update(&mut self, file: &Path, access_time: SystemTime) -> bool {
        self.queue
            .change_priority_by(file, |(accessed, _)| *accessed = Reverse(access_time))
    }

    /// Removes an element with the specified path. Returns `true` if the item did exist.
    fn remove(&mut self, file: &Path) -> bool {
        let Some((_, (_, size))) = self.queue.remove(file) else {
            return false;
        };
        self.in_use -= size;
        true
    }
}

struct FsSizeLimiter {
    // Order on-disk changes with accounting, including eviction of a path
    // that another worker is replacing. Cache hits only need the index lock.
    mutation: Mutex<HashSet<PathBuf>>,
    limiter: Mutex<SizeLimiter>,
}

impl FsSizeLimiter {
    /// Reuse the directory entry and avoid following a substituted link.
    fn get_metadata(entry: &fs::DirEntry) -> io::Result<(SystemTime, u64)> {
        let metadata = entry.metadata()?;
        if !metadata.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "audio cache entry changed type",
            ));
        }

        // The first of the following timestamps which is available will be chosen as access time:
        // 1. Access time
        // 2. Modification time
        // 3. Creation time
        // 4. Current time
        let access_time = metadata
            .accessed()
            .or_else(|_| metadata.modified())
            .or_else(|_| metadata.created())
            .unwrap_or_else(|_| SystemTime::now());

        let size = metadata.len();

        Ok((access_time, size))
    }

    // A caller requesting an inventory needs a complete scan, without following links.
    // The legacy constructor still tolerates unreadable entries.
    fn init_dir(
        limiter: &mut SizeLimiter,
        path: &Path,
        inventory: &mut Option<&mut dyn FnMut(&Path)>,
        staging: &HashSet<PathBuf>,
    ) -> io::Result<()> {
        for entry in fs::read_dir(path)? {
            let entry = entry?;
            let mut load = || -> io::Result<()> {
                let path = entry.path();
                let kind = entry.file_type()?;
                if kind.is_symlink() && inventory.is_some() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "symlink in audio cache",
                    ));
                }
                if kind.is_dir() || kind.is_symlink() {
                    Self::init_dir(limiter, &path, inventory, staging)?;
                } else if staging.contains(&path) {
                    return Ok(());
                } else if kind.is_file() {
                    let (access_time, size) = Self::get_metadata(&entry)?;
                    if let Some(visit) = inventory {
                        visit(&path);
                    }
                    limiter.add(path, size, access_time);
                } else {
                    warn!("Unsupported file type in cache: {path:?}");
                }
                Ok(())
            };
            if let Err(e) = load() {
                if inventory.is_some() {
                    return Err(e);
                }
                warn!("Could not index {:?} in cache: {e}", entry.path());
            }
        }
        Ok(())
    }

    fn add(&self, file: &Path, size: u64) {
        self.limiter
            .lock()
            .expect(CACHE_LIMITER_POISON_MSG)
            .add(file, size, SystemTime::now())
    }

    fn touch(&self, file: &Path) -> bool {
        self.limiter
            .lock()
            .expect(CACHE_LIMITER_POISON_MSG)
            .update(file, SystemTime::now())
    }

    fn remove(&self, file: &Path) -> bool {
        self.limiter
            .lock()
            .expect(CACHE_LIMITER_POISON_MSG)
            .remove(file)
    }

    fn prune(&self) -> Result<(), Error> {
        let mut count = 0;
        let mut failed = Vec::new();
        let mut last_error = None;
        loop {
            // Drop the index guard before filesystem I/O so hits can still touch.
            let entry = self
                .limiter
                .lock()
                .expect(CACHE_LIMITER_POISON_MSG)
                .pop_entry();
            let Some((path, accessed, size)) = entry else {
                break;
            };
            match fs::remove_file(&path) {
                Ok(()) => count += 1,
                Err(e) if e.kind() == io::ErrorKind::NotFound => (),
                Err(e) => {
                    warn!("Could not remove file {path:?} from cache dir: {e}");
                    failed.push((path, accessed, size));
                    last_error = Some(e);
                }
            }
        }
        if count > 0 {
            info!("Removed {count} cache files.");
        }
        if let Some(err) = last_error {
            // Retry on the next save. Reinserting during the loop would
            // repeatedly select the same locked file.
            let mut limiter = self.limiter.lock().expect(CACHE_LIMITER_POISON_MSG);
            for (path, accessed, size) in failed {
                limiter.add(path, size, accessed);
            }
            return Err(err.into());
        }
        Ok(())
    }

    fn new(
        path: &Path,
        limit: u64,
        mut inventory: Option<&mut dyn FnMut(&Path)>,
    ) -> Result<Self, Error> {
        let mut limiter = SizeLimiter::new(limit);

        if let Err(e) = Self::init_dir(&mut limiter, path, &mut inventory, &HashSet::new()) {
            if inventory.is_some() {
                return Err(e.into());
            }
            warn!("Could not index audio cache {path:?}: {e}");
        }
        let cache = Self {
            mutation: Mutex::default(),
            limiter: Mutex::new(limiter),
        };
        cache.prune()?;
        Ok(cache)
    }
}

/// One directory across playback sessions. Outstanding publications keep
/// the index alive, but an idle owner holds no inventory in memory.
pub struct AudioCacheOwner {
    path: PathBuf,
    current: Mutex<Weak<FsSizeLimiter>>,
}

impl AudioCacheOwner {
    pub fn new(path: PathBuf) -> Self {
        Self {
            path,
            current: Mutex::default(),
        }
    }

    /// Includes detached writers even after the playback session has closed.
    pub fn active(&self) -> Option<Cache> {
        let limiter = self
            .current
            .lock()
            .expect(CACHE_LIMITER_POISON_MSG)
            .upgrade()?;
        Some(Cache {
            credentials_location: None,
            volume_location: None,
            audio_location: Some(self.path.clone()),
            size_limiter: Some(limiter),
        })
    }

    /// Rebuild inventory under the same publication lock as surviving
    /// writers. The visitor must not reenter this owner or mutate the cache.
    pub fn open(&self, limit: u64, mut visit: impl FnMut(&Path)) -> Result<Cache, Error> {
        let mut current = self.current.lock().expect(CACHE_LIMITER_POISON_MSG);
        let Some(limiter) = current.upgrade() else {
            let cache = Cache::new_audio_with_inventory(&self.path, limit, visit)?;
            *current = Arc::downgrade(cache.size_limiter.as_ref().expect("bounded audio cache"));
            return Ok(cache);
        };
        Cache::prepare_audio_directory(&self.path)?;
        {
            let staging = limiter.mutation.lock().expect(CACHE_LIMITER_POISON_MSG);
            let mut next = SizeLimiter::new(limit);
            let mut inventory: Option<&mut dyn FnMut(&Path)> = Some(&mut visit);
            FsSizeLimiter::init_dir(&mut next, &self.path, &mut inventory, &staging)?;
            *limiter.limiter.lock().expect(CACHE_LIMITER_POISON_MSG) = next;
            limiter.prune()?;
        }
        Ok(Cache {
            credentials_location: None,
            volume_location: None,
            audio_location: Some(self.path.clone()),
            size_limiter: Some(limiter),
        })
    }
}

// Keep a copy visible to clears and reopens until the temporary file is
// either published or removed, including on read errors and unwinding.
struct StagingPath<'a> {
    cache: &'a Cache,
    path: PathBuf,
}

impl Drop for StagingPath<'_> {
    fn drop(&mut self) {
        if let Some(mut staging) = self.cache.mutation_guard() {
            staging.remove(&self.path);
        }
    }
}

/// A cache for volume, credentials and audio files.
#[derive(Clone)]
pub struct Cache {
    credentials_location: Option<PathBuf>,
    volume_location: Option<PathBuf>,
    audio_location: Option<PathBuf>,
    size_limiter: Option<Arc<FsSizeLimiter>>,
}

impl Cache {
    pub fn new<P: AsRef<Path>>(
        credentials_path: Option<P>,
        volume_path: Option<P>,
        audio_path: Option<P>,
        size_limit: Option<u64>,
    ) -> Result<Self, Error> {
        let mut size_limiter = None;

        if let Some(location) = &credentials_path {
            fs::create_dir_all(location)?;
        }

        let credentials_location = credentials_path
            .as_ref()
            .map(|p| p.as_ref().join("credentials.json"));

        if let Some(location) = &volume_path {
            fs::create_dir_all(location)?;
        }

        let volume_location = volume_path.as_ref().map(|p| p.as_ref().join("volume"));

        if let Some(location) = &audio_path {
            fs::create_dir_all(location)?;

            if let Some(limit) = size_limit {
                let limiter = FsSizeLimiter::new(location.as_ref(), limit, None)?;
                size_limiter = Some(Arc::new(limiter));
            }
        }

        let audio_location = audio_path.map(|p| p.as_ref().to_owned());

        let cache = Cache {
            credentials_location,
            volume_location,
            audio_location,
            size_limiter,
        };

        Ok(cache)
    }

    /// Open a bounded audio-only cache, visiting regular files before eviction.
    /// Reject symlinks and scan errors before pruning. Discard the inventory on error.
    pub fn new_audio_with_inventory(
        path: &Path,
        limit: u64,
        mut visit: impl FnMut(&Path),
    ) -> Result<Self, Error> {
        Self::prepare_audio_directory(path)?;
        let limiter = FsSizeLimiter::new(path, limit, Some(&mut visit))?;
        Ok(Self {
            credentials_location: None,
            volume_location: None,
            audio_location: Some(path.to_owned()),
            size_limiter: Some(Arc::new(limiter)),
        })
    }

    fn prepare_audio_directory(path: &Path) -> Result<(), Error> {
        fs::create_dir_all(path)?;
        if fs::symlink_metadata(path)?.is_symlink() {
            return Err(
                io::Error::new(io::ErrorKind::InvalidData, "audio cache is a symlink").into(),
            );
        }
        Ok(())
    }

    /// Skip active copy destinations during a live directory clear.
    pub fn is_staging_file(&self, path: &Path) -> bool {
        self.mutation_guard()
            .is_some_and(|paths| paths.contains(path))
    }

    pub fn credentials(&self) -> Option<Credentials> {
        let location = self.credentials_location.as_ref()?;

        // This closure is just convencience to enable the question mark operator
        let read = || -> Result<Credentials, Error> {
            let mut file = File::open(location)?;
            let mut contents = String::new();
            file.read_to_string(&mut contents)?;
            Ok(serde_json::from_str(&contents)?)
        };

        match read() {
            Ok(c) => Some(c),
            Err(e) => {
                // If the file did not exist, the file was probably not written
                // before. Otherwise, log the error.
                if e.kind != ErrorKind::NotFound {
                    warn!("Error reading credentials from cache: {e}");
                }
                None
            }
        }
    }

    pub fn save_credentials(&self, cred: &Credentials) {
        if let Some(location) = &self.credentials_location {
            let result = File::create(location).and_then(|mut file| {
                let data = serde_json::to_string(cred)?;
                write!(file, "{data}")
            });

            if let Err(e) = result {
                warn!("Cannot save credentials to cache: {e}")
            }
        }
    }

    pub fn volume(&self) -> Option<u16> {
        let location = self.volume_location.as_ref()?;

        let read = || -> Result<u16, Error> {
            let mut file = File::open(location)?;
            let mut contents = String::new();
            file.read_to_string(&mut contents)?;
            Ok(contents.parse()?)
        };

        match read() {
            Ok(v) => Some(v),
            Err(e) => {
                if e.kind != ErrorKind::NotFound {
                    warn!("Error reading volume from cache: {e}");
                }
                None
            }
        }
    }

    pub fn save_volume(&self, volume: u16) {
        if let Some(ref location) = self.volume_location {
            let result = File::create(location).and_then(|mut file| write!(file, "{volume}"));
            if let Err(e) = result {
                warn!("Cannot save volume to cache: {e}");
            }
        }
    }

    pub fn file_path(&self, file: FileId) -> Option<PathBuf> {
        match file.to_base16() {
            Ok(name) => self.audio_location.as_ref().map(|location| {
                let mut path = location.join(&name[0..2]);
                path.push(&name[2..]);
                path
            }),
            Err(e) => {
                warn!("Invalid FileId: {e}");
                None
            }
        }
    }

    pub fn file(&self, file: FileId) -> Option<File> {
        let path = self.file_path(file)?;
        match File::open(&path) {
            Ok(file) => {
                if let Some(limiter) = self.size_limiter.as_deref() {
                    if !limiter.touch(&path) {
                        error!("limiter could not touch {path:?}");
                    }
                }
                Some(file)
            }
            Err(e) => {
                if e.kind() != io::ErrorKind::NotFound {
                    warn!("Error reading file from cache: {e}")
                }
                None
            }
        }
    }

    fn destination(&self, file: FileId) -> Result<PathBuf, Error> {
        let path = self.file_path(file).ok_or(CacheError::Path)?;
        fs::create_dir_all(path.parent().ok_or(CacheError::Path)?)?;
        Ok(path)
    }

    fn mutation_guard(&self) -> Option<std::sync::MutexGuard<'_, HashSet<PathBuf>>> {
        self.size_limiter
            .as_ref()
            .map(|limiter| limiter.mutation.lock().expect(CACHE_LIMITER_POISON_MSG))
    }

    fn published(&self, path: PathBuf, size: u64) -> Result<PathBuf, Error> {
        if let Some(limiter) = self.size_limiter.as_deref() {
            limiter.add(&path, size);
            limiter.prune()?;
        }
        Ok(path)
    }

    /// Publish an entire completed download without copying it on the same volume.
    pub fn save_download(&self, file: FileId, download: NamedTempFile) -> Result<PathBuf, Error> {
        let path = self.destination(file)?;
        let size = download.as_file().metadata()?.len();
        let guard = self.mutation_guard();
        match download.persist(&path) {
            Ok(_) => self.published(path, size),
            Err(mut err) => {
                drop(guard);
                // Cross-device moves and some open-file sharing modes prevent renaming.
                debug!(
                    "Cannot move download into cache, staging a copy: {}",
                    err.error
                );
                err.file.rewind()?;
                self.save_file(file, &mut err.file)
            }
        }
    }

    /// Stage beside the destination so readers never see a partial copy.
    pub fn save_file<F: Read>(&self, file: FileId, contents: &mut F) -> Result<PathBuf, Error> {
        let path = self.destination(file)?;
        let _registration;
        let mut staged;
        {
            let mut staging = self.mutation_guard();
            staged = NamedTempFile::new_in(path.parent().ok_or(CacheError::Path)?)?;
            _registration = staging.as_mut().map(|paths| {
                let stage = staged.path().to_owned();
                paths.insert(stage.clone());
                StagingPath {
                    cache: self,
                    path: stage,
                }
            });
        }
        let size = io::copy(contents, &mut staged)?;
        let _guard = self.mutation_guard();
        staged.persist(&path).map_err(|e| e.error)?;
        self.published(path, size)
    }

    pub fn remove_file(&self, file: FileId) -> Result<(), Error> {
        let path = self.file_path(file).ok_or(CacheError::Path)?;

        let _guard = self.mutation_guard();
        let result = fs::remove_file(&path);
        if result.is_ok() || matches!(&result, Err(e) if e.kind() == io::ErrorKind::NotFound) {
            if let Some(limiter) = self.size_limiter.as_deref() {
                limiter.remove(&path);
            }
        }
        result.map_err(Into::into)
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use std::time::Duration;

    #[test]
    fn reopen_shares_the_new_limit_with_a_late_writer() {
        let dir = tempfile::tempdir().unwrap();
        let owner = AudioCacheOwner::new(dir.path().to_owned());
        let writer = owner.open(100, |_| {}).unwrap();
        let current = owner.open(6, |_| {}).unwrap();
        let old = writer
            .save_file(FileId([1; 20]), &mut &b"late"[..])
            .unwrap();
        let new = current
            .save_file(FileId([2; 20]), &mut &b"next"[..])
            .unwrap();
        assert_ne!(old.exists(), new.exists());
        assert_eq!(
            current
                .size_limiter
                .as_ref()
                .unwrap()
                .limiter
                .lock()
                .unwrap()
                .in_use,
            4
        );
        drop(current);
        assert!(owner.active().is_some());
        drop(writer);
        assert!(owner.active().is_none());
    }

    #[test]
    fn completed_download_replaces_only_after_success() {
        let dir = tempfile::tempdir().unwrap();
        let cache = Cache::new(None, None, Some(dir.path()), Some(6)).unwrap();
        let id = FileId([1; 20]);
        let path = cache.save_file(id, &mut &b"old"[..]).unwrap();
        let mut old = cache.file(id).unwrap();
        let mut tmp = NamedTempFile::new_in(dir.path()).unwrap();
        tmp.write_all(b"new!").unwrap();
        let mut reader = tmp.reopen().unwrap();
        #[cfg(unix)]
        let inode = std::os::unix::fs::MetadataExt::ino(&tmp.as_file().metadata().unwrap());
        cache.save_download(id, tmp).unwrap();
        #[cfg(unix)]
        assert_eq!(
            inode,
            std::os::unix::fs::MetadataExt::ino(&fs::metadata(&path).unwrap())
        );
        assert_eq!(io::read_to_string(&mut reader).unwrap(), "new!");
        assert_eq!(io::read_to_string(&mut old).unwrap(), "old");
        assert_eq!(fs::read(&path).unwrap(), b"new!");
        struct Failed;
        impl Read for Failed {
            fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
                Err(io::Error::other("interrupted"))
            }
        }
        let failing = Failed;
        assert!(
            cache
                .save_file(id, &mut (&b"x"[..]).chain(failing))
                .is_err()
        );
        assert_eq!(fs::read(&path).unwrap(), b"new!");
        assert_eq!(fs::read_dir(path.parent().unwrap()).unwrap().count(), 1);
        cache.save_file(FileId([2; 20]), &mut &b"ok"[..]).unwrap();
        assert!(path.exists());
        let limiter = cache.size_limiter.as_ref().unwrap().limiter.lock().unwrap();
        assert_eq!(limiter.in_use, 6);
    }

    #[test]
    fn concurrent_replacement_and_eviction_keep_accounting_in_sync() {
        let root = tempfile::tempdir().unwrap();
        let cache = Cache::new_audio_with_inventory(root.path(), 4000, |_| {}).unwrap();
        let barrier = std::sync::Barrier::new(4);
        std::thread::scope(|scope| {
            for worker in 0..4 {
                let cache = cache.clone();
                let barrier = &barrier;
                scope.spawn(move || {
                    barrier.wait();
                    for round in 0..16 {
                        let id = FileId([((worker + round) % 4) as u8; 20]);
                        cache
                            .save_file(id, &mut &vec![0; 1000 + worker * 100 + round][..])
                            .unwrap();
                    }
                });
            }
        });
        let limiter = cache.size_limiter.as_ref().unwrap().limiter.lock().unwrap();
        let mut actual = 0;
        for key in 0..4 {
            let path = cache.file_path(FileId([key; 20])).unwrap();
            let indexed = limiter.queue.get_priority(&path).map(|(_, bytes)| *bytes);
            let disk = fs::metadata(path).ok().map(|m| m.len());
            assert_eq!(indexed, disk);
            actual += disk.unwrap_or(0);
        }
        assert_eq!(limiter.in_use, actual);
        assert!(actual <= 4000);
    }

    #[test]
    fn missing_files_release_their_budget_and_failed_evictions_can_retry() {
        let root = tempfile::tempdir().unwrap();
        let cache = Cache::new_audio_with_inventory(root.path(), 4, |_| {}).unwrap();
        let a = FileId([1; 20]);
        let b = FileId([2; 20]);
        let path = cache.save_file(a, &mut &b"aaaa"[..]).unwrap();
        fs::remove_file(&path).unwrap();
        assert_eq!(cache.remove_file(a).unwrap_err().kind, ErrorKind::NotFound);
        let limiter = cache.size_limiter.as_ref().unwrap();
        assert_eq!(limiter.limiter.lock().unwrap().in_use, 0);

        cache.save_file(a, &mut &b"aaaa"[..]).unwrap();
        fs::remove_file(&path).unwrap();
        fs::create_dir(&path).unwrap(); // A path that cannot be unlinked as a file.
        assert!(
            limiter
                .limiter
                .lock()
                .unwrap()
                .update(&path, SystemTime::UNIX_EPOCH)
        );
        assert!(cache.save_file(b, &mut &b"bbbb"[..]).is_err());
        assert_eq!(limiter.limiter.lock().unwrap().in_use, 8);
        fs::remove_dir(&path).unwrap();
        fs::write(&path, b"aaaa").unwrap();
        limiter.prune().unwrap();
        assert!(!path.exists());
        assert_eq!(limiter.limiter.lock().unwrap().in_use, 4);

        let old = cache.file_path(b).unwrap();
        assert!(
            limiter
                .limiter
                .lock()
                .unwrap()
                .update(&old, SystemTime::UNIX_EPOCH)
        );
        fs::remove_file(old).unwrap();
        cache.save_file(a, &mut &b"aaaa"[..]).unwrap();
        assert!(path.is_file());
    }

    #[test]
    fn inventory_precedes_eviction() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("ab");
        fs::create_dir(&dir).unwrap();
        let path = dir.join("entry");
        fs::write(&path, b"cached").unwrap();
        let mut found = Vec::new();
        Cache::new_audio_with_inventory(root.path(), 1, |p| found.push(p.to_owned())).unwrap();
        assert_eq!(found, std::slice::from_ref(&path));
        assert!(!path.exists());
    }

    #[cfg(unix)]
    #[test]
    fn metadata_rejects_a_link_substituted_after_listing() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("cached");
        fs::write(&path, b"cached").unwrap();
        let entry = fs::read_dir(root.path()).unwrap().next().unwrap().unwrap();
        assert!(entry.file_type().unwrap().is_file());
        let other = root.path().join("other");
        fs::rename(&path, &other).unwrap();
        std::os::unix::fs::symlink(&other, &path).unwrap();
        assert_eq!(
            FsSizeLimiter::get_metadata(&entry).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }

    #[cfg(unix)]
    #[test]
    fn inventory_rejects_links_before_any_eviction() {
        let root = tempfile::tempdir().unwrap();
        let entry = root.path().join("original");
        fs::write(&entry, b"cached").unwrap();
        std::os::unix::fs::symlink(&entry, root.path().join("link")).unwrap();
        assert!(Cache::new_audio_with_inventory(root.path(), 1, |_| {}).is_err());
        assert!(entry.exists());
    }

    impl SizeLimiter {
        fn pop(&mut self) -> Option<PathBuf> {
            self.pop_entry().map(|entry| entry.0)
        }
    }

    fn ordered_time(v: u64) -> SystemTime {
        SystemTime::UNIX_EPOCH + Duration::from_secs(v)
    }

    #[test]
    fn replacing_and_touching_files_keep_one_size_per_path() {
        let mut limiter = SizeLimiter::new(500);
        let a = Path::new("a");
        let b = Path::new("b");
        limiter.add(a, 800, ordered_time(1));
        limiter.add(a, 200, ordered_time(1));
        limiter.add(b, 300, ordered_time(2));
        assert_eq!(limiter.in_use, 500);
        assert_eq!(limiter.pop(), None);
        limiter.add(a, 250, ordered_time(1));
        assert!(limiter.update(a, ordered_time(2)));
        assert_eq!(limiter.pop().as_deref(), Some(b));
        assert_eq!(limiter.in_use, 250);
        assert!(!limiter.remove(b));
        assert!(limiter.remove(a));
        assert_eq!(limiter.in_use, 0);
        assert!(!limiter.update(a, ordered_time(3)));
    }

    #[test]
    fn test_size_limiter() {
        let mut limiter = SizeLimiter::new(1000);

        limiter.add(Path::new("a"), 500, ordered_time(2));
        limiter.add(Path::new("b"), 500, ordered_time(1));

        // b (500) -> a (500)  => sum: 1000 <= 1000
        assert!(!limiter.exceeds_limit());
        assert_eq!(limiter.pop(), None);

        limiter.add(Path::new("c"), 1000, ordered_time(3));

        // b (500) -> a (500) -> c (1000)  => sum: 2000 > 1000
        assert!(limiter.exceeds_limit());
        assert_eq!(limiter.pop().as_deref(), Some(Path::new("b")));
        // a (500) -> c (1000)  => sum: 1500 > 1000
        assert_eq!(limiter.pop().as_deref(), Some(Path::new("a")));
        // c (1000)   => sum: 1000 <= 1000
        assert_eq!(limiter.pop().as_deref(), None);

        limiter.add(Path::new("d"), 5, ordered_time(2));
        // d (5) -> c (1000) => sum: 1005 > 1000
        assert_eq!(limiter.pop().as_deref(), Some(Path::new("d")));
        // c (1000)   => sum: 1000 <= 1000
        assert_eq!(limiter.pop().as_deref(), None);

        // Test updating

        limiter.add(Path::new("e"), 500, ordered_time(3));
        //  c (1000) -> e (500)  => sum: 1500 > 1000
        assert!(limiter.update(Path::new("c"), ordered_time(4)));
        // e (500) -> c (1000)  => sum: 1500 > 1000
        assert_eq!(limiter.pop().as_deref(), Some(Path::new("e")));
        // c (1000)  => sum: 1000 <= 1000

        // Test removing
        limiter.add(Path::new("f"), 500, ordered_time(2));
        assert!(limiter.remove(Path::new("c")));
        assert!(!limiter.exceeds_limit());
    }
}
