//! Files that travel with jobs. They are known by their content, so that no
//! machine gets or keeps the same file twice.
//!
//! A [`Tree`] lists the files of a folder. It is stored like a file itself. So
//! one [`Content`] names everything that a job needs, or everything it made.
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    ffi::CString,
    fs::{self, File},
    io::{self, Read, Seek, SeekFrom, Write},
    mem::MaybeUninit,
    os::unix::{
        ffi::OsStrExt,
        fs::{MetadataExt, OpenOptionsExt, PermissionsExt},
    },
    path::{Component, Path, PathBuf},
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    thread,
    time::{Duration, SystemTime},
};

use anyhow::{Context, Result, anyhow, bail, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::hex;

/// How much one request carries. Slow networks need to manage it in time.
pub const PIECE: u64 = 8 << 20;
/// How many files one request carries.
const TOGETHER: usize = 1000;

/// What is in a file.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Content {
    /// SHA-256.
    pub hash: String,
    pub size: u64,
}

/// Some bytes of a file.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Part {
    pub content: Content,
    pub from: u64,
    pub length: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Entry {
    Folder,
    File { content: Content, run: bool },
    Link(String),
}

/// Everything in a folder, by its path. A folder comes before what is in it.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Tree(pub BTreeMap<String, Entry>);

impl Tree {
    /// Whoever writes these entries into an empty folder, one after the other,
    /// never leaves that folder.
    pub fn check(&self) -> Result<()> {
        for (path, entry) in &self.0 {
            let plain = Path::new(path).components().all(|part| matches!(part, Component::Normal(_)));
            let parts = path.split('/').all(|part| !part.is_empty() && part != ".");
            ensure!(plain && parts && !path.contains('\0'), "invalid path {path:?}");
            if let Some((parent, _)) = path.rsplit_once('/') {
                ensure!(self.0.get(parent) == Some(&Entry::Folder), "{path:?} is not in a folder");
            }
            match entry {
                Entry::Folder => {}
                Entry::File { content, .. } => check_hash(&content.hash)?,
                Entry::Link(target) => ensure!(!target.is_empty() && !target.contains('\0'), "invalid link {path:?}"),
            }
        }
        Ok(())
    }

    pub fn files(&self) -> impl Iterator<Item = (&str, &Content, bool)> {
        self.0.iter().filter_map(|(path, entry)| match entry {
            Entry::File { content, run } => Some((path.as_str(), content, *run)),
            _ => None,
        })
    }

    /// Each content once.
    pub fn contents(&self) -> BTreeSet<&Content> {
        self.files().map(|(_, content, _)| content).collect()
    }

    pub fn bytes(&self) -> u64 {
        self.files().map(|(_, content, _)| content.size).sum()
    }
}

/// Whether a link stays in its folder. After a name, `..` could leave the
/// folder through another link, so it is only fine at the start.
pub fn stays_inside(path: &str, target: &str) -> bool {
    let mut depth = path.split('/').count() - 1;
    let mut named = false;
    Path::new(target).components().all(|part| match part {
        Component::Normal(_) => {
            named = true;
            true
        }
        Component::CurDir => true,
        Component::ParentDir if !named && depth > 0 => {
            depth -= 1;
            true
        }
        _ => false,
    })
}

fn check_hash(hash: &str) -> Result<()> {
    let digit = |b: u8| b.is_ascii_digit() || (b'a'..=b'f').contains(&b);
    ensure!(hash.len() == 64 && hash.bytes().all(digit), "invalid hash");
    Ok(())
}

/// Do something with all items on several threads. Reports the first problem.
fn in_parallel<T: Sync>(items: &[T], work: impl Fn(&T) -> Result<()> + Sync) -> Result<()> {
    let next = AtomicUsize::new(0);
    let some = || {
        while let Some(item) = items.get(next.fetch_add(1, Ordering::Relaxed)) {
            work(item)?;
        }
        Ok(())
    };
    thread::scope(|scope| {
        let threads: Vec<_> = (0..items.len().min(16)).map(|_| scope.spawn(some)).collect();
        threads
            .into_iter()
            .try_for_each(|thread| thread.join().map_err(|_| anyhow!("file processing thread failed"))?)
    })
}

/// Pass everything on and find out what it is.
fn copy(mut from: impl Read, mut to: impl Write) -> io::Result<Content> {
    let (mut sum, mut size, mut buffer) = (Sha256::new(), 0, vec![0; 1 << 17]);
    loop {
        let length = from.read(&mut buffer)?;
        let bytes = buffer.get(..length).unwrap_or_default();
        if bytes.is_empty() {
            return Ok(Content { hash: hex(&sum.finalize()), size });
        }
        sum.update(bytes);
        to.write_all(bytes)?;
        size += length as u64;
    }
}

#[cfg(test)]
pub(super) fn content(bytes: &[u8]) -> Content {
    copy(bytes, io::sink()).unwrap()
}

/// Files by their content, in a folder that one process uses.
pub struct Files {
    folder: PathBuf,
    /// Committed files must survive a power failure. A cached copy can be
    /// checked and fetched again.
    durable: bool,
    /// Skip a worker cache scan if no job has added files since the last one.
    pub(super) changed: AtomicBool,
}

impl Files {
    pub fn open(folder: &Path, durable: bool) -> Result<Self> {
        fs::create_dir_all(folder.join("new"))?;
        for first in 0..=255_u8 {
            let place = folder.join(hex(&[first]));
            if !place.exists() {
                fs::create_dir(place)?;
            }
        }
        File::open(folder)?.sync_all()?;
        Ok(Self { folder: folder.into(), durable, changed: AtomicBool::new(true) })
    }

    fn place(&self, content: &Content) -> Result<PathBuf> {
        check_hash(&content.hash)?;
        let (first, rest) = content.hash.split_at(2);
        Ok(self.folder.join(first).join(rest))
    }

    /// How much of a file is here.
    pub fn have(&self, content: &Content) -> Result<u64> {
        let place = self.place(content)?;
        if let Ok(file) = File::open(&place) {
            if file.metadata()?.len() != content.size {
                ensure!(!self.durable, "wrong size for {}", content.hash);
                fs::remove_file(place)?;
                return Ok(0);
            }
            // Somebody still needs it.
            file.set_modified(SystemTime::now())?;
            return Ok(content.size);
        }
        let have = fs::metadata(self.folder.join("new").join(&content.hash)).map_or(0, |found| found.len());
        if have < content.size || have == 0 {
            return Ok(have);
        }
        // A crash came between the last byte and the check. Check it now. If
        // it is damaged, it is gone after this, and can come again.
        let rest = Part { content: content.clone(), from: have, length: 0 };
        Ok(self.put(&[rest], &[]).map_or(0, |_| content.size))
    }

    /// Add parts that directly follow what is here. Returns how much is here
    /// of each file then, so that the sender knows how to go on. A complete
    /// file has been checked. Its name may still need a directory sync.
    pub fn put(&self, parts: &[Part], bytes: &[u8]) -> Result<Vec<u64>> {
        self.receive(parts, bytes, None)
    }

    /// When the sender has no rights to a digest, require a full verified
    /// upload. A guessed digest or a partial upload never proves ownership.
    pub(super) fn receive(&self, parts: &[Part], mut bytes: &[u8], project: Option<&str>) -> Result<Vec<u64>> {
        let mut work = Vec::new();
        for part in parts {
            let (own, rest) = usize::try_from(part.length)
                .ok()
                .and_then(|length| bytes.split_at_checked(length))
                .context("upload is shorter than the declared file parts")?;
            bytes = rest;
            work.push((part, own, AtomicUsize::new(0)));
        }
        ensure!(bytes.is_empty(), "upload exceeds the declared file parts by {} bytes", bytes.len());
        in_parallel(&work, |(part, bytes, have)| {
            have.store(usize::try_from(self.put_one(part, bytes, project)?)?, Ordering::Relaxed);
            Ok(())
        })?;
        Ok(work.into_iter().map(|(_, _, have)| have.into_inner() as u64).collect())
    }

    fn put_one(&self, part: &Part, bytes: &[u8], project: Option<&str>) -> Result<u64> {
        let Part { content, from, .. } = part;
        let place = self.place(content)?;
        let partial =
            project.map_or_else(|| content.hash.clone(), |id| format!("{id}-{}-{}", content.hash, content.size));
        let new = self.folder.join("new").join(partial);
        let mut file = loop {
            if project.is_none() && place.exists() {
                return Ok(content.size);
            }
            let file = File::options().create(true).append(true).read(true).open(&new)?;
            // Others may send the same file at this moment. While this waited,
            // they can have moved it to its place, or deleted a damaged one.
            file.lock()?;
            let own = file.metadata()?;
            if fs::metadata(&new).is_ok_and(|found| (found.dev(), found.ino()) == (own.dev(), own.ino())) {
                break file;
            }
        };
        let have = file.metadata()?.len();
        // A complete partial file may have survived a crash before verification.
        let bytes = if have == *from {
            bytes
        } else if have == content.size {
            &[]
        } else {
            return Ok(have);
        };
        let now = have + bytes.len() as u64;
        ensure!(now <= content.size, "upload for {} exceeds the declared size of {} bytes", content.hash, content.size);
        file.write_all(bytes)?;
        if now < content.size {
            return Ok(now);
        }
        let found = if have == 0 {
            copy(bytes, io::sink())?
        } else {
            file.seek(SeekFrom::Start(0))?;
            copy(&file, io::sink())?
        };
        if found != *content {
            fs::remove_file(&new)?;
            bail!("uploaded file does not match the expected hash or size");
        }
        if self.durable {
            file.sync_all()?;
        }
        fs::rename(&new, &place)?;
        Ok(now)
    }

    pub fn get(&self, parts: &[Part]) -> Result<Vec<u8>> {
        ensure!(
            parts.iter().fold(0u64, |n, part| n.saturating_add(part.length)) <= PIECE,
            "download request exceeds the {PIECE}-byte limit"
        );
        let mut bytes = Vec::new();
        for part in parts {
            let mut file =
                File::open(self.place(&part.content)?).context("cannot open the requested file on the server")?;
            file.seek(SeekFrom::Start(part.from))?;
            let length = file.take(part.length).read_to_end(&mut bytes)?;
            ensure!(length as u64 == part.length, "requested byte range extends past the end of the file");
        }
        Ok(bytes)
    }

    /// Copy a file out of here, and check it. A damaged one is deleted.
    fn copy_out(&self, content: &Content, to: &Path, run: bool) -> Result<()> {
        let place = self.place(content)?;
        let from = File::open(&place).with_context(|| format!("{} is missing", content.hash))?;
        let mode = if run { 0o755 } else { 0o644 };
        let to = File::options().create_new(true).write(true).mode(mode).open(to)?;
        if copy(from, to)? != *content {
            fs::remove_file(place)?;
            bail!("{} was damaged", content.hash);
        }
        Ok(())
    }

    /// Read a list of files.
    pub fn tree(&self, content: &Content) -> Result<Tree> {
        let mut bytes = Vec::new();
        let place = self.place(content)?;
        if copy(File::open(&place).context("file manifest is missing")?, &mut bytes)? != *content {
            fs::remove_file(place)?;
            bail!("file manifest failed verification");
        }
        let tree: Tree = serde_json::from_slice(&bytes).context("invalid file manifest")?;
        tree.check()?;
        Ok(tree)
    }

    fn missing_one(&self, content: &Content) -> Result<Option<u64>> {
        let have = self.have(content)?;
        Ok((!self.place(content)?.exists()).then_some(have))
    }

    /// Which of these are not complete here, and how much is.
    pub fn missing<'a>(&self, files: impl IntoIterator<Item = &'a Content>) -> Result<Vec<(Content, u64)>> {
        let mut missing = Vec::new();
        for content in files {
            if let Some(have) = self.missing_one(content)? {
                missing.push((content.clone(), have));
            }
        }
        Ok(missing)
    }

    /// Before committing references, sync every directory once. Another
    /// upload can have renamed a file and then stalled or failed. Its data
    /// was synced before the rename, but the name can still be lost.
    pub(super) fn ready<'a>(&self, files: impl IntoIterator<Item = &'a Content>) -> Result<bool> {
        let mut folders = BTreeSet::new();
        for content in files {
            if self.missing_one(content)?.is_some() {
                return Ok(false);
            }
            folders.insert(content.hash.split_at(2).0);
        }
        if self.durable {
            let folders = Vec::from_iter(folders);
            in_parallel(&folders, |folder| Ok(File::open(self.folder.join(folder))?.sync_all()?))?;
        }
        Ok(true)
    }

    /// The tree, if it and all its files are ready to commit.
    pub fn complete(&self, content: &Content) -> Result<Option<Tree>> {
        if self.missing_one(content)?.is_some() {
            return Ok(None);
        }
        let tree = self.tree(content)?;
        Ok(self.ready(tree.contents().into_iter().chain([content]))?.then_some(tree))
    }

    pub(super) fn matches(path: &Path, want: &Content) -> Result<bool> {
        Ok(copy(File::open(path)?, io::sink())? == *want)
    }

    /// Fill an empty folder.
    pub fn unpack(&self, tree: &Tree, folder: &Path) -> Result<()> {
        make_folders(tree, folder)?;
        let files: Vec<_> = tree.files().collect();
        in_parallel(&files, |(path, content, run)| self.copy_out(content, &folder.join(path), *run))
    }

    /// Fill an empty folder without copying, on the same disk. Afterwards, the
    /// files are not here any more.
    pub fn move_out(self, tree: &Tree, folder: &Path) -> Result<()> {
        make_folders(tree, folder)?;
        let mut left = HashMap::new();
        tree.files().for_each(|(_, content, _)| *left.entry(content).or_insert(0) += 1);
        for (path, content, run) in tree.files() {
            let to = folder.join(path);
            let uses = left.entry(content).or_insert(1);
            *uses -= 1;
            if *uses > 0 {
                self.copy_out(content, &to, run)?;
            } else {
                fs::rename(self.place(content)?, &to).with_context(|| format!("cannot create {}", to.display()))?;
                fs::set_permissions(&to, fs::Permissions::from_mode(if run { 0o755 } else { 0o644 }))?;
            }
        }
        Ok(())
    }

    /// Everything here, with its age.
    fn all(&self) -> Result<Vec<(String, PathBuf, Duration, u64)>> {
        let mut found = Vec::new();
        for place in fs::read_dir(&self.folder)? {
            let place = place?;
            let first = place.file_name();
            for file in fs::read_dir(place.path())? {
                let file = file?;
                // Keep the "new" prefix so a live digest protects only the complete file.
                let key = format!("{}{}", first.display(), file.file_name().display());
                // It may just have been completed.
                let Ok(meta) = file.metadata() else { continue };
                let age = meta.modified()?.elapsed().unwrap_or_default();
                found.push((key, file.path(), age, meta.len()));
            }
        }
        Ok(found)
    }

    /// At startup all unreferenced files can go. During operation keep
    /// recent uploads for a day unless cleanup explicitly selected them.
    pub fn sweep(&self, needed: &HashSet<String>, old: Option<&HashSet<String>>) -> Result<u64> {
        let mut freed = 0;
        for (key, path, age, size) in self.all()? {
            if !needed.contains(&key) && (old.is_none_or(|old| old.contains(&key)) || age > Duration::from_secs(86_400))
            {
                fs::remove_file(path)?;
                super::step("erasing");
                freed += size;
            }
        }
        Ok(freed)
    }

    /// Only called on the worker between preparations.
    pub fn make_room(&self, full: impl Fn() -> Result<bool>) -> Result<()> {
        let mut all = self.all()?;
        all.sort_by_key(|(_, _, age, _)| std::cmp::Reverse(*age));
        for (_, path, _, _) in all {
            if !full()? {
                break;
            }
            fs::remove_file(path)?;
        }
        Ok(())
    }
}

fn make_folders(tree: &Tree, folder: &Path) -> Result<()> {
    tree.check()?;
    for (path, entry) in &tree.0 {
        match entry {
            Entry::Folder => fs::create_dir(folder.join(path))?,
            Entry::Link(target) => std::os::unix::fs::symlink(target, folder.join(path))?,
            Entry::File { .. } => {}
        }
    }
    Ok(())
}

/// Leave some of the disk to the records and to everybody else.
fn is_low(free: u64, all: u64) -> bool {
    free < (all / 20).min(20_000_000_000)
}

/// Whether the disk of this folder is almost full.
pub fn almost_full(folder: &Path) -> Result<bool> {
    let disk = disk_space(folder)?;
    Ok(is_low(disk.available, disk.total))
}

// Filesystem reservations reduce what Podly can write, but aren't used blocks.
pub(super) fn space(folder: &Path) -> Result<(u64, u64)> {
    let disk = disk_space(folder)?;
    Ok((disk.free, disk.total))
}

struct DiskSpace {
    available: u64,
    free: u64,
    total: u64,
}

fn disk_space(folder: &Path) -> Result<DiskSpace> {
    let path = CString::new(folder.as_os_str().as_bytes())?;
    let mut found = MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: both pointers are valid, and `found` is read only after success.
    #[allow(unsafe_code)]
    let found = unsafe {
        if libc::statvfs(path.as_ptr(), found.as_mut_ptr()) != 0 {
            return Err(io::Error::last_os_error())
                .with_context(|| format!("cannot read disk usage for {}", folder.display()));
        }
        found.assume_init()
    };
    let bytes = |blocks: u64| blocks.saturating_mul(found.f_frsize);
    Ok(DiskSpace { available: bytes(found.f_bavail), free: bytes(found.f_bfree), total: bytes(found.f_blocks) })
}

/// Files on this machine that are to be sent, and where they are.
#[derive(Default)]
pub struct Capture {
    pub tree: Tree,
    places: HashMap<Content, PathBuf>,
}

impl Capture {
    /// Add files under their paths in the tree. The folders on the way come by themselves.
    pub fn add(&mut self, files: Vec<(String, PathBuf)>) -> Result<()> {
        let found = parking_lot::Mutex::new(Vec::new());
        in_parallel(&files, |(name, path)| {
            let file = File::open(path).with_context(|| format!("cannot read {}", path.display()))?;
            let run = file.metadata()?.permissions().mode() & 0o111 != 0;
            let content = copy(file, io::sink()).with_context(|| format!("cannot read {}", path.display()))?;
            found.lock().push((name.clone(), path.clone(), content, run));
            Ok(())
        })?;
        for (name, path, content, run) in found.into_inner() {
            self.places.insert(content.clone(), path);
            self.insert(name, Entry::File { content, run })?;
        }
        Ok(())
    }

    pub fn insert(&mut self, name: String, entry: Entry) -> Result<()> {
        for (end, _) in name.match_indices('/') {
            let parent = name.get(..end).unwrap_or_default();
            let known = self.tree.0.entry(parent.into()).or_insert(Entry::Folder);
            ensure!(*known == Entry::Folder, "{parent} is both a file and a folder");
        }
        let known = self.tree.0.entry(name.clone()).or_insert_with(|| entry.clone());
        ensure!(*known == entry, "duplicate file path {name}");
        Ok(())
    }

    /// Write down the list of files, as one more file to send.
    pub fn save(&mut self, path: &Path) -> Result<Content> {
        self.tree.check()?;
        let bytes = serde_json::to_vec(&self.tree)?;
        fs::write(path, &bytes)?;
        let content = copy(bytes.as_slice(), io::sink())?;
        self.places.insert(content.clone(), path.into());
        Ok(content)
    }
}

/// Files on their way to the server.
pub struct Upload {
    files: Vec<(Content, PathBuf)>,
    /// The files that are not complete there, and how much is.
    left: Vec<(usize, u64)>,
    pub bytes: u64,
}

impl Upload {
    pub fn new(capture: Capture) -> Self {
        let mut files: Vec<_> = capture.places.into_iter().collect();
        // In the order of their size, so that many small ones travel together.
        files.sort_by(|(a, _), (b, _)| (b.size, &b.hash).cmp(&(a.size, &a.hash)));
        let bytes = files.iter().map(|(content, _)| content.size).sum();
        let left = (0..files.len()).map(|place| (place, 0)).collect();
        Self { files, left, bytes }
    }

    /// After retirement the job directory is disposable. Move complete files
    /// into the worker cache atomically. A later unpack checks each digest.
    pub(super) fn retain(&self, files: &Files, original: &Path, retired: &Path) {
        for (content, path) in &self.files {
            let Ok(relative) = path.strip_prefix(original) else { continue };
            let from = retired.join(relative);
            let Ok(place) = files.place(content) else { continue };
            if place.exists() {
                continue;
            }
            let Ok(meta) = from.symlink_metadata() else { continue };
            // Never share a writable alias with another job.
            if !meta.is_file() || meta.nlink() != 1 || meta.len() != content.size {
                continue;
            }
            // Eviction uses cache recency, independent of the job's file timestamps.
            if fs::set_permissions(&from, fs::Permissions::from_mode(0o600)).is_ok()
                && File::open(&from).and_then(|f| f.set_modified(SystemTime::now())).is_ok()
                && fs::rename(&from, place).is_ok()
            {
                files.changed.store(true, Ordering::Relaxed);
            }
        }
    }

    /// How much is still to be sent.
    pub fn missing(&self) -> u64 {
        self.left.iter().filter_map(|(place, sent)| Some(self.files.get(*place)?.0.size - sent)).sum()
    }

    pub fn is_done(&self) -> bool {
        self.left.is_empty()
    }

    /// Find out what the server has. `have` asks it.
    pub fn compare(&mut self, mut have: impl FnMut(Vec<Content>) -> Result<Vec<u64>>) -> Result<()> {
        let mut left = Vec::new();
        for (number, some) in self.files.chunks(TOGETHER).enumerate() {
            let sizes = have(some.iter().map(|(content, _)| content.clone()).collect())?;
            ensure!(sizes.len() == some.len(), "server returned the wrong number of file sizes");
            for (place, ((content, _), have)) in some.iter().zip(sizes).enumerate() {
                // The server only calls an empty file complete if it has it.
                if have < content.size || content.size == 0 {
                    left.push((number * TOGETHER + place, have));
                }
            }
        }
        self.left = left;
        Ok(())
    }

    /// Send the next pieces with `put`.
    pub fn step(&mut self, mut put: impl FnMut(Vec<Part>, &[u8]) -> Result<Vec<u64>>) -> Result<()> {
        let (mut parts, mut bytes) = (Vec::new(), Vec::new());
        for (place, sent) in self.left.iter().rev().take(TOGETHER) {
            let room = PIECE - bytes.len() as u64;
            if room == 0 {
                break;
            }
            let (content, path) = self.files.get(*place).context("invalid upload file index")?;
            let length = (content.size - sent).min(room);
            let mut file = File::open(path).with_context(|| format!("cannot read {}", path.display()))?;
            file.seek(SeekFrom::Start(*sent))?;
            let read = file.take(length).read_to_end(&mut bytes)?;
            ensure!(read as u64 == length, "{} changed during upload", path.display());
            parts.push(Part { content: content.clone(), from: *sent, length });
        }
        let count = parts.len();
        let have = put(parts, &bytes)?;
        ensure!(have.len() == count, "server returned the wrong number of upload offsets");
        let tried = self.left.split_off(self.left.len() - count);
        for ((place, _), have) in tried.into_iter().rev().zip(have) {
            if self.files.get(place).is_some_and(|(content, _)| have < content.size) {
                self.left.push((place, have));
            }
        }
        Ok(())
    }
}

/// Get files with `get`, the smallest first. `take` gets the pieces of each file in their order.
pub fn download(
    wanted: impl IntoIterator<Item = (Content, u64)>,
    mut get: impl FnMut(Vec<Part>) -> Result<Vec<u8>>,
    mut take: impl FnMut(&Part, &[u8]) -> Result<()>,
) -> Result<()> {
    let mut left: Vec<_> = wanted.into_iter().collect();
    left.sort_by_key(|(content, _)| std::cmp::Reverse(content.size));
    while !left.is_empty() {
        let (mut parts, mut room) = (Vec::new(), PIECE);
        for (content, have) in left.iter().rev().take(TOGETHER) {
            if room == 0 {
                break;
            }
            let length = (content.size - have).min(room);
            room -= length;
            parts.push(Part { content: content.clone(), from: *have, length });
        }
        let bytes = get(parts.clone())?;
        ensure!(bytes.len() as u64 == PIECE - room, "download size does not match the requested byte count");
        let mut rest = bytes.as_slice();
        for part in &parts {
            let (own, more) = rest
                .split_at_checked(usize::try_from(part.length)?)
                .context("download ended within a requested file part")?;
            rest = more;
            take(part, own)?;
            left.pop();
            if part.from + part.length < part.content.size {
                left.push((part.content.clone(), part.from + part.length));
            }
        }
    }
    Ok(())
}

/// Delete a folder of a job, also what the job made read-only.
pub fn remove_all(folder: &Path) -> Result<()> {
    if fs::remove_dir_all(folder).is_ok() || !folder.symlink_metadata().is_ok_and(|found| found.is_dir()) {
        return Ok(());
    }
    open_folders(folder, false)?;
    fs::remove_dir_all(folder).with_context(|| format!("cannot delete {}", folder.display()))
}

/// The job runs as the worker. Keep executable files executable.
fn make_readable(path: &Path, mode: u32) -> Result<()> {
    let readable = mode | 0o400;
    if readable != mode {
        fs::set_permissions(path, fs::Permissions::from_mode(readable))?;
    }
    Ok(())
}

/// Restore access without following links. When saving results, sync each
/// directory after its children, including the entries for any links.
fn open_folders(folder: &Path, sync: bool) -> Result<()> {
    fs::set_permissions(folder, fs::Permissions::from_mode(0o700))?;
    for entry in fs::read_dir(folder)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        if kind.is_dir() {
            open_folders(&entry.path(), sync)?;
        } else if sync && kind.is_file() {
            make_readable(&entry.path(), entry.metadata()?.mode())?;
            File::open(entry.path())?.sync_all()?;
        }
    }
    if sync {
        File::open(folder)?.sync_all()?;
    }
    Ok(())
}

fn output_type(path: &Path) -> Result<Option<fs::FileType>> {
    match path.symlink_metadata() {
        Ok(found) => Ok(Some(found.file_type())),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// The helper calls this before recording success. A job can chmod /job
/// itself, but cannot replace the root of that mount.
pub(super) fn sync_results(job: &Path) -> Result<()> {
    let files = job.join("files");
    fs::set_permissions(&files, fs::Permissions::from_mode(0o700))?;
    let output = files.join("output");
    if output_type(&output)?.is_some_and(|kind| kind.is_dir()) {
        open_folders(&output, true)?;
    }
    File::open(files)?.sync_all()?;
    File::open(job)?.sync_all()?;
    File::open(job.parent().context("missing jobs directory")?)?.sync_all()?;
    Ok(())
}

/// Find everything that a job left in this folder. The second list says what
/// cannot be sent. Without a real folder there is nothing to send at all.
/// Nothing may be running there any more.
pub fn results(folder: &Path) -> Result<Option<(Capture, Vec<String>)>> {
    let (mut capture, mut problems, mut files) = (Capture::default(), Vec::new(), Vec::new());
    let Some(kind) = output_type(folder)? else { return Ok(Some((capture, problems))) };
    if !kind.is_dir() {
        return Ok(None);
    }
    open_folders(folder, false)?;
    for entry in walkdir::WalkDir::new(folder).min_depth(1).sort_by_file_name() {
        let entry = entry?;
        let path = entry.path();
        let Some(name) = path.strip_prefix(folder)?.to_str().map(String::from) else {
            problems.push(format!("{} has a name that is not UTF-8", path.strip_prefix(folder)?.display()));
            continue;
        };
        let kind = entry.file_type();
        if kind.is_dir() {
            capture.insert(name, Entry::Folder)?;
        } else if kind.is_symlink() {
            match fs::read_link(path)?.to_str() {
                Some(target) if stays_inside(&name, target) => capture.insert(name, Entry::Link(target.into()))?,
                Some(_) => problems.push(format!("cannot verify that symbolic link `{name}` stays inside output/")),
                None => problems.push(format!("symbolic link {name} has a non-UTF-8 target")),
            }
        } else if kind.is_file() {
            make_readable(path, entry.metadata()?.mode())?;
            files.push((name, path.to_owned()));
        } else {
            problems.push(format!("{name} is not a regular file"));
        }
    }
    capture.add(files)?;
    Ok(Some((capture, problems)))
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::symlink;

    use super::*;

    #[test]
    fn only_private_regular_files_can_move_from_retired_results_into_the_cache() -> Result<()> {
        let root = tempfile::tempdir()?;
        let files = Files::open(&root.path().join("files"), false)?;
        let job = root.path().join("jobs/one");
        let retired = root.path().join("jobs/.retired-one");
        fs::create_dir_all(&job)?;
        for name in ["private", "linked", "symlink", "truncated"] {
            fs::write(job.join(name), name)?;
        }
        let (capture, _) = results(&job)?.unwrap();
        let upload = Upload::new(capture);
        fs::rename(&job, &retired)?;
        let other = root.path().join("other");
        File::open(retired.join("private"))?.set_modified(SystemTime::UNIX_EPOCH)?;
        fs::hard_link(retired.join("linked"), &other)?;
        fs::remove_file(retired.join("symlink"))?;
        std::os::unix::fs::symlink(&other, retired.join("symlink"))?;
        fs::write(retired.join("truncated"), "")?;
        files.changed.store(false, Ordering::Relaxed);
        upload.retain(&files, &job, &retired);
        assert!(files.changed.load(Ordering::Relaxed));
        assert!(!retired.join("private").exists());
        let cached = files.place(&content(b"private"))?;
        assert_eq!(fs::read(&cached)?, b"private");
        assert_eq!(cached.metadata()?.mode() & 0o777, 0o600);
        assert!(cached.metadata()?.modified()? > SystemTime::UNIX_EPOCH);
        assert_eq!(files.all()?.len(), 1);
        Ok(())
    }

    fn part(bytes: &[u8], from: u64, length: u64) -> Part {
        Part { content: content(bytes), from, length }
    }

    fn store() -> (tempfile::TempDir, Files) {
        let dir = tempfile::tempdir().unwrap();
        let files = Files::open(&dir.path().join("files"), true).unwrap();
        (dir, files)
    }

    #[test]
    fn upload_makes_progress_after_another_sender_replaces_a_partial_file() {
        let (dir, files) = store();
        let partial = dir.path().join("files/new").join(content(b"abcd").hash);
        let first = File::create(&partial).unwrap();
        first.lock().unwrap();
        let (sent, reply) = std::sync::mpsc::channel();
        let sender = thread::spawn(move || {
            sent.send(files.put(&[part(b"abcd", 2, 2)], b"cd")).unwrap();
        });
        assert!(matches!(
            reply.recv_timeout(Duration::from_millis(50)),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout)
        ));
        fs::remove_file(&partial).unwrap();
        fs::write(&partial, b"ab").unwrap();
        drop(first);
        assert_eq!(reply.recv_timeout(Duration::from_secs(5)).unwrap().unwrap(), [4]);
        sender.join().unwrap();
    }

    #[test]
    fn a_file_arrives_in_pieces_and_is_checked() {
        let (dir, files) = store();
        let text = b"a longer text".as_slice();
        let whole = content(text);
        assert_eq!(whole.hash.len(), 64);
        assert_eq!(files.put(&[part(text, 0, 5)], b"a lon").unwrap(), [5]);
        assert_eq!(files.have(&whole).unwrap(), 5);
        assert_eq!(files.put(&[part(text, 0, 5)], b"a lon").unwrap(), [5], "the first answer may have been lost");
        assert_eq!(files.put(&[part(text, 9, 4)], b"text").unwrap(), [5], "something is missing");
        assert!(files.get(&[part(text, 0, 5)]).is_err(), "it is not complete");
        // Another process goes on, and more files come along.
        let files = Files::open(&dir.path().join("files"), true).unwrap();
        let parts = [part(text, 5, 8), part(b"", 0, 0), part(b"small", 0, 5)];
        assert_eq!(files.put(&parts, b"ger textsmall").unwrap(), [13, 0, 5]);
        assert_eq!(files.put(&parts, b"ger textsmall").unwrap(), [13, 0, 5]);
        assert_eq!(files.get(&[part(text, 2, 6), part(b"small", 1, 3)]).unwrap(), b"longermal");
        assert_eq!(files.have(&whole).unwrap(), 13);
        assert!(files.get(&[part(text, 10, 4)]).is_err());
        assert_eq!(fs::read_dir(dir.path().join("files/new")).unwrap().count(), 0);
        // Bytes and parts must fit together.
        assert!(files.put(&[part(b"x", 0, 1)], b"xy").is_err() && files.put(&[part(b"x", 0, 1)], b"").is_err());
        let much = |length| Part { content: whole.clone(), from: 0, length };
        assert!(files.get(&[much(PIECE), much(1)]).unwrap_err().to_string().contains("download request exceeds"));
        assert!(files.get(&[much(u64::MAX), much(1)]).unwrap_err().to_string().contains("download request exceeds"));
    }

    #[test]
    fn a_wrong_file_never_gets_its_place() {
        let (_dir, files) = store();
        for (from, bytes) in [(0, "wrong text"), (4, "g text")] {
            if from > 0 {
                files.put(&[part(b"right text", 0, 4)], b"wron").unwrap();
            }
            let error = files.put(&[part(b"right text", from, bytes.len() as u64)], bytes.as_bytes()).unwrap_err();
            assert!(error.to_string().contains("does not match the expected hash or size"));
            assert_eq!(files.have(&content(b"right text")).unwrap(), 0, "the sender can start again");
        }
        assert!(
            files
                .put(&[part(b"ab", 0, 3)], b"abc")
                .unwrap_err()
                .to_string()
                .contains("exceeds the declared size of 2 bytes")
        );
        files.put(&[part(b"right text", 0, 10)], b"right text").unwrap();
        assert!(files.have(&Content { size: 9, ..content(b"right text") }).is_err());
        let long = "a".repeat(65);
        for hash in ["", "../../../etc/passwd", &"A".repeat(64), &"g".repeat(64), &long] {
            let content = Content { hash: hash.into(), size: 1 };
            assert!(files.have(&content).is_err() && files.get(&[Part { content, from: 0, length: 1 }]).is_err());
        }
    }

    #[test]
    fn a_crash_before_the_last_check_loses_no_file() {
        let (dir, files) = store();
        let new = dir.path().join("files/new");
        let (good, bad) = (content(b"good"), content(b"bad!"));
        let partial = |c: &Content| new.join(format!("project-{}-{}", c.hash, c.size));
        fs::write(partial(&good), "good").unwrap();
        fs::write(partial(&bad), "good").unwrap();
        assert_eq!(files.receive(&[part(b"good", 0, 4)], b"good", Some("project")).unwrap(), [4]);
        assert!(files.receive(&[part(b"bad!", 0, 4)], b"bad!", Some("project")).is_err());
        fs::remove_file(files.place(&good).unwrap()).unwrap();
        fs::write(new.join(&good.hash), "good").unwrap();
        fs::write(new.join(&bad.hash), "good").unwrap();
        assert_eq!((files.have(&good).unwrap(), files.have(&bad).unwrap()), (4, 0));
        assert_eq!(files.missing([&good, &bad]).unwrap(), [(bad, 0)]);
        assert_eq!(files.get(&[part(b"good", 0, 4)]).unwrap(), b"good");
        assert_eq!(fs::read_dir(new).unwrap().count(), 0);
    }

    #[test]
    fn many_can_send_the_same_file_at_once() {
        let (dir, files) = store();
        let bytes: Vec<u8> = (0..200_000_u32).flat_map(u32::to_le_bytes).collect();
        let whole = content(&bytes);
        thread::scope(|scope| {
            for sender in 0..8 {
                let (files, bytes, whole) = (&files, &bytes, &whole);
                scope.spawn(move || {
                    let mut have = files.have(whole).unwrap();
                    while have < whole.size {
                        let end = (have + 1000 * (sender + 1)).min(whole.size);
                        let some = &bytes[usize::try_from(have).unwrap()..usize::try_from(end).unwrap()];
                        let next = files.put(&[part(bytes, have, some.len() as u64)], some).unwrap()[0];
                        if next <= have {
                            // A concurrent sender may have renamed the partial file.
                            assert_eq!(files.have(whole).unwrap(), whole.size);
                            break;
                        }
                        assert!(next <= whole.size);
                        have = next;
                    }
                });
            }
        });
        assert_eq!(files.get(&[part(&bytes, 0, whole.size)]).unwrap(), bytes);
        let left: Vec<_> = fs::read_dir(dir.path().join("files/new")).unwrap().collect();
        assert!(left.len() <= 1, "{left:?}");
    }

    fn tree(entries: &[(&str, Entry)]) -> Tree {
        Tree(entries.iter().map(|(name, entry)| ((*name).into(), entry.clone())).collect())
    }

    #[test]
    fn a_tree_cannot_reach_outside_its_folder() {
        let file = || Entry::File { content: content(b"x"), run: false };
        let link = |to: &str| Entry::Link(to.into());
        assert!(tree(&[("a", Entry::Folder), ("a-b", file()), ("a/b", file()), ("a/c", link("/etc"))]).check().is_ok());
        for wrong in ["/a", "../a", "a/../b", "./a", "a//b", "a/", "", ".", "a/./b", "nul\0"] {
            assert!(tree(&[("a", Entry::Folder), (wrong, file())]).check().is_err(), "{wrong:?}");
        }
        // Not through a link or a file, and not without a folder.
        for parent in [link("/etc"), file()] {
            assert!(tree(&[("a", parent), ("a/b", file())]).check().is_err());
        }
        assert!(tree(&[("a/b", file())]).check().is_err());
        assert!(tree(&[("a", link(""))]).check().is_err());
        assert!(
            tree(&[("a", Entry::File { content: Content { hash: "x".into(), size: 1 }, run: false })]).check().is_err()
        );
    }

    #[test]
    fn only_links_that_stay_inside_come_back() {
        for (path, target, inside) in [
            ("a", "b", true),
            ("a", "./b/c", true),
            ("a", "..", false),
            ("d/a", "../b", true),
            ("d/a", "../../b", false),
            ("d/e/a", "../../b", true),
            ("a", "/etc/passwd", false),
            ("a", "b/../c", false), // `b` could be a link to a folder further up.
        ] {
            assert_eq!(stays_inside(path, target), inside, "{path} -> {target}");
        }
    }

    #[test]
    fn syncing_results_reopens_only_the_job_and_its_output() -> Result<()> {
        let job = tempfile::tempdir()?;
        let files = job.path().join("files");
        let output = files.join("output");
        let nested = output.join("pkg");
        fs::create_dir_all(&nested)?;
        let app = nested.join("app");
        fs::write(&app, b"code")?;
        fs::set_permissions(&app, fs::Permissions::from_mode(0o111))?;
        symlink("missing", nested.join("link"))?;
        open_folders(&output, false)?;
        assert_eq!(app.metadata()?.mode() & 0o777, 0o111);
        for dir in [&nested, &output, &files] {
            fs::set_permissions(dir, fs::Permissions::from_mode(0o000))?;
        }
        sync_results(job.path())?;
        assert_eq!(app.metadata()?.mode() & 0o777, 0o511);
        assert_eq!(fs::read(&app)?, b"code");
        fs::rename(&output, files.join("input"))?;
        symlink("input", &output)?;
        fs::set_permissions(&app, fs::Permissions::from_mode(0o000))?;
        sync_results(job.path())?;
        assert_eq!(app.metadata()?.mode() & 0o777, 0);
        Ok(())
    }

    #[test]
    fn packing_adds_only_missing_owner_read_permission() {
        for (before, after, run) in [(0o755, 0o755, true), (0o111, 0o511, true), (0, 0o400, false)] {
            let folder = tempfile::tempdir().unwrap();
            let file = folder.path().join("app");
            fs::write(&file, "code").unwrap();
            fs::set_permissions(&file, fs::Permissions::from_mode(before)).unwrap();
            let (capture, problems) = results(folder.path()).unwrap().unwrap();
            assert!(problems.is_empty());
            assert_eq!(file.metadata().unwrap().mode() & 0o777, after);
            assert_eq!(capture.tree.0["app"], Entry::File { content: content(b"code"), run });
        }
    }

    #[test]
    fn a_non_utf8_link_target_reports_the_link_name_and_encoding_problem() {
        use std::{ffi::OsStr, os::unix::ffi::OsStrExt};

        let dir = tempfile::tempdir().unwrap();
        symlink(OsStr::from_bytes(b"bad-\xff"), dir.path().join("report")).unwrap();
        let (capture, problems) = results(dir.path()).unwrap().unwrap();
        assert!(capture.tree.0.is_empty());
        assert_eq!(problems, ["symbolic link report has a non-UTF-8 target"]);
    }

    #[test]
    fn a_folder_arrives_as_it_was() {
        let (dir, files) = store();
        let folder = dir.path().join("output");
        fs::create_dir_all(folder.join("deep/empty")).unwrap();
        for (name, text) in [("a", "same"), ("deep/b", "same"), ("deep/run", "program"), ("nothing", "")] {
            fs::write(folder.join(name), text).unwrap();
        }
        fs::set_permissions(folder.join("deep/run"), fs::Permissions::from_mode(0o111)).unwrap();
        symlink("../a", folder.join("deep/link")).unwrap();
        // What a careless or a bad job could leave.
        symlink("/etc/passwd", folder.join("outside")).unwrap();
        fs::write(folder.join("secret"), "hidden").unwrap();
        fs::set_permissions(folder.join("secret"), fs::Permissions::from_mode(0o000)).unwrap();
        fs::set_permissions(folder.join("deep"), fs::Permissions::from_mode(0o000)).unwrap();
        drop(std::os::unix::net::UnixListener::bind(folder.join("socket")).unwrap());

        let (mut capture, problems) = results(&folder).unwrap().unwrap();
        assert_eq!(
            problems,
            ["cannot verify that symbolic link `outside` stays inside output/", "socket is not a regular file"]
        );
        let list = capture.save(&dir.path().join("list")).unwrap();
        let sent = capture.tree.clone();
        assert_eq!((sent.contents().len(), sent.bytes()), (4, 4 + 4 + 7 + 6));
        assert!(files.complete(&list).unwrap().is_none());
        let mut upload = Upload::new(capture);
        let total = upload.bytes;
        upload.compare(|wanted| wanted.iter().map(|content| files.have(content)).collect()).unwrap();
        assert_eq!(upload.missing(), total);
        assert!(!upload.is_done());
        upload.step(|parts, bytes| files.put(&parts, bytes)).unwrap();
        assert!(upload.is_done());
        assert_eq!(upload.missing(), 0);
        assert_eq!(files.complete(&list).unwrap(), Some(sent.clone()));
        let copy = dir.path().join("copy");
        fs::create_dir(&copy).unwrap();
        files.unpack(&sent, &copy).unwrap();
        assert_ne!(copy.join("deep/run").metadata().unwrap().permissions().mode() & 0o111, 0);
        assert_eq!(copy.join("secret").metadata().unwrap().permissions().mode() & 0o111, 0);
        let (again, problems) = results(&copy).unwrap().unwrap();
        assert_eq!((again.tree, problems), (sent.clone(), vec![]));
        assert!(files.unpack(&sent, &copy).is_err(), "nothing is overwritten");
        remove_all(&folder).unwrap();
        remove_all(&folder).unwrap();
        assert!(!folder.exists());
        // The same without copies.
        let moved = dir.path().join("moved");
        fs::create_dir(&moved).unwrap();
        let own = Files::open(&dir.path().join("own"), false).unwrap();
        for content in sent.contents() {
            let part = Part { content: content.clone(), from: 0, length: content.size };
            own.put(std::slice::from_ref(&part), &files.get(std::slice::from_ref(&part)).unwrap()).unwrap();
        }
        own.move_out(&sent, &moved).unwrap();
        assert_eq!(results(&moved).unwrap().unwrap().0.tree, sent);
        assert_eq!(Files::open(&dir.path().join("own"), false).unwrap().all().unwrap().len(), 0);

        // One damaged file is noticed, and deleted so that it can come again.
        let place = files.place(&content(b"program")).unwrap();
        fs::write(&place, "pr0gram").unwrap();
        let other = dir.path().join("other");
        fs::create_dir(&other).unwrap();
        assert!(files.unpack(&sent, &other).unwrap_err().to_string().contains("damaged"));
        assert!(!place.exists() && files.complete(&list).unwrap().is_none());
        fs::write(files.place(&list).unwrap(), "{}").unwrap();
        assert!(files.tree(&list).is_err());
    }

    #[test]
    fn only_a_disposable_copy_can_be_removed_after_a_size_mismatch() {
        let (dir, server) = store();
        let worker = Files::open(&dir.path().join("worker"), false).unwrap();
        let full = content(b"program");
        for files in [&worker, &server] {
            let place = files.place(&full).unwrap();
            fs::write(&place, "pro").unwrap();
            if files.durable {
                assert!(files.have(&full).is_err());
                assert_eq!(fs::read(place).unwrap(), b"pro");
            } else {
                assert_eq!(files.have(&full).unwrap(), 0);
                assert!(!place.exists());
                let part = Part { content: full.clone(), from: 0, length: full.size };
                files.put(&[part], b"program").unwrap();
                assert_eq!(files.have(&full).unwrap(), full.size);
            }
        }
    }

    #[test]
    fn an_unreadable_result_path_is_not_an_empty_directory() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("files"), "wrong type").unwrap();
        assert!(results(&dir.path().join("files/output")).is_err());
        assert!(results(&dir.path().join("missing")).unwrap().unwrap().0.tree.0.is_empty());
    }

    #[test]
    fn nothing_leads_out_through_the_folder_itself() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir(dir.path().join("private")).unwrap();
        fs::write(dir.path().join("private/key"), "secret").unwrap();
        symlink("private", dir.path().join("output")).unwrap();
        assert!(results(&dir.path().join("output")).unwrap().is_none());
        remove_all(&dir.path().join("output")).unwrap();
        assert!(dir.path().join("private/key").exists());
    }

    #[test]
    fn a_large_file_goes_on_where_it_stopped() {
        let (dir, files) = store();
        let large: Vec<u8> = (0..5_000_000_u32).flat_map(u32::to_le_bytes).collect();
        let path = dir.path().join("large");
        fs::write(&path, &large).unwrap();
        let sources = || {
            let mut capture = Capture::default();
            capture.add(vec![("large".into(), path.clone())]).unwrap();
            for name in 0..1500 {
                let small = dir.path().join(format!("small-{name}"));
                fs::write(&small, format!("{name}")).unwrap();
                capture.add(vec![(format!("small/{name}"), small)]).unwrap();
            }
            capture
        };
        let compare = |upload: &mut Upload| {
            upload.compare(|wanted| {
                assert!(wanted.len() <= TOGETHER);
                wanted.iter().map(|content| files.have(content)).collect()
            })
        };
        let mut upload = Upload::new(sources());
        compare(&mut upload).unwrap();
        for _ in 0..3 {
            upload
                .step(|parts, bytes| {
                    assert!(parts.len() <= TOGETHER && bytes.len() as u64 <= PIECE);
                    files.put(&parts, bytes)
                })
                .unwrap();
        }
        // The small ones are there, and a part of the large one. Somebody else goes on.
        let mut upload = Upload::new(sources());
        compare(&mut upload).unwrap();
        assert!(upload.left.len() == 1 && (1..20_000_000).contains(&upload.missing()), "{}", upload.missing());
        while !upload.is_done() {
            let before = upload.missing();
            upload.step(|parts, bytes| files.put(&parts, bytes)).unwrap();
            assert!(upload.missing() < before, "the resumed upload made no progress");
        }
        let tree = sources().tree;
        let mut got = HashMap::<Content, Vec<u8>>::new();
        let wanted = tree.contents().into_iter().map(|content| (content.clone(), 0));
        download(
            wanted,
            |parts| {
                assert!(!parts.is_empty(), "the download made no progress");
                files.get(&parts)
            },
            |part, bytes| {
                let file = got.entry(part.content.clone()).or_default();
                assert_eq!(file.len() as u64, part.from);
                file.extend(bytes);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(got.len(), 1501);
        assert!(got.iter().all(|(known, bytes)| content(bytes) == *known));
        // A file that changes on the way is noticed.
        let mut upload = Upload::new(sources());
        fs::write(&path, "short").unwrap();
        upload.left.retain(|(place, _)| *place == 0);
        assert!(upload.step(|_, _| Ok(vec![])).unwrap_err().to_string().contains("changed during upload"));
    }

    #[test]
    fn a_live_file_does_not_keep_a_duplicate_partial_upload() {
        let (dir, files) = store();
        let new = dir.path().join("files/new");
        let full = [part(b"aged", 0, 4), part(b"live", 0, 4)];
        let needed = full.iter().map(|part| part.content.hash.clone()).collect();
        // A project finishes two files independently of the worker.
        let prefixes = [part(b"aged", 0, 2), part(b"live", 0, 2), part(b"next", 0, 2)];
        assert_eq!(files.put(&prefixes, b"agline").unwrap(), [2, 2, 2]);
        assert_eq!(files.receive(&full, b"agedlive", Some("project")).unwrap(), [4, 4]);
        let aged = new.join(content(b"aged").hash);
        File::open(&aged).unwrap().set_modified(SystemTime::now() - Duration::from_secs(25 * 3600)).unwrap();

        let cleanup = files.sweep(&needed, Some(&HashSet::new())).unwrap();
        assert_eq!(files.have(&content(b"next")).unwrap(), 2);
        assert_eq!(fs::read(new.join(content(b"live").hash)).unwrap(), b"li");
        let restart = files.sweep(&needed, None).unwrap();
        assert_eq!((cleanup, restart), (2, 4));
        assert_eq!(fs::read_dir(new).unwrap().count(), 0);
        assert_eq!(files.get(&full).unwrap(), b"agedlive");
    }

    #[test]
    fn only_files_that_nobody_needs_are_deleted() {
        let (_dir, files) = store();
        let age = |bytes: &[u8], hours: u64| {
            let time = SystemTime::now() - Duration::from_secs(hours * 3600);
            File::open(files.place(&content(bytes)).unwrap()).unwrap().set_modified(time).unwrap();
        };
        let add = |names: &[&str]| {
            for name in names {
                files.put(&[part(name.as_bytes(), 0, name.len() as u64)], name.as_bytes()).unwrap();
            }
        };
        let left = |names: &[&str]| -> Vec<bool> {
            names.iter().map(|name| files.place(&content(name.as_bytes())).unwrap().exists()).collect()
        };
        let hashes = |names: &[&str]| names.iter().map(|name| content(name.as_bytes()).hash).collect::<HashSet<_>>();
        let all = ["shared", "old", "forgotten", "new"];
        add(&all);
        age(b"shared", 100);
        age(b"forgotten", 25);
        assert_eq!(files.sweep(&hashes(&["shared"]), Some(&hashes(&["shared", "old"]))).unwrap(), 3 + 9);
        assert_eq!(left(&all), [true, false, false, true]);
        // Asking for a file keeps it for another day.
        age(b"new", 25);
        files.have(&content(b"new")).unwrap();
        assert_eq!(files.sweep(&hashes(&["shared"]), Some(&hashes(&[]))).unwrap(), 0);

        add(&["a", "b", "c"]);
        age(b"a", 3);
        age(b"b", 4);
        age(b"shared", 2);
        let count = AtomicUsize::new(0);
        files.make_room(|| Ok(count.fetch_add(1, Ordering::Relaxed) < 2)).unwrap();
        assert_eq!(left(&["a", "b", "shared", "c", "new"]), [false, false, true, true, true]);
        files.make_room(|| Ok(true)).unwrap();
        assert_eq!(left(&["shared", "c", "new"]), [false, false, false]);
    }

    #[test]
    fn some_of_the_disk_stays_free() {
        let gb = 1_000_000_000;
        for (free, all, low) in
            [(6, 100, false), (5, 100, false), (4, 100, true), (21, 4000, false), (19, 4000, true), (0, 1, true)]
        {
            assert_eq!(is_low(free * gb, all * gb), low, "{free} of {all}");
        }
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing");
        assert!(almost_full(&missing).is_err());
        assert!(space(&missing).is_err());
        let (free, total) = space(dir.path()).unwrap();
        assert_eq!(total, disk_space(dir.path()).unwrap().total);
        assert!(free <= total);
        almost_full(dir.path()).unwrap();
    }
}
