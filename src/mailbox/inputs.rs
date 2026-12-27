//! A worker must not interpret a stale directory listing as an empty input set.
//! Derive the manifest from the submitter's source tree, before publishing anything.
use std::{
    collections::BTreeSet,
    fs::{self, File},
    io::{Read, Write},
    os::{
        fd::IntoRawFd,
        unix::fs::{MetadataExt, PermissionsExt},
    },
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use walkdir::WalkDir;

use super::{
    read_json, validate_rel_path,
    worktree::{self, Worktree},
};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    script: Payload,
    spec: Payload,
    // Relative names in parent-first order. Null denotes a directory, including an empty one.
    inputs: Vec<(String, Option<Payload>)>,
    worktree: Option<Packed>,
}

/// The files of a worktree, and the archive that holds them.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Packed {
    files: usize,
    bytes: u64,
    archive: Payload,
}

/// What a job gets besides its script and settings.
#[derive(Default)]
pub(crate) struct Sources {
    /// Paths with their names under input/.
    pub inputs: Vec<(PathBuf, PathBuf)>,
    pub worktree: Option<WorktreeSource>,
}

pub(crate) enum WorktreeSource {
    Folder(Worktree),
    /// The files of an earlier submission.
    Bundle(PathBuf),
}

#[derive(Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Payload {
    bytes: u64,
    sha256: String,
}

impl Payload {
    fn from_bytes(bytes: &[u8]) -> Self {
        Self { bytes: bytes.len() as u64, sha256: format!("{:x}", Sha256::digest(bytes)) }
    }

    // Use the same bounded, cancellable pass for copying and verifying.
    fn transfer(
        path: &Path,
        mut dest: impl Write,
        buffer: &mut [u8],
        check: &mut impl FnMut() -> Result<()>,
    ) -> Result<Self> {
        let mut input = open(path)?;
        let meta = input.metadata()?;
        ensure!(meta.is_file(), "expected a file at {}", path.display());
        let mut digest = Sha256::new();
        let mut bytes = 0;
        loop {
            check()?;
            let n = input.read(buffer)?;
            if n == 0 {
                break;
            }
            bytes += n as u64;
            ensure!(bytes <= meta.len(), "file grew during transfer");
            let chunk = buffer.get(..n).context("invalid read length")?;
            digest.update(chunk);
            dest.write_all(chunk)?;
        }
        ensure!(bytes == meta.len(), "file shrank during transfer");
        Ok(Self { bytes, sha256: format!("{:x}", digest.finalize()) })
    }
}

fn open(path: &Path) -> Result<File> {
    File::open(path).with_context(|| format!("cannot read {}", path.display()))
}

#[allow(unsafe_code)]
fn close_writer(file: File) -> Result<()> {
    file.sync_all()?;
    // SAFETY: consume the only writer. Do not retry a failed close on a
    // descriptor which may already have been reused by another task.
    if unsafe { libc::close(file.into_raw_fd()) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(())
}

/// Always use a fresh name. A failed write leaves an unselectable object.
pub(crate) fn seal_bytes(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut file = File::create_new(path)?;
    file.write_all(bytes)?;
    close_writer(file)?;
    ensure!(fs::read(path)? == bytes, "cannot verify closed file {}", path.display());
    Ok(())
}

/// Counts and hashes what passes through.
struct Hashing {
    file: File,
    digest: Sha256,
    bytes: u64,
}

impl Write for Hashing {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        let n = self.file.write(data)?;
        self.digest.update(data.get(..n).unwrap_or_default());
        self.bytes += n as u64;
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}

fn seal_worktree(source: &WorktreeSource, bundle: &Path, buffer: &mut [u8]) -> Result<Packed> {
    let path = bundle.join(worktree::ARCHIVE);
    match source {
        WorktreeSource::Folder(tree) => {
            let mut out = Hashing { file: File::create_new(&path)?, digest: Sha256::new(), bytes: 0 };
            tree.pack(&mut out)?;
            close_writer(out.file)?;
            let archive = Payload { bytes: out.bytes, sha256: format!("{:x}", out.digest.finalize()) };
            let closed = Payload::transfer(&path, std::io::sink(), buffer, &mut || Ok(()))?;
            ensure!(closed == archive, "cannot verify closed file {}", path.display());
            Ok(Packed { files: tree.files(), bytes: tree.bytes(), archive })
        }
        WorktreeSource::Bundle(old) => {
            let manifest: Manifest = read_json(&old.join("inputs.json"))?;
            let packed = manifest.worktree.context("the earlier job has no worktree")?;
            let copied = seal_copy(&old.join(worktree::ARCHIVE), &path, buffer, &mut || Ok(()))?;
            ensure!(copied == packed.archive, "the worktree of the earlier job has changed");
            Ok(packed)
        }
    }
}

/// Copy a stable source, then compare it to the bytes at the closed path.
/// Bound memory independently of file size and keep checking cancellation
/// throughout both passes.
pub(crate) fn seal_copy(
    src: &Path,
    dst: &Path,
    buffer: &mut [u8],
    check: &mut impl FnMut() -> Result<()>,
) -> Result<Payload> {
    let mut output = File::create_new(dst).with_context(|| format!("create {}", dst.display()))?;
    let payload = Payload::transfer(src, &mut output, buffer, check)?;
    output.set_permissions(src.metadata()?.permissions())?;
    close_writer(output)?;
    let closed = Payload::transfer(dst, std::io::sink(), buffer, check)?;
    ensure!(closed == payload, "cannot verify closed file {}", dst.display());
    Ok(payload)
}

// The submitter chooses local inputs. Workers can only read datasets
// inside their configured share. Sources must stay stable during staging.
fn source_entries<'a>(
    src: &'a Path,
    excluded: &'a Path,
    shared_root: Option<&'a Path>,
) -> impl Iterator<Item = Result<walkdir::DirEntry>> + 'a {
    WalkDir::new(src).follow_links(true).sort_by_file_name().into_iter().map(move |item| {
        let item = item?;
        if item.depth() == 0 || item.path_is_symlink() {
            let target = item.path().canonicalize()?;
            if excluded.try_exists()? {
                let dir = excluded.canonicalize()?;
                ensure!(
                    !dir.starts_with(&target) && !target.starts_with(&dir),
                    "{} includes its own {}",
                    if shared_root.is_some() { "shared_data" } else { "input" },
                    if shared_root.is_some() { "workspace" } else { "mailbox submission" }
                );
            }
            if let Some(root) = shared_root {
                ensure!(
                    target.starts_with(root.canonicalize()?),
                    "shared_data path escapes its mount: {}",
                    item.path().display()
                );
            }
        }
        Ok(item)
    })
}

// Each job gets its own copy. There is no shared writable staging area or
// published cache to repair after a crash. Keep directories removable.
pub(crate) fn stage_data(
    root: &Path,
    work: &Path,
    paths: &[String],
    check: &mut impl FnMut() -> Result<()>,
) -> Result<()> {
    let data = work.join("data");
    let mut paths: Vec<_> = paths.iter().map(|p| Path::new(p.trim_end_matches('/'))).collect();
    paths.sort();
    let mut buffer = vec![0; 128 * 1024];
    for rel in paths {
        check()?;
        if data.join(rel).try_exists()? {
            continue; // A requested parent already included it.
        }
        for item in source_entries(&root.join(rel), work, Some(root)) {
            check()?;
            let item = item?;
            let dst = data.join(item.path().strip_prefix(root)?);
            if item.file_type().is_dir() {
                fs::create_dir_all(dst)?;
            } else {
                ensure!(item.file_type().is_file(), "unsupported dataset entry {}", item.path().display());
                fs::create_dir_all(dst.parent().context("missing data directory")?)?;
                seal_copy(item.path(), &dst, &mut buffer, check)?;
                let mut permissions = dst.metadata()?.permissions();
                permissions.set_readonly(true);
                fs::set_permissions(dst, permissions)?;
            }
        }
    }
    Ok(())
}

/// Everything to copy for one input, with its name under input/.
fn input_entries<'a>(
    mailbox: &'a Path,
    bundle: Option<&'a Path>,
    src: &'a Path,
    name: &'a Path,
) -> impl Iterator<Item = Result<(walkdir::DirEntry, String, fs::Metadata)>> + 'a {
    // Another submission's files are complete and never change.
    let resubmitted = src.starts_with(mailbox.join("bundles"));
    let excluded = if resubmitted { bundle.unwrap_or(Path::new("")) } else { mailbox };
    source_entries(src, excluded, None).map(move |item| {
        let item = item?;
        let path = if item.depth() == 0 { name.to_owned() } else { name.join(item.path().strip_prefix(src)?) };
        let rel = path.to_str().context("input filenames must be UTF-8")?;
        validate_rel_path(rel)?;
        ensure!(!rel.contains("//") && !rel.ends_with('/'), "ambiguous input path");
        let meta = item.metadata()?;
        ensure!(meta.is_dir() || meta.is_file(), "unsupported input type: {}", item.path().display());
        Ok((item, rel.to_owned(), meta))
    })
}

pub(super) fn pack(mailbox: &Path, bundle: &Path, sources: &Sources, script: &[u8], spec: &[u8]) -> Result<()> {
    let mut buffer = vec![0; 128 * 1024];
    let packed = sources.worktree.as_ref().map(|tree| seal_worktree(tree, bundle, &mut buffer)).transpose()?;
    let mut manifest = Manifest {
        script: Payload::from_bytes(script),
        spec: Payload::from_bytes(spec),
        inputs: Vec::new(),
        worktree: packed,
    };
    let staging = bundle.metadata()?;
    let root = bundle.join("input");
    fs::create_dir(&root)?;
    for (src, name) in &sources.inputs {
        for item in input_entries(mailbox, Some(bundle), src, name) {
            let (item, rel, meta) = item?;
            ensure!(
                (meta.dev(), meta.ino()) != (staging.dev(), staging.ino()),
                "input includes its own mailbox submission"
            );
            let dst = root.join(&rel);
            let payload = if meta.is_dir() {
                fs::create_dir(&dst)?;
                None
            } else {
                Some(seal_copy(item.path(), &dst, &mut buffer, &mut || Ok(()))?)
            };
            manifest.inputs.push((rel, payload));
        }
    }
    seal_bytes(&bundle.join("inputs.json"), &serde_json::to_vec(&manifest)?)
}

/// Names and sizes of everything under input/, where folders have no size, and
/// the worktree.
pub(crate) type Listing = (Vec<(String, Option<u64>)>, Option<Contents>);

pub(crate) fn listing(bundle: &Path) -> Result<Listing> {
    let manifest: Manifest = read_json(&bundle.join("inputs.json"))?;
    let names = manifest.inputs.into_iter().map(|(name, payload)| (name, payload.map(|p| p.bytes)));
    Ok((names.collect(), manifest.worktree.map(Contents::of)))
}

#[derive(Serialize)]
pub(crate) struct Contents {
    pub files: usize,
    pub bytes: u64,
    /// Differs whenever a name or a file's contents differ. Left out before
    /// submission.
    #[serde(skip_serializing_if = "Option::is_none")]
    sha256: Option<String>,
    /// Other repositories in a worktree. Known only before submission.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub skipped: Vec<String>,
}

impl Contents {
    fn of(packed: Packed) -> Self {
        Self { files: packed.files, bytes: packed.bytes, sha256: Some(packed.archive.sha256), skipped: Vec::new() }
    }

    pub(crate) fn unsent(tree: &Worktree) -> Self {
        Self { files: tree.files(), bytes: tree.bytes(), sha256: None, skipped: tree.skipped() }
    }
}

/// One file or folder given with --input. A file has the digest of its contents.
#[derive(Serialize)]
pub(crate) struct Input {
    name: String,
    #[serde(flatten)]
    contents: Contents,
}

/// The inputs of a submitted job, and its worktree.
pub(crate) fn submitted(bundle: &Path) -> Result<(Vec<Input>, Option<Contents>)> {
    let manifest: Manifest = read_json(&bundle.join("inputs.json"))?;
    // Each input is followed by what it contains.
    let of_one_input = |_: &(String, Option<Payload>), next: &(String, Option<Payload>)| next.0.contains('/');
    let describe = |entries: &[(String, Option<Payload>)]| {
        let (name, payload) = entries.first().context("empty input")?;
        let files = entries.iter().filter_map(|(_, payload)| payload.as_ref());
        let digest = match payload {
            Some(file) => file.sha256.clone(),
            None => format!("{:x}", Sha256::digest(serde_json::to_vec(entries)?)),
        };
        let (files, bytes) = (files.clone().count(), files.map(|p| p.bytes).sum());
        Ok(Input { name: name.clone(), contents: Contents { files, bytes, sha256: Some(digest), skipped: Vec::new() } })
    };
    let inputs = manifest.inputs.chunk_by(of_one_input).map(describe).collect::<Result<_>>()?;
    Ok((inputs, manifest.worktree.map(Contents::of)))
}

/// The inputs of a job that is not submitted yet, after the same checks.
pub(crate) fn preview(mailbox: &Path, inputs: &[(PathBuf, PathBuf)]) -> Result<Vec<Input>> {
    let describe = |(src, name): &(PathBuf, PathBuf)| {
        let mut contents = Contents { files: 0, bytes: 0, sha256: None, skipped: Vec::new() };
        for item in input_entries(mailbox, None, src, name) {
            let (item, _, meta) = item?;
            if meta.is_file() {
                open(item.path())?;
                contents.files += 1;
                contents.bytes += meta.len();
            }
        }
        Ok(Input { name: name.display().to_string(), contents })
    };
    inputs.iter().map(describe).collect()
}

/// The script and files of an earlier submission, to submit them again. Files
/// that will be replaced anyway may be gone.
pub(crate) fn again(bundle: &Path, replaced: &BTreeSet<PathBuf>, worktree: bool) -> Result<(Vec<u8>, Sources)> {
    let manifest: Manifest = read_json(&bundle.join("inputs.json")).context("read input manifest")?;
    let kept = |path: PathBuf| {
        ensure!(
            path.exists(),
            "the input files were deleted by cleanup. Send the files again with --input and --worktree"
        );
        Ok(path)
    };
    let mut sources = Sources::default();
    for (rel, _) in manifest.inputs.iter().filter(|(rel, _)| !rel.contains('/') && !replaced.contains(Path::new(rel))) {
        sources.inputs.push((kept(bundle.join("input").join(rel))?, rel.into()));
    }
    if manifest.worktree.is_some() && !worktree {
        kept(bundle.join(worktree::ARCHIVE))?;
        sources.worktree = Some(WorktreeSource::Bundle(bundle.into()));
    }
    Ok((fs::read(bundle.join("run.sh"))?, sources))
}

pub(crate) fn stage(bundle: &Path, work: &Path, check: &mut impl FnMut() -> Result<()>) -> Result<()> {
    let metadata = bundle.join("inputs.json");
    ensure!(metadata.symlink_metadata()?.is_file(), "invalid input manifest");
    let manifest: Manifest = read_json(&metadata).context("read input manifest")?;
    let mut buffer = vec![0; 128 * 1024];
    let mut copy = |rel: &Path, payload: Option<Payload>| -> Result<()> {
        check()?;
        let src = bundle.join(rel);
        let dst = work.join(rel);
        let meta = src.symlink_metadata()?;
        if let Some(expected) = payload {
            ensure!(meta.is_file() && meta.len() == expected.bytes, "invalid input {}", src.display());
            let actual = seal_copy(&src, &dst, &mut buffer, check)?;
            ensure!(actual == expected, "input manifest mismatch: {}", rel.display());
        } else {
            ensure!(meta.is_dir(), "invalid input directory {}", src.display());
            fs::create_dir(&dst)?;
        }
        Ok(())
    };
    copy(Path::new("task.json"), Some(manifest.spec))?;
    copy(Path::new("run.sh"), Some(manifest.script))?;
    fs::set_permissions(work.join("run.sh"), fs::Permissions::from_mode(0o755))?;
    if !manifest.inputs.is_empty() {
        ensure!(bundle.join("input").symlink_metadata()?.is_dir(), "invalid input root");
        fs::create_dir_all(work.join("input"))?;
    }
    for (rel, payload) in manifest.inputs {
        validate_rel_path(&rel)?;
        ensure!(!rel.contains("//") && !rel.ends_with('/'), "ambiguous input path");
        copy(&Path::new("input").join(rel), payload)?;
    }
    if let Some(packed) = manifest.worktree {
        copy(Path::new(worktree::ARCHIVE), Some(packed.archive))?;
        let archive = work.join(worktree::ARCHIVE);
        worktree::unpack(&archive, &work.join("worktree"), check)?;
        fs::remove_file(archive)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mailbox::{Mailbox, TaskSpec};

    #[test]
    fn staging_requires_the_entire_published_manifest() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mb = Mailbox::new(dir.path().join("mb"));
        let src = dir.path().join("src");
        fs::create_dir_all(src.join("empty"))?;
        fs::write(src.join("config"), "abc")?;
        let id = mb.submit_task(&TaskSpec::default(), b"echo ok", &[(src, "set".into())])?;
        let bundle = mb.bundle_dir(&id)?;
        let attempt = || -> Result<()> {
            let work = tempfile::tempdir_in(dir.path())?;
            stage(&bundle, work.path(), &mut || Ok(()))
        };
        for name in ["inputs.json", "task.json", "run.sh", "input", "input/set/config", "input/set/empty"] {
            let item = bundle.join(name);
            let hidden = dir.path().join("hidden");
            fs::rename(&item, &hidden)?;
            assert!(attempt().is_err(), "silently accepted missing {name}");
            fs::rename(&hidden, &item)?;
        }
        let input = bundle.join("input/set/config");
        fs::write(&input, "ab")?;
        assert!(attempt().is_err());
        fs::write(&input, "xyz")?;
        assert!(attempt().is_err(), "accepted different input with the same size");
        fs::write(input, "abc")?;
        fs::write(bundle.join("run.sh"), b"echo NO")?;
        assert!(attempt().is_err(), "accepted a substituted script");
        fs::write(bundle.join("run.sh"), b"echo ok")?;
        let hidden = dir.path().join("hidden");
        let root = bundle.join("input");
        fs::rename(&root, &hidden)?;
        std::os::unix::fs::symlink(&hidden, &root)?;
        assert!(attempt().is_err(), "accepted an aliased input root");
        fs::remove_file(&root)?;
        fs::rename(&hidden, &root)?;
        let work = tempfile::tempdir_in(dir.path())?;
        stage(&bundle, work.path(), &mut || Ok(()))?;
        assert!(work.path().join("input/set/empty").is_dir());
        assert_eq!(fs::read(work.path().join("input/set/config"))?, b"abc");
        Ok(())
    }

    #[test]
    fn failed_input_copy_never_exposes_a_partial_bundle() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mb = Mailbox::new(dir.path().join("mb"));
        let src = dir.path().join("a");
        fs::write(&src, "input")?;
        let spec = TaskSpec { task_id: "attempt".into(), ..Default::default() };
        let inputs = [(src.clone(), "a".into()), (src.clone(), "a".into())];
        assert!(mb.submit_task(&spec, b"true", &inputs).is_err());
        assert!(mb.read_task_spec("attempt")?.is_none());
        let recursive = [(mb.root().to_owned(), "mailbox".into())];
        assert!(mb.submit_task(&spec, b"true", &recursive).is_err());
        assert_eq!(mb.submit_task(&spec, b"true", &inputs[..1])?, "attempt");
        Ok(())
    }
}
