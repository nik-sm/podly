//! A job records the digest of an OCI image config. The config includes the
//! digests of all unpacked layers. Only Podman interprets the layer contents.
use std::{
    collections::{BTreeMap, HashSet},
    fs,
    os::unix::fs::MetadataExt,
    path::Path,
    process::{Command, Stdio},
    sync::atomic::AtomicBool,
};

use anyhow::{Context, Result, bail, ensure};
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{
    Membership, Server,
    files::{Capture, Content, Entry, Files, Tree},
    serve::{Reply, Request, call},
};

const MANIFEST: &str = "application/vnd.oci.image.manifest.v1+json";
const CONFIG: &str = "application/vnd.oci.image.config.v1+json";
const LAYER: &str = "application/vnd.oci.image.layer.v1.tar";

pub fn name(text: &str) -> Result<()> {
    ensure!(
        !text.is_empty() && !text.contains([':', '\0']) && !text.contains(char::is_whitespace),
        "use an image name without a colon or whitespace"
    );
    Ok(())
}

pub fn hash(id: &str) -> Result<&str> {
    let hex = id.strip_prefix("sha256:").context("image ID needs the sha256: prefix")?;
    ensure!(
        hex.len() == 64 && hex.bytes().all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c)),
        "invalid image ID {id:?}"
    );
    Ok(hex)
}

pub fn local(name: &str) -> Result<String> {
    ensure!(!name.starts_with('-'), "invalid local image name");
    let output = Command::new("podman")
        .args(["image", "inspect", "--format", "{{.Id}}", name])
        .stdin(Stdio::null())
        .output()
        .context("cannot inspect local image")?;
    ensure!(
        output.status.success(),
        "cannot find local image {name}. Run podly build or specify --image. {}",
        String::from_utf8_lossy(&output.stderr).trim()
    );
    let text = String::from_utf8(output.stdout)?;
    let id = format!("sha256:{}", text.trim().trim_start_matches("sha256:"));
    hash(&id)?;
    Ok(id)
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Blob {
    #[serde(rename = "mediaType")]
    kind: String,
    digest: String,
    size: u64,
}

impl Blob {
    fn content(&self) -> Result<Content> {
        Ok(Content { hash: hash(&self.digest)?.to_string(), size: self.size })
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct Index {
    #[serde(rename = "schemaVersion")]
    version: u32,
    manifests: Vec<Blob>,
}

/// Do not forward name annotations, URLs, paths or private registry details.
/// The worker constructs a single unnamed local image from these descriptors.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Image {
    #[serde(rename = "schemaVersion")]
    version: u32,
    #[serde(rename = "mediaType")]
    kind: String,
    config: Blob,
    layers: Vec<Blob>,
}

impl Image {
    pub fn id(&self) -> &str {
        &self.config.digest
    }

    pub fn contents(&self) -> Result<Vec<Content>> {
        ensure!(self.version == 2 && self.kind == MANIFEST && self.config.kind == CONFIG, "expected an OCI image");
        for layer in &self.layers {
            ensure!(
                matches!(layer.kind.strip_prefix(LAYER), Some("" | "+gzip" | "+zstd")),
                "unsupported OCI layer type"
            );
        }
        std::iter::once(&self.config).chain(&self.layers).map(Blob::content).collect()
    }

    pub fn export(id: &str, dir: &Path) -> Result<(Self, Capture)> {
        // Converting a Docker config to OCI may rewrite its JSON and change
        // the ID. Export the original format and change only descriptor types.
        let metadata =
            Command::new("podman").args(["image", "inspect", "--format", "{{.ManifestType}}", hash(id)?]).output()?;
        let docker = metadata.stdout.starts_with(b"application/vnd.docker.");
        let mut save = Command::new("podman");
        save.args(["save", "-q", "--format"]);
        if docker {
            save.args(["docker-dir", "--compress"]);
        } else {
            save.arg("oci-dir");
        }
        let status =
            save.arg("--output").arg(dir).arg(hash(id)?).stdin(Stdio::null()).stdout(Stdio::null()).status()?;
        ensure!(status.success(), "cannot export image {id}");
        let (image, blobs) = if docker {
            let mut image: Self = serde_json::from_slice(&fs::read(dir.join("manifest.json"))?)?;
            image.kind = MANIFEST.into();
            image.config.kind = CONFIG.into();
            for layer in &mut image.layers {
                layer.kind = match layer.kind.as_str() {
                    "application/vnd.docker.image.rootfs.diff.tar.gzip" => format!("{LAYER}+gzip"),
                    "application/vnd.docker.image.rootfs.diff.tar" => LAYER.into(),
                    _ => bail!("unsupported Docker image layer"),
                }
            }
            (image, dir.to_owned())
        } else {
            let index: Index = serde_json::from_slice(&fs::read(dir.join("index.json"))?)?;
            let [manifest] = index.manifests.as_slice() else { bail!("expected exactly one image") };
            let blobs = dir.join("blobs/sha256");
            let image: Self = serde_json::from_slice(&fs::read(blobs.join(hash(&manifest.digest)?))?)?;
            (image, blobs)
        };
        ensure!(image.id() == id, "the exported image changed");
        let mut capture = Capture::default();
        let contents = image.contents()?;
        let files: std::collections::BTreeMap<_, _> =
            contents.iter().map(|c| (c.hash.clone(), blobs.join(&c.hash))).collect();
        capture.add(files.into_iter().collect())?;
        let captured = capture.tree.contents();
        ensure!(contents.iter().all(|c| captured.contains(c)), "damaged image export");
        Ok((image, capture))
    }

    fn import(&self, files: &Files) -> Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let mut tree = Tree::default();
        tree.0.insert("blobs".into(), Entry::Folder);
        tree.0.insert("blobs/sha256".into(), Entry::Folder);
        for content in self.contents()? {
            tree.0.insert(format!("blobs/sha256/{}", content.hash), Entry::File { content, run: false });
        }
        files.unpack(&tree, root)?;
        let bytes = serde_json::to_vec(self)?;
        let digest = format!("{:x}", Sha256::digest(&bytes));
        fs::write(root.join("blobs/sha256").join(&digest), &bytes)?;
        let manifest = Blob { kind: MANIFEST.into(), digest: format!("sha256:{digest}"), size: bytes.len() as u64 };
        fs::write(root.join("index.json"), serde_json::to_vec(&Index { version: 2, manifests: vec![manifest] })?)?;
        fs::write(root.join("oci-layout"), br#"{"imageLayoutVersion":"1.0.0"}"#)?;
        let output = Command::new("podman")
            .args(["pull", "-q", &format!("oci:{}", root.display())])
            .stdin(Stdio::null())
            .output()?;
        ensure!(output.status.success(), "cannot import job image: {}", String::from_utf8_lossy(&output.stderr).trim());
        ensure!(local(hash(self.id())?)? == self.id(), "Podman loaded a different image");
        Ok(())
    }
}

/// Fetch an image unless Podman already has it. `ours` gets an empty file for
/// each image that Podly brought here. The file's time is that of the last use.
pub fn prepare(
    id: &str,
    server: &mut Membership,
    files: &Files,
    ours: &Path,
    canceled: &AtomicBool,
    progress: &super::metrics::Progress,
) -> Result<()> {
    let key = hash(id)?;
    let mark = ours.join(key);
    if local(key).as_deref().ok() == Some(id) {
        if let Ok(mark) = fs::File::open(&mark) {
            mark.set_modified(std::time::SystemTime::now())?;
        }
        return Ok(());
    }
    let Reply::Image(image) = call(server, &Request::Image { id: id.to_string() }, &[])?.0 else {
        bail!("unexpected server response to image download request")
    };
    ensure!(image.id() == id, "server returned a different image than the job requested");
    let wanted = files.missing(image.contents()?.iter())?;
    progress.lock().live.fetched_image = true;
    super::transfer::receive(files, server, wanted, canceled, progress, true)?;
    // Before the import, so that a crash leaves no image without its mark.
    fs::create_dir_all(ours)?;
    fs::File::create(mark)?.set_modified(std::time::SystemTime::now())?;
    image.import(files)
}

/// Remove images that Podly brought here, those unused for longest first.
/// An image that the operator has tagged since then belongs to the operator.
pub fn make_room(ours: &Path, used: &HashSet<String>, full: impl Fn() -> Result<bool>) -> Result<()> {
    if !ours.try_exists()? {
        return Ok(());
    }
    let podman = |args: &[&str]| -> Result<(Option<i32>, String)> {
        let out = Command::new("podman").args(args).stdin(Stdio::null()).output().context("cannot run Podman")?;
        Ok((out.status.code(), String::from_utf8_lossy(&out.stdout).trim().to_owned()))
    };
    let (_, store) = podman(&["info", "--format", "{{.Store.GraphRoot}}"])?;
    if fs::metadata(&store).context("cannot find Podman's storage")?.dev() != fs::metadata(ours)?.dev() {
        return Ok(()); // That would free space on another disk.
    }
    let mut marks = Vec::new();
    for entry in fs::read_dir(ours)? {
        let entry = entry?;
        marks.push((entry.metadata()?.modified()?, entry.path(), entry.file_name().display().to_string()));
    }
    marks.sort_unstable();
    for (_, mark, key) in marks.into_iter().filter(|(_, _, key)| !used.contains(key)) {
        if !full()? {
            break;
        }
        let tagged = match podman(&["image", "inspect", "--format", "{{len .RepoTags}}", &key])? {
            (Some(0), tags) => tags != "0",
            _ if podman(&["image", "exists", &key])?.0 == Some(1) => true, // Somebody else removed it.
            _ => continue,
        };
        // Podman refuses if any container still uses the image.
        if tagged || podman(&["image", "rm", "--no-prune", &key])?.0 == Some(0) {
            fs::remove_file(mark)?;
        }
    }
    Ok(())
}

#[derive(Debug, Serialize, Deserialize)]
pub struct PublishedImages {
    pub default: String,
    pub images: BTreeMap<String, String>,
}

impl Server {
    pub fn published_images(&self, project: &str, default: &str) -> Result<PublishedImages> {
        let mut query = self.store.0.prepare("SELECT name,id FROM image_names WHERE project=?")?;
        let images = query.query_map([project], |row| Ok((row.get(0)?, row.get(1)?)))?.collect::<Result<_, _>>()?;
        Ok(PublishedImages { default: default.into(), images })
    }

    pub fn register_image(&mut self, project: &str, label: Option<&str>, image: &Image) -> Result<()> {
        let text = serde_json::to_string(image)?;
        self.store.together(|store| {
            store.0.execute(
                "INSERT INTO images VALUES (?,?,unixepoch()) ON CONFLICT (id) DO UPDATE SET published=excluded.published",
                [image.id(), &text],
            )?;
            store.0.execute("INSERT OR IGNORE INTO project_images VALUES (?,?)", [project, image.id()])?;
            if let Some(label) = label {
                name(label)?;
                store.0.execute("INSERT OR REPLACE INTO image_names VALUES (?,?,?)", [project, label, image.id()])?;
            }
            Ok(())
        })
    }

    pub fn image_id(&self, project: &str, label: &str, default: &str) -> Result<String> {
        if label.contains(':') {
            ensure!(
                label.starts_with("sha256:"),
                "use a published Podly image name or registered sha256:ID. Omit --image to use the cluster default"
            );
            hash(label)?;
            let known: bool = self.store.0.query_row(
                "SELECT EXISTS(SELECT 1 FROM project_images WHERE (project=? OR project='') AND id=?)",
                params![project, label],
                |r| r.get(0),
            )?;
            ensure!(
                known || label == default,
                "unknown image ID {label}. Check podly cluster images or omit --image to use the cluster default"
            );
            return Ok(label.into());
        }
        name(label)?;
        self.store
            .0
            .query_row("SELECT id FROM image_names WHERE project=? AND name=?", [project, label], |r| r.get(0))
            .optional()?
            .with_context(|| {
                format!("unknown image {label}. List images with podly cluster images. In a Podly cluster sandbox, run podly cluster build --image {label} DIR. Omit --image to use the cluster default")
            })
    }

    /// Forget images that nobody has published or used for this long. A name,
    /// the default and unfinished jobs keep theirs. One project only gives up
    /// its own claim. The files go once no project has any.
    pub fn clean_images(&mut self, age: u32, project: Option<&str>, default: &str, dry: bool) -> Result<Vec<String>> {
        self.store.together(|store| {
            let mut query = store.0.prepare(
                r#"WITH used AS (
                     SELECT DISTINCT json_extract(spec,'$.image') AS id FROM jobs LEFT JOIN finished ON job=jobs.id
                     WHERE spec<>'' AND CASE WHEN "end" IS NULL THEN NOT canceled ELSE at>unixepoch()-?1 END)
                   SELECT DISTINCT p.id FROM project_images p JOIN images i ON i.id=p.id
                   WHERE i.published<=unixepoch()-?1 AND (?2 IS NULL OR p.project=?2) AND p.id<>?3
                   AND NOT EXISTS (SELECT 1 FROM image_names n WHERE n.id=p.id)
                   AND NOT EXISTS (SELECT 1 FROM used WHERE used.id=p.id) ORDER BY p.id"#,
            )?;
            let ids =
                query.query_map(params![age, project, default], |r| r.get(0))?.collect::<Result<Vec<String>, _>>()?;
            if !dry {
                for id in &ids {
                    let claims = "DELETE FROM project_images WHERE id=?1 AND (?2 IS NULL OR project=?2)";
                    store.0.execute(claims, params![id, project])?;
                }
                store.0.execute("DELETE FROM images WHERE id NOT IN (SELECT id FROM project_images)", [])?;
            }
            Ok(ids)
        })
    }

    pub fn image(&self, id: &str) -> Result<Option<Image>> {
        let text: Option<String> =
            self.store.0.query_row("SELECT description FROM images WHERE id=?", [id], |r| r.get(0)).optional()?;
        Ok(text.map(|s| serde_json::from_str(&s)).transpose()?)
    }

    pub fn image_files(&self) -> Result<Vec<String>> {
        let mut query = self.store.0.prepare("SELECT description FROM images")?;
        let mut result = vec![];
        for row in query.query_map([], |r| r.get::<_, String>(0))? {
            result.extend(serde_json::from_str::<Image>(&row?)?.contents()?.into_iter().map(|c| c.hash));
        }
        Ok(result)
    }
}
