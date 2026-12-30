//! Run Podman in the agent's sandbox. Only verified image files cross the socket.
use std::process::{Command, Stdio};

use super::*;
use crate::cluster::images::{Image, local, name};

impl Client {
    pub(super) fn build_image(
        &mut self,
        image: Option<String>,
        target: Option<String>,
        output: Option<String>,
        file: Option<PathBuf>,
        arguments: Vec<String>,
        context: PathBuf,
    ) -> Result<()> {
        ensure!(
            self.0.token.is_empty()
                && std::env::var("PODLY_SANDBOX").as_deref() == Ok("1")
                && Path::new("/run/.containerenv").exists(),
            "run podly cluster build inside podly run --cluster"
        );
        if let Some(label) = &image {
            name(label)?;
        }
        let context = context.canonicalize().context("cannot open the build context")?;
        ensure!(context.is_dir(), "expected a build context directory");
        let tmp = tempfile::tempdir()?;
        let iid = tmp.path().join("id");
        let mut cmd = Command::new("podman");
        // The inner builder's host network is the outer sandbox's network.
        cmd.args(["build", "--isolation=chroot", "--network=host", "--format=oci", "--iidfile"]).arg(&iid);
        if let Some(file) = file {
            let path = context.join(file).canonicalize()?;
            ensure!(path.starts_with(&context) && path.is_file(), "the Containerfile must be inside the build context");
            cmd.arg("--file").arg(path);
        }
        if let Some(stage) = target {
            cmd.arg("--target").arg(stage);
        }
        for arg in arguments {
            ensure!(arg.contains('='), "use --build-arg NAME=VALUE");
            cmd.arg("--build-arg").arg(arg);
        }
        if let Some(ref out) = output {
            let dir = out.strip_prefix("type=local,dest=").context("use --output type=local,dest=DIR")?;
            ensure!(!dir.is_empty() && !dir.contains(','), "expected a local output directory");
            cmd.arg("--output").arg(out);
        }
        let status = cmd.arg(context).stdin(Stdio::null()).stdout(Stdio::from(stderr())).status().context(
            "cannot start rootless Podman in this sandbox. Rebuild the Podly base image and start with --cluster",
        )?;
        ensure!(status.success(), "image build failed");
        let Some(label) = image else { return Ok(()) };
        let reference = fs::read_to_string(iid).context("the builder did not return an image ID")?;
        let id = local(reference.trim().trim_start_matches("sha256:"))?;
        let (image, capture) = Image::export(&id, &tmp.path().join("oci"))?;
        self.send(&mut Upload::new(capture))?;
        let Reply::ImageId(published) = self.ask(&Request::Publish { name: label, image })?.0 else {
            bail!("unexpected answer")
        };
        ensure!(published == id, "the published image has a different ID");
        println!("{id}");
        Ok(())
    }
}
