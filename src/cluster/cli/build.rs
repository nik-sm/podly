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
            "run `podly cluster build` in a sandbox started with `podly run --cluster`"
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
        let destination = if let Some(ref out) = output {
            let dir = out.strip_prefix("type=local,dest=").context("use --output type=local,dest=DIR")?;
            ensure!(!dir.is_empty() && !dir.contains(','), "expected a local output directory");
            cmd.arg("--output").arg(out);
            Some(dir)
        } else {
            None
        };
        let status = cmd.arg(context).stdin(Stdio::null()).stdout(Stdio::from(stderr())).status().context(
            "cannot start rootless Podman in the sandbox. On the host, run `podly build`, `podly stop`, then `podly run --cluster`",
        )?;
        ensure!(status.success(), "image build failed");
        if let Some(dir) = destination {
            notice(format_args!("exported to {dir}"));
        }
        let Some(label) = image else { return Ok(()) };
        let reference = fs::read_to_string(iid).context("the builder did not return an image ID")?;
        let id = local(reference.trim().trim_start_matches("sha256:"))?;
        let (image, capture) = Image::export(&id, &tmp.path().join("oci"))?;
        self.send(&mut Upload::new(capture))?;
        self.publish(label, image, &id)?;
        println!("{id}");
        Ok(())
    }

    fn publish(&mut self, name: String, image: Image, id: &str) -> Result<()> {
        let request = Request::Publish { name, image };
        match ask(&mut self.0, &request, &[]) {
            Err(e) if e.is::<crate::cluster::link::Unanswered>() => {
                bail!("{e:#}. The server may have published image {id}. Check the image ID before submitting by name.");
            }
            Err(e) => Err(e),
            Ok((Reply::Refused(why), _)) => bail!("{why}"),
            Ok((Reply::ImageId(published), _)) => {
                ensure!(published == id, "the published image has a different ID");
                Ok(())
            }
            _ => bail!("unexpected server response to image publication"),
        }
    }
}

#[test]
fn a_lost_publication_reply_names_the_image_and_reports_uncertainty() -> Result<()> {
    use crate::cluster::link::Caller;
    let dir = tempfile::tempdir()?;
    let socket = dir.path().join("socket");
    let listener = std::os::unix::net::UnixListener::bind(&socket)?;
    let mut client = Client(Membership {
        addresses: format!("unix:{}", socket.display()),
        server: String::new(),
        token: String::new(),
    });
    let server = thread::spawn(move || -> Result<()> {
        let mut caller = Caller::local(listener.accept()?.0)?;
        assert!(matches!(caller.request::<Request>(true)?.0, Request::Publish { .. }));
        Ok(())
    });
    let id = format!("sha256:{}", "1".repeat(64));
    let image = serde_json::from_str(&format!(
        r#"{{
        "schemaVersion":2, "mediaType":"application/vnd.oci.image.manifest.v1+json",
        "config":{{"mediaType":"application/vnd.oci.image.config.v1+json","size":4,"digest":"{id}"}}, "layers":[]
    }}"#
    ))?;
    let error = client.publish("game".into(), image, &id).unwrap_err().to_string();
    server.join().unwrap()?;
    assert!(error.contains(&id) && error.contains("may have published"), "{error}");
    Ok(())
}
