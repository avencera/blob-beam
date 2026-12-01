//! Root access for host setup and page-cache drops: as root directly, else passwordless sudo

use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};

use eyre::{Result, WrapErr, bail};

use crate::bench::measure::{ChildEnv, Invocation};

/// A way to run things as root
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Root {
    /// This process is root
    Direct,
    /// `sudo -n` works without a password
    Sudo,
}

impl Root {
    /// How this process can act as root, if at all
    pub fn detect() -> Option<Self> {
        // SAFETY: geteuid has no preconditions
        if unsafe { libc::geteuid() } == 0 {
            return Some(Self::Direct);
        }
        let sudo = Command::new("sudo")
            .args(["-n", "true"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        sudo.is_ok_and(|status| status.success())
            .then_some(Self::Sudo)
    }

    /// `invocation` as root
    pub fn wrap(self, invocation: Invocation) -> Invocation {
        match self {
            Self::Direct => invocation,
            Self::Sudo => invocation.prepend(["sudo", "-n"]),
        }
    }

    /// Runs `program args` as root, failing on a non-zero exit
    pub fn run(self, env: &ChildEnv, program: &str, args: &[&str]) -> Result<String> {
        self.wrap(Invocation::new(program).args(args)).output(env)
    }

    /// Writes `contents` to a root-owned file such as `/proc/sys/vm/drop_caches`
    pub fn write(self, path: &Path, contents: &str) -> Result<()> {
        match self {
            Self::Direct => std::fs::write(path, contents)
                .wrap_err_with(|| format!("writing {}", path.display())),
            Self::Sudo => {
                let mut child = Command::new("sudo")
                    .args(["-n", "tee"])
                    .arg(path)
                    .stdin(Stdio::piped())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .spawn()?;
                child
                    .stdin
                    .take()
                    .expect("piped")
                    .write_all(contents.as_bytes())?;
                if !child.wait()?.success() {
                    bail!("sudo tee {} failed", path.display());
                }
                Ok(())
            }
        }
    }
}

/// Dropping the whole page cache before every run, when root can (a container can have root
/// yet no write access to `drop_caches`, so it is tried once up front)
#[derive(Clone, Copy, Debug)]
pub struct CacheDropper {
    root: Root,
}

const DROP_CACHES: &str = "/proc/sys/vm/drop_caches";

impl CacheDropper {
    pub fn probe(root: Option<Root>) -> Option<Self> {
        let root = root?;
        crate::bench::files::sync_all();
        root.write(Path::new(DROP_CACHES), "3")
            .ok()
            .map(|()| Self { root })
    }

    pub fn drop_caches(self) -> Result<()> {
        crate::bench::files::sync_all();
        self.root.write(Path::new(DROP_CACHES), "3")
    }
}
