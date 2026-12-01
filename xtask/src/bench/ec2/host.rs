//! Preparing a fresh EC2 node: instance-store NVMe at the scratch directory, and the tools under
//! test when they are missing

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use eyre::{Result, WrapErr, bail};

use crate::bench::Tool;
use crate::bench::measure::{ChildEnv, Invocation};
use crate::bench::root::Root;

const S5CMD_VERSION: &str = "2.3.0";

fn say(message: &str) {
    eprintln!("ec2: {message}");
}

fn quiet_success(program: &str, args: &[&str]) -> bool {
    Command::new(program)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|status| status.success())
}

/// Mounts unused instance-store NVMe at `scratch` (RAID0 across several devices) unless
/// something is mounted there already; with `format` off, uses `scratch` on whatever disk holds it
pub fn setup_scratch(
    scratch: &Path,
    format: bool,
    root: Option<Root>,
    env: &ChildEnv,
) -> Result<()> {
    let scratch_str = scratch.to_string_lossy();
    if quiet_success("mountpoint", &["-q", &scratch_str]) {
        let source = Invocation::new("findmnt")
            .args(["-no", "SOURCE,FSTYPE"])
            .arg(scratch)
            .output(env)
            .unwrap_or_default();
        say(&format!(
            "{} is already mounted ({})",
            scratch.display(),
            source.split_whitespace().collect::<Vec<_>>().join(" ")
        ));
        return Ok(());
    }
    if !format {
        say(&format!(
            "{} is not a mount point and --setup-nvme is off; using it on its current disk",
            scratch.display()
        ));
        std::fs::create_dir_all(scratch)?;
        return Ok(());
    }
    let Some(root) = root else {
        bail!(
            "formatting instance-store NVMe needs root or passwordless sudo (or --setup-nvme false)"
        );
    };
    let devices = instance_store_devices(root, env)?;
    if devices.is_empty() {
        bail!(
            "no unused instance-store NVMe devices; mount one at {} first",
            scratch.display()
        );
    }
    let device_args: Vec<&str> = devices.iter().map(String::as_str).collect();
    let target = if devices.len() > 1 {
        if !quiet_success("sh", &["-c", "command -v mdadm"]) {
            root.run(env, "apt-get", &["update", "-qq"])?;
            root.run(env, "apt-get", &["install", "-y", "-qq", "mdadm"])?;
        }
        let target = "/dev/md/blob-beam-scratch";
        let count = format!("--raid-devices={}", devices.len());
        let mut args = vec!["--create", target, "--run", "--level=0", &count];
        args.extend(&device_args);
        root.run(env, "mdadm", &args)?;
        target.to_string()
    } else {
        devices[0].clone()
    };
    if !quiet_success("sh", &["-c", "command -v mkfs.xfs"]) {
        root.run(env, "apt-get", &["update", "-qq"])?;
        root.run(env, "apt-get", &["install", "-y", "-qq", "xfsprogs"])?;
    }
    say(&format!(
        "formatting {} as xfs on {}",
        devices.join(" "),
        scratch.display()
    ));
    // no -f: mkfs refuses a device that turns out to hold a filesystem after all
    root.run(env, "mkfs.xfs", &["-q", &target])?;
    root.run(env, "mkdir", &["-p", &scratch_str])?;
    root.run(env, "mount", &["-o", "noatime", &target, &scratch_str])?;
    // SAFETY: getuid and getgid have no preconditions
    let owner = format!("{}:{}", unsafe { libc::getuid() }, unsafe {
        libc::getgid()
    });
    root.run(env, "chown", &[&owner, &scratch_str])?;
    Ok(())
}

/// Instance-store NVMe namespaces with no partitions, nothing mounted and no filesystem, RAID or
/// partition-table signature: never the EBS root volume, never a device holding data
fn instance_store_devices(root: Root, env: &ChildEnv) -> Result<Vec<String>> {
    let mut devices = Vec::new();
    for entry in std::fs::read_dir("/sys/block")? {
        let name = entry?.file_name().to_string_lossy().into_owned();
        if !(name.starts_with("nvme") && name.ends_with("n1")) {
            continue;
        }
        let model =
            std::fs::read_to_string(format!("/sys/block/{name}/device/model")).unwrap_or_default();
        if !model.contains("Instance Storage") && !model.contains("Nitro SSD") {
            continue;
        }
        let device = format!("/dev/{name}");
        let listing = Invocation::new("lsblk")
            .args(["-no", "TYPE,MOUNTPOINT", &device])
            .output(env)?;
        let rows: Vec<&str> = listing
            .lines()
            .filter(|row| !row.trim().is_empty())
            .collect();
        let unused = rows.len() == 1 && rows[0].split_whitespace().count() == 1;
        // wipefs lists every signature it finds; a device it cannot read counts as in use
        let blank = unused
            && root
                .run(env, "wipefs", &["--no-act", "--noheadings", &device])
                .is_ok_and(|signatures| signatures.trim().is_empty());
        if blank {
            devices.push(device);
        }
    }
    devices.sort();
    Ok(devices)
}

/// Installs the AWS CLI v2 and s5cmd when a requested tool needs them, returning the `PATH`
/// children should use (with `~/.local/bin` prepended when something was installed there)
pub fn install_tools(
    tools: &[Tool],
    root: Option<Root>,
    env: &ChildEnv,
) -> Result<Option<OsString>> {
    let home = PathBuf::from(
        env.get("HOME")
            .ok_or_else(|| eyre::eyre!("HOME is not set"))?,
    );
    let local_bin = home.join(".local/bin");
    let mut path_env = env.clone();
    let path = prepend_path(&local_bin, env.get("PATH"))?;
    path_env.set("PATH", path.clone());
    let mut installed = false;
    let tmp = home.join(format!(
        ".cache/blob-beam-bench-install-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&tmp)?;
    let arch = std::env::consts::ARCH;

    let needs = |program: &str| path_env.find_program(program).is_none();
    if (needs("curl") || needs("unzip"))
        && let Some(root) = root
    {
        root.run(env, "apt-get", &["update", "-qq"])?;
        root.run(env, "apt-get", &["install", "-y", "-qq", "unzip", "curl"])?;
    }

    let aws_v2 = Invocation::new("aws")
        .arg("--version")
        .output(&path_env)
        .is_ok_and(|version| version.contains("aws-cli/2"));
    if tools.iter().any(|tool| tool.is_aws_cli()) && !aws_v2 {
        say("installing the AWS CLI v2");
        let zip = tmp.join("awscli.zip");
        Invocation::new("curl")
            .args([
                "-fsSL",
                &format!("https://awscli.amazonaws.com/awscli-exe-linux-{arch}.zip"),
                "-o",
            ])
            .arg(&zip)
            .output(env)?;
        Invocation::new("unzip")
            .arg("-q")
            .arg(&zip)
            .arg("-d")
            .arg(&tmp)
            .output(env)?;
        let installer = tmp.join("aws/install");
        match root {
            Some(root) => {
                root.wrap(Invocation::new(&installer).arg("--update"))
                    .output(env)?;
            }
            None => {
                Invocation::new(&installer)
                    .arg("-i")
                    .arg(home.join(".local/aws-cli"))
                    .arg("-b")
                    .arg(&local_bin)
                    .arg("--update")
                    .output(env)?;
                installed = true;
            }
        }
    }

    if tools.contains(&Tool::S5cmd) && needs("s5cmd") {
        say("installing s5cmd");
        let s5arch = if arch == "aarch64" { "arm64" } else { "64bit" };
        let tarball = tmp.join("s5cmd.tar.gz");
        Invocation::new("curl")
            .args([
                "-fsSL",
                &format!(
                    "https://github.com/peak/s5cmd/releases/download/v{S5CMD_VERSION}/s5cmd_{S5CMD_VERSION}_Linux-{s5arch}.tar.gz"
                ),
                "-o",
            ])
            .arg(&tarball)
            .output(env)?;
        Invocation::new("tar")
            .arg("-xzf")
            .arg(&tarball)
            .arg("-C")
            .arg(&tmp)
            .arg("s5cmd")
            .output(env)?;
        std::fs::create_dir_all(&local_bin)?;
        Invocation::new("install")
            .args(["-m", "755"])
            .arg(tmp.join("s5cmd"))
            .arg(local_bin.join("s5cmd"))
            .output(env)?;
        installed = true;
    }
    let _ = std::fs::remove_dir_all(&tmp);
    Ok((installed || local_bin.is_dir()).then_some(path))
}

fn prepend_path(dir: &Path, path: Option<OsString>) -> Result<OsString> {
    let mut dirs = vec![dir.to_path_buf()];
    if let Some(path) = path {
        dirs.extend(std::env::split_paths(&path).filter(|existing| existing != dir));
    }
    std::env::join_paths(dirs).wrap_err("building PATH")
}

/// Lines describing the machine, for the report header
pub fn describe(scratch: &Path, env: &ChildEnv) -> Vec<String> {
    let instance = instance_type().unwrap_or_else(|| "unknown".to_string());
    let cpus = std::thread::available_parallelism().map_or(0, std::num::NonZero::get);
    let mem_gib = std::fs::read_to_string("/proc/meminfo")
        .ok()
        .and_then(|text| {
            text.lines()
                .find_map(|line| line.strip_prefix("MemTotal:"))
                .and_then(|rest| rest.split_whitespace().next()?.parse::<u64>().ok())
        })
        .map_or_else(
            || "?".to_string(),
            |kib| format!("{:.0}", kib as f64 / 1_048_576.0),
        );
    let kernel = std::fs::read_to_string("/proc/sys/kernel/osrelease")
        .map(|text| text.trim().to_string())
        .unwrap_or_else(|_| "unknown".to_string());
    let scratch_fs = Invocation::new("findmnt")
        .args(["-no", "SOURCE,FSTYPE", "--target"])
        .arg(scratch)
        .output(env)
        .map(|text| text.split_whitespace().collect::<Vec<_>>().join(" "))
        .unwrap_or_else(|_| "unknown".to_string());
    vec![
        format!("instance: {instance}, {cpus} vCPUs, {mem_gib} GiB"),
        format!(
            "kernel: {kernel}; scratch: {} ({scratch_fs})",
            scratch.display()
        ),
    ]
}

/// The instance type from IMDSv2, when this is EC2
fn instance_type() -> Option<String> {
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()
        .ok()?;
    let token = client
        .put("http://169.254.169.254/latest/api/token")
        .header("X-aws-ec2-metadata-token-ttl-seconds", "60")
        .send()
        .ok()?
        .error_for_status()
        .ok()?
        .text()
        .ok()?;
    client
        .get("http://169.254.169.254/latest/meta-data/instance-type")
        .header("X-aws-ec2-metadata-token", token)
        .send()
        .ok()?
        .error_for_status()
        .ok()?
        .text()
        .ok()
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::prepend_path;

    #[test]
    fn prepends_a_directory_once() {
        let path = prepend_path(
            Path::new("/home/u/.local/bin"),
            Some("/usr/bin:/home/u/.local/bin:/bin".into()),
        )
        .expect("joins");
        assert_eq!(path, "/home/u/.local/bin:/usr/bin:/bin");
    }
}
