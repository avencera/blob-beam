//! Single-file throughput benchmarks: blob-beam against the AWS CLI and s5cmd, one object at a
//! time between local disk and a bucket
//!
//! `bench loopback` runs against a local loopback-s3 (spawned, or one already running), and
//! `bench ec2` against a real same-region bucket from an EC2 node with local NVMe. Both run
//! every cell (op × size × tool) `--rounds` times, verify every download byte for byte, and
//! write `results.jsonl`, `summary.md` and `summary.json` to the output directory

mod ec2;
mod files;
mod interrupt;
mod loopback;
mod measure;
mod report;
mod root;
mod s3;
mod session;

use std::fmt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use clap::{Subcommand, ValueEnum};
use eyre::{Result, WrapErr, bail};
use serde::{Deserialize, Serialize};

/// `bench` arguments
#[derive(clap::Args)]
pub struct Args {
    #[command(subcommand)]
    command: BenchCommand,
}

#[derive(Subcommand)]
enum BenchCommand {
    /// Local bench against loopback-s3, with an optional first-byte latency and per-connection
    /// cap modeling a real S3 frontend
    Loopback(Box<loopback::Args>),
    /// EC2 bench against a real bucket (credentials from --env-file or the environment)
    Ec2(Box<ec2::Args>),
}

pub fn run(args: Args) -> Result<()> {
    interrupt::install()?;
    match args.command {
        BenchCommand::Loopback(args) => loopback::run(*args),
        BenchCommand::Ec2(args) => ec2::run(*args),
    }
}

/// Download or upload
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, ValueEnum, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Op {
    Get,
    Put,
}

impl Op {
    pub fn name(self) -> &'static str {
        match self {
            Self::Get => "get",
            Self::Put => "put",
        }
    }
}

/// A client under test
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, ValueEnum, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Tool {
    /// blob-beam with its defaults
    BlobBeam,
    /// blob-beam checking (get) or computing (put) the object's BLAKE3
    #[value(name = "blob-beam-blake3")]
    #[serde(rename = "blob-beam-blake3")]
    BlobBeamBlake3,
    /// blob-beam with `--tuned-args`
    BlobBeamTuned,
    /// `aws s3 cp` with the CRT transfer client
    AwsCrt,
    /// `aws s3 cp` with the classic transfer client (64 requests, 16 MB parts)
    AwsClassic,
    /// `s5cmd cp`
    #[value(name = "s5cmd")]
    #[serde(rename = "s5cmd")]
    S5cmd,
}

impl Tool {
    pub fn name(self) -> &'static str {
        match self {
            Self::BlobBeam => "blob-beam",
            Self::BlobBeamBlake3 => "blob-beam-blake3",
            Self::BlobBeamTuned => "blob-beam-tuned",
            Self::AwsCrt => "aws-crt",
            Self::AwsClassic => "aws-classic",
            Self::S5cmd => "s5cmd",
        }
    }

    pub fn is_blob_beam(self) -> bool {
        matches!(
            self,
            Self::BlobBeam | Self::BlobBeamBlake3 | Self::BlobBeamTuned
        )
    }

    pub fn is_aws_cli(self) -> bool {
        matches!(self, Self::AwsCrt | Self::AwsClassic)
    }
}

impl fmt::Display for Tool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// How an upload is checked after its timed run
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum VerifyPut {
    /// Download the object (untimed) with blob-beam and compare BLAKE3 digests
    Download,
    /// Compare the object's CRC-64/NVME from a checksum-mode HEAD with the source's (loopback-s3
    /// computes it for every upload; real S3 only for uploads that sent one)
    Crc,
    /// Trust the tool's exit status
    Off,
}

/// The workspace root, for building blob-beam and naming its commit
pub fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("xtask lives inside the workspace")
        .to_path_buf()
}

/// Builds blob-beam's release binary (a no-op when it is current) and returns its path
pub fn build_blob_beam() -> Result<PathBuf> {
    #[derive(Deserialize)]
    struct Message {
        reason: String,
        target: Option<Target>,
        executable: Option<PathBuf>,
    }
    #[derive(Deserialize)]
    struct Target {
        name: String,
    }

    eprintln!("bench: building blob-beam (release)");
    let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
    let output = Command::new(cargo)
        .current_dir(workspace_root())
        .args([
            "build",
            "--release",
            "--package",
            "blob-beam",
            "--bin",
            "blob-beam",
            "--message-format",
            "json",
        ])
        .stderr(Stdio::inherit())
        .output()
        .wrap_err("running cargo build")?;
    if !output.status.success() {
        bail!("building blob-beam failed ({})", output.status);
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    stdout
        .lines()
        .filter_map(|line| serde_json::from_str::<Message>(line).ok())
        .filter(|message| message.reason == "compiler-artifact")
        .filter(|message| {
            message
                .target
                .as_ref()
                .is_some_and(|t| t.name == "blob-beam")
        })
        .find_map(|message| message.executable)
        .ok_or_else(|| eyre::eyre!("cargo build reported no blob-beam executable"))
}

/// A run's ID: its UTC start time and pid, like `20261201T154000Z-4242`
pub fn run_id() -> String {
    format!(
        "{}-{}",
        blob_beam::sigv4::AmzDate::now().date_time,
        std::process::id()
    )
}

/// An `--endpoint-url`: an http(s) origin and path with no user, password, query or fragment,
/// so the benches can print it without leaking credentials or a presigned signature
pub fn parse_endpoint(text: &str) -> Result<url::Url> {
    let url = url::Url::parse(text).wrap_err("not a URL")?;
    if !matches!(url.scheme(), "http" | "https") || url.host().is_none() {
        bail!("the endpoint must be an http or https URL with a host");
    }
    if !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        bail!("the endpoint must not carry credentials, a query or a fragment");
    }
    Ok(url)
}

/// Extra arguments as one shell-style string, split on whitespace
pub fn split_args(text: &str) -> Vec<String> {
    text.split_whitespace().map(str::to_string).collect()
}

#[cfg(test)]
mod tests {
    use clap::ValueEnum;

    use super::{Tool, parse_endpoint, split_args};

    #[test]
    fn tool_names_match_their_cli_and_json_spelling() {
        for tool in Tool::value_variants() {
            let value = tool.to_possible_value().expect("visible");
            assert_eq!(value.get_name(), tool.name());
            assert_eq!(
                serde_json::to_value(tool).expect("json"),
                serde_json::Value::String(tool.name().to_string())
            );
        }
        assert_eq!(split_args(" --concurrency 64  --connections 64 ").len(), 4);
    }

    #[test]
    fn endpoints_with_secrets_are_refused_without_echoing_them() {
        let url = parse_endpoint("http://127.0.0.1:9000/").expect("plain endpoint");
        assert_eq!(url.as_str(), "http://127.0.0.1:9000/");
        for bad in [
            "http://user:hunter2@127.0.0.1:9000/",
            "https://s3.example.com/?X-Amz-Signature=hunter2",
            "https://s3.example.com/#hunter2",
            "ftp://s3.example.com/",
        ] {
            let err = parse_endpoint(bad).expect_err(bad);
            assert!(!format!("{err:#}").contains("hunter2"), "{err:#}");
        }
    }
}
