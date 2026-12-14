//! `s3-bench`: the S3 and Cloud Storage upload and download benchmark driver, run by `bench/s3-job.sh`
//!
//! - `gen` writes the benchmark input tree and its manifest
//! - `link` hard-links one set of the tree's files (the large files) into another directory
//! - `upload` stages the tree through one `Uploader::upload_plan` in the staged layout
//! - `download` fetches a staged prefix into a fresh directory as `get`, `sync` or `pull-stage`
//!   would
//! - `check-download` compares a downloaded directory with the manifest
//! - `keys` prints the staged keys of one set of the tree's files, for the other tools
//! - `netsample` runs any uploader or downloader and samples its TCP connections
//! - `verify` lists a run's prefix and HEADs its objects against the manifest
//! - `steady` reads a run's steady phase and whether it saturated the NIC or its connections
//! - `delete` empties a prefix
//! - `drop-cache` evicts a tree from the page cache
//!
//! Build with `cargo build --release --example s3-bench`; see `bench/README.md`

mod download;
mod evidence;
mod netsample;
mod remote;
mod stats;
mod tree;
mod upload;

use std::path::PathBuf;

use blob_beam::cache::drop_page_cache;
use blob_beam::upload::walk_tree;
use clap::{Parser, Subcommand};
use eyre::{Result, bail, ensure};
use serde::Serialize;

#[derive(Parser)]
#[command(
    name = "s3-bench",
    about = "blob-beam's S3 and Cloud Storage upload and download benchmark driver"
)]
struct Cli {
    #[command(subcommand)]
    command: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Measure in-memory CRC32C and BLAKE3 throughput across available workers
    HashRate,
    /// Write the benchmark input tree and its manifest
    Gen(tree::GenArgs),
    /// Hard-link one set of the tree's files into another directory
    Link(tree::LinkArgs),
    /// Upload a tree in the staged layout through one upload plan
    Upload(upload::UploadArgs),
    /// Download a staged prefix into a fresh directory
    Download(download::DownloadArgs),
    /// Check a downloaded directory against the manifest
    CheckDownload(download::CheckArgs),
    /// Print the staged keys of one set of the tree's files
    Keys(download::KeysArgs),
    /// Run a command while sampling its TCP connections
    Netsample(netsample::NetArgs),
    /// Check a run's objects against the manifest
    Verify(remote::VerifyArgs),
    /// Summarize a run's steady phase and decide whether it saturated
    Steady(stats::SteadyArgs),
    /// Delete every object under a prefix
    Delete(remote::DeleteArgs),
    /// Drop every file under a directory from the page cache
    DropCache {
        /// The directory
        dir: PathBuf,
    },
}

fn print_json(value: &impl Serialize) -> Result<()> {
    println!("{}", serde_json::to_string(value)?);
    Ok(())
}

fn runtime() -> Result<tokio::runtime::Runtime> {
    Ok(tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?)
}

fn main() -> Result<()> {
    color_eyre::install()?;
    match Cli::parse().command {
        Cmd::HashRate => print_json(&tree::hash_rate()?)?,
        Cmd::Gen(args) => {
            let manifest = tree::generate(&args)?;
            println!(
                "{}",
                serde_json::json!({
                    "files": manifest.files.len(),
                    "objects": manifest.objects.len(),
                    "total_bytes": manifest.total_bytes,
                    "split_bytes": manifest.split_bytes,
                    "seed": manifest.seed,
                })
            );
        }
        Cmd::Link(args) => print_json(&tree::link(&args)?)?,
        Cmd::Upload(args) => {
            let result = runtime()?.block_on(upload::upload(&args))?;
            print_json(&result)?;
        }
        Cmd::Download(args) => {
            let result = runtime()?.block_on(download::download(&args))?;
            // the timeline is in the result file; stdout gets the summary only
            let mut summary = serde_json::to_value(&result)?;
            if let Some(object) = summary.as_object_mut() {
                object.remove("timeline");
            }
            print_json(&summary)?;
        }
        Cmd::CheckDownload(args) => {
            let report = download::check(&args)?;
            if let Some(out) = &args.out {
                std::fs::write(out, serde_json::to_vec(&report)?)?;
            }
            print_json(&report)?;
            if !report.ok {
                bail!("{} failed the check", report.dir);
            }
        }
        Cmd::Keys(args) => print!("{}", download::keys(&args)?),
        Cmd::Netsample(args) => {
            let result = netsample::run(&args)?;
            std::fs::write(&args.out, serde_json::to_vec(&result)?)?;
            if result.exit_code != Some(0) {
                bail!("{:?} exited with {:?}", args.command, result.exit_code);
            }
        }
        Cmd::Verify(args) => {
            let report = runtime()?.block_on(remote::verify(&args))?;
            if let Some(out) = &args.out {
                std::fs::write(out, serde_json::to_vec(&report)?)?;
            }
            print_json(&report)?;
            if !report.ok {
                bail!("{} failed verification", report.prefix);
            }
        }
        Cmd::Steady(args) => print_json(&stats::steady_of(&args)?)?,
        Cmd::Delete(args) => {
            let report = runtime()?.block_on(remote::delete(&args))?;
            print_json(&report)?;
            if report.remaining > 0 {
                bail!(
                    "{} objects remain under {}",
                    report.remaining,
                    report.prefix
                );
            }
        }
        Cmd::DropCache { dir } => {
            // elsewhere `drop_page_cache` does nothing, and a warm cache would pass for cold
            ensure!(
                cfg!(target_os = "linux"),
                "drop-cache evicts pages only on Linux"
            );
            let files = walk_tree(&dir)?;
            for file in &files {
                let handle = std::fs::File::open(&file.path)?;
                // dirty pages are not dropped, so write them out first
                handle.sync_all()?;
                drop_page_cache(&handle, 0, 0);
            }
            eprintln!("drop-cache: {} files under {}", files.len(), dir.display());
        }
    }
    Ok(())
}
