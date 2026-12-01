//! blob-beam's repo tasks, run as `cargo xtask <command>`: the loopback S3 stand-in, the local
//! and EC2 single-file throughput benchmarks, and the library dependency check

mod bench;
mod check_lib_deps;
mod loopback_s3;
mod units;

use clap::{Parser, Subcommand};
use eyre::Result;

#[derive(Parser)]
#[command(name = "cargo xtask", about = "blob-beam repo tasks")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// A fast in-memory S3 stand-in for local throughput benchmarks
    #[command(name = "loopback-s3")]
    LoopbackS3(loopback_s3::Args),
    /// Single-file throughput benchmarks against loopback-s3 or real S3
    Bench(bench::Args),
    /// Fails when clap or color-eyre reach a library-only (`--no-default-features`) build
    CheckLibDeps(check_lib_deps::Args),
}

fn main() -> Result<()> {
    color_eyre::install()?;
    match Cli::parse().command {
        Command::LoopbackS3(args) => loopback_s3::run(args),
        Command::Bench(args) => bench::run(args),
        Command::CheckLibDeps(args) => check_lib_deps::run(&args),
    }
}
