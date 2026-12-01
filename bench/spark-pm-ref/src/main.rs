//! `spark-pm-ref`: stages a directory with spark-pm's `put_tree` exactly as `pack aws-run`
//! stages a release (`pack/aws_run.rs`): one `S3Store` with 48 part bodies in flight (128 MiB
//! parts, 8 per object, the default `S3Config` otherwise), 32 files at once, 24 GiB split
//! objects uploaded one after another, and an 8-thread Tokio runtime
//!
//! The target comes from `RELEASE_STAGE_*` and `RELEASE_AWS_*`, as for `aws-run`; objects go
//! to `<prefix><run>/<name>/<relative path>`

use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::time::Instant;

use clap::Parser;
use eyre::Result;
use spark_pm::pack::stage::{PartBytes, Release, S3Config, S3Store, StageEnv, StageName, put_tree};

#[derive(Parser)]
struct Args {
    /// The tree to stage
    #[arg(long)]
    dir: PathBuf,
    /// The name its files stage under
    #[arg(long)]
    name: String,
    /// Part bodies in flight across the store (`aws-run`: 48)
    #[arg(long, default_value_t = NonZeroUsize::new(48).expect("non-zero"))]
    bodies: NonZeroUsize,
    /// Files staged at once (`aws-run --stage-concurrency`: 32)
    #[arg(long, default_value_t = NonZeroUsize::new(32).expect("non-zero"))]
    files: NonZeroUsize,
    /// Tokio worker threads (`aws-run`: 8)
    #[arg(long, default_value_t = 8)]
    worker_threads: usize,
    /// The split size in bytes (24 GiB; smaller only for dry runs)
    #[arg(long, default_value_t = PartBytes::default().get())]
    part_bytes: u64,
    /// Another endpoint, bucket included (`http://127.0.0.1:9000/<bucket>` for a local MinIO)
    #[arg(long)]
    endpoint: Option<String>,
}

fn main() -> Result<()> {
    let args = Args::parse();
    // spark-pm's parsers fail with eyre reports, which clap cannot take
    let name: StageName = args.name.parse()?;
    let part_bytes = PartBytes::try_from(args.part_bytes)?;
    let config = S3Config {
        max_bodies_in_flight: args.bodies,
        ..S3Config::default()
    };
    let env = StageEnv::<Release>::from_process_env()?;
    let store = match &args.endpoint {
        Some(endpoint) => S3Store::with_endpoint(env, endpoint, config.clone())?,
        None => S3Store::new(env, config.clone())?,
    };
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(args.worker_threads)
        .enable_all()
        .build()?;
    let started = Instant::now();
    let staged = rt.block_on(put_tree(
        &store,
        &args.dir,
        &name,
        part_bytes,
        args.files,
    ))?;
    let wall_secs = started.elapsed().as_secs_f64();
    let bytes: u64 = staged.iter().map(|file| file.size).sum();
    println!(
        "{}",
        serde_json::json!({
            "tool": "spark-pm put_tree",
            "files": staged.len(),
            "total_bytes": bytes,
            "wall_secs": wall_secs,
            "gib_per_sec": bytes as f64 / (1u64 << 30) as f64 / wall_secs,
            "settings": {
                "max_bodies_in_flight": config.max_bodies_in_flight,
                "part_size": config.part_size,
                "part_concurrency": config.part_concurrency,
                "multipart_threshold": config.multipart_threshold,
                "max_retries": config.retry.max_retries,
                "files_at_once": args.files,
                "worker_threads": args.worker_threads,
                "split_bytes": part_bytes.get(),
            },
        })
    );
    Ok(())
}
