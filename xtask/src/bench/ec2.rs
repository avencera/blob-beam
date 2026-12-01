//! `bench ec2`: blob-beam against the AWS CLI (CRT and classic transfer clients) and s5cmd on an
//! EC2 node with local NVMe, uploading and downloading one object at a time between local disk
//! and a same-region bucket
//!
//! Every object a run uploads lives under `s3://$STAGE_BUCKET/$STAGE_PREFIX/blob-beam-bench/<run
//! id>/` and is deleted when the run ends, on success, error or SIGINT/SIGTERM. Gets also report
//! the time to fsync the downloaded file afterwards: blob-beam syncs before it finishes, the
//! others leave dirty pages behind, so the time including that sync is the fair comparison

mod env_file;
mod host;

use std::path::PathBuf;

use clap::ArgAction;
use eyre::{Result, bail};
use url::Url;

use crate::bench::files::SourceBytes;
use crate::bench::loopback::installed_tools;
use crate::bench::measure::{ChildEnv, Invocation};
use crate::bench::report::{Report, RunId};
use crate::bench::root::{CacheDropper, Root};
use crate::bench::s3::S3Store;
use crate::bench::session::{GetObjects, Plan, Profiling, Session, Setup, ToolArgs};
use crate::bench::{Op, Tool, VerifyPut, build_blob_beam, run_id, split_args, workspace_root};
use crate::units::ByteSize;

use self::env_file::Target;

/// `bench ec2` options
#[derive(clap::Args)]
pub struct Args {
    /// A dotenv file with AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN,
    /// AWS_REGION, STAGE_BUCKET and STAGE_PREFIX (the environment fills in what it lacks)
    #[arg(long, env = "ENV_FILE")]
    env_file: Option<PathBuf>,
    /// Object sizes
    #[arg(long, value_delimiter = ',', default_value = "100MiB,1GiB,10GiB")]
    sizes: Vec<ByteSize>,
    /// Operations, in run order
    #[arg(long, value_delimiter = ',', default_value = "put,get")]
    ops: Vec<Op>,
    /// Tools to compare
    #[arg(
        long,
        value_delimiter = ',',
        default_value = "blob-beam,blob-beam-blake3,aws-crt,s5cmd"
    )]
    tools: Vec<Tool>,
    /// Runs per cell; the median is reported
    #[arg(long, default_value_t = 3, value_parser = clap::value_parser!(u32).range(1..))]
    rounds: u32,
    /// Local NVMe directory for sources, downloads and results
    #[arg(long, default_value = "/scratch")]
    scratch: PathBuf,
    /// Format and mount unused instance-store NVMe at --scratch when nothing is mounted there
    #[arg(long, action = ArgAction::Set, default_value_t = true)]
    setup_nvme: bool,
    /// Install missing tools (AWS CLI v2, s5cmd)
    #[arg(long, action = ArgAction::Set, default_value_t = true)]
    install: bool,
    /// A prebuilt blob-beam binary; otherwise blob-beam is built in release mode
    #[arg(long)]
    bb: Option<PathBuf>,
    /// Extra blob-beam arguments for every run
    #[arg(long, allow_hyphen_values = true, default_value = "")]
    bb_args: String,
    /// blob-beam-tuned's arguments
    #[arg(
        long,
        allow_hyphen_values = true,
        default_value = "--concurrency 64 --connections 64"
    )]
    tuned_args: String,
    /// The AWS CLI CRT client's target_bandwidth, e.g. 50Gb/s [default: detected by the CLI]
    #[arg(long)]
    target_bandwidth: Option<String>,
    /// Extra `s5cmd cp` arguments
    #[arg(long, allow_hyphen_values = true, default_value = "")]
    s5_args: String,
    /// How uploads are checked (untimed)
    #[arg(long, value_enum, default_value_t = VerifyPut::Download)]
    verify_put: VerifyPut,
    /// Where results go [default: <scratch>/blob-beam-bench-results/<run id>]
    #[arg(long)]
    out_dir: Option<PathBuf>,
    /// An S3-compatible endpoint instead of AWS (smoke tests against `cargo xtask loopback-s3`)
    #[arg(long, value_parser = crate::bench::parse_endpoint)]
    endpoint_url: Option<Url>,
    /// Download loopback-s3's synthetic objects instead of objects this run uploads (smoke
    /// tests only)
    #[arg(long)]
    synthetic_get: bool,
    /// Print the plan and exit without touching S3
    #[arg(long)]
    dry_run: bool,
}

pub fn run(args: Args) -> Result<()> {
    let target = Target::load(args.env_file.as_deref(), &|name| std::env::var(name).ok())?;
    let run = run_id();
    let prefix = target.run_prefix(&run);
    let plan = Plan {
        sizes: args.sizes.clone(),
        ops: args.ops.clone(),
        tools: args.tools.clone(),
        rounds: args.rounds,
    };
    let describe_plan = format!(
        "s3://{}/{prefix}/ in {}{}, sizes [{}], ops [{}], tools [{}], {} rounds, scratch {}",
        target.bucket,
        target.region,
        args.endpoint_url
            .as_ref()
            .map(|url| format!(" (endpoint {url})"))
            .unwrap_or_default(),
        plan.sizes
            .iter()
            .map(|size| size.label())
            .collect::<Vec<_>>()
            .join(", "),
        plan.ops
            .iter()
            .map(|op| op.name())
            .collect::<Vec<_>>()
            .join(", "),
        plan.tools
            .iter()
            .map(|tool| tool.name())
            .collect::<Vec<_>>()
            .join(", "),
        plan.rounds,
        args.scratch.display(),
    );
    if args.dry_run {
        eprintln!("ec2: dry run: {describe_plan}");
        return Ok(());
    }

    let mut env = ChildEnv::default();
    env.set(
        "AWS_ACCESS_KEY_ID",
        target.credentials.access_key_id.clone(),
    );
    env.set(
        "AWS_SECRET_ACCESS_KEY",
        target.credentials.secret_access_key.expose(),
    );
    match &target.credentials.session_token {
        Some(token) => env.set("AWS_SESSION_TOKEN", token.expose()),
        None => env.remove("AWS_SESSION_TOKEN"),
    }
    env.set("AWS_REGION", target.region.as_str());
    env.set("AWS_DEFAULT_REGION", target.region.as_str());
    for name in ["AWS_PROFILE", "AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_S3"] {
        env.remove(name);
    }

    let root = Root::detect();
    if args.install
        && let Some(path) = host::install_tools(&plan.tools, root, &env)?
    {
        env.set("PATH", path);
    }
    let tools = installed_tools(&plan.tools, &env);
    if tools.len() != plan.tools.len() {
        bail!(
            "some requested tools are missing (run with --install true or drop them from --tools)"
        );
    }
    host::setup_scratch(&args.scratch, args.setup_nvme, root, &env)?;
    let out_dir = args
        .out_dir
        .clone()
        .unwrap_or_else(|| args.scratch.join("blob-beam-bench-results").join(&run));
    let work = args.scratch.join(format!("blob-beam-bench-work-{run}"));
    let bb = match &args.bb {
        Some(bb) => bb.clone(),
        None => build_blob_beam()?,
    };
    let cache = CacheDropper::probe(root);

    let mut header = host::describe(&args.scratch, &env);
    header.push(format!("target: {describe_plan}"));
    header.push(format!(
        "blob-beam: {} ({}); aws: {}; s5cmd: {}",
        version(&env, Invocation::new(&bb).arg("--version")),
        version(
            &env,
            Invocation::new("git")
                .arg("-C")
                .arg(workspace_root())
                .args(["rev-parse", "--short", "HEAD"])
        ),
        version(&env, Invocation::new("aws").arg("--version"))
            .split_whitespace()
            .next()
            .unwrap_or("none"),
        version(&env, Invocation::new("s5cmd").arg("version")),
    ));
    header.push(format!(
        "page cache: {}",
        if cache.is_some() {
            "dropped before every run"
        } else {
            "not droppable (no root, or a container); sources evicted per file"
        }
    ));
    let report = Report::create(
        &out_dir,
        &format!("blob-beam single-file S3 benchmark {run}"),
        header,
    )?;

    let store = S3Store::new(
        args.endpoint_url.as_ref(),
        target.region.as_str(),
        target.bucket.clone(),
        target.credentials.clone(),
    )?;
    let synthetic = args.synthetic_get;
    let setup = Setup {
        id: RunId {
            run: run.clone(),
            label: None,
            server: None,
        },
        bb,
        store,
        env,
        source_dir: work.clone(),
        work,
        source_bytes: if synthetic {
            SourceBytes::Synthetic
        } else {
            SourceBytes::Random
        },
        prefix,
        get_objects: if synthetic {
            GetObjects::Synthetic
        } else {
            GetObjects::Seeded
        },
        tool_args: ToolArgs {
            bb: split_args(&args.bb_args),
            bb_get: Vec::new(),
            bb_put: Vec::new(),
            bb_tuned: split_args(&args.tuned_args),
            s5: split_args(&args.s5_args),
            target_bandwidth: args.target_bandwidth.clone(),
        },
        verify_put: args.verify_put,
        cache,
        profiling: Profiling::default(),
    };
    let mut session = Session::new(setup, report, &plan)?;
    session.run(&plan)?;
    let table = session.report().finish(&plan.cells(), plan.rounds)?;
    println!("\n{table}");
    let failures = session.report().failures();
    let dir = session.report().dir().to_path_buf();
    drop(session);
    eprintln!("ec2: results in {}", dir.display());
    if failures > 0 {
        bail!("{failures} runs failed");
    }
    Ok(())
}

/// The first line a version command prints, or `none`
fn version(env: &ChildEnv, invocation: Invocation) -> String {
    invocation
        .output(env)
        .ok()
        .and_then(|text| text.lines().next().map(str::to_string))
        .filter(|line| !line.is_empty())
        .unwrap_or_else(|| "none".to_string())
}
