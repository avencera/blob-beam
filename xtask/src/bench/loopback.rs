//! `bench loopback`: blob-beam (and s5cmd or the AWS CLI, when installed) against loopback-s3,
//! reading and writing files on the local disk under test
//!
//! Gets download loopback-s3's synthetic objects; puts upload a matching synthetic source and
//! are checked against its CRC-64/NVME. With `perf` installed every run also counts retired
//! instructions, which do not move when other work shares the CPU

use std::fs::File;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use blob_beam::sigv4::{AwsCredentials, Secret};
use clap::ValueEnum;
use eyre::{Result, WrapErr, bail};
use url::Url;

use crate::bench::files::SourceBytes;
use crate::bench::measure::ChildEnv;
use crate::bench::report::{Report, RunId, ServerModel};
use crate::bench::s3::S3Store;
use crate::bench::session::{GetObjects, Plan, Profiling, Session, Setup, ToolArgs};
use crate::bench::{Op, Tool, VerifyPut, build_blob_beam, interrupt, run_id, split_args};
use crate::units::ByteSize;

/// loopback-s3 accepts any bucket; this one is what the keys say
const BUCKET: &str = "bench";

/// `bench loopback` options
#[derive(clap::Args)]
pub struct Args {
    /// Object sizes, e.g. 100MiB,1GiB
    #[arg(long, value_delimiter = ',', default_value = "100MiB,1GiB")]
    sizes: Vec<ByteSize>,
    /// Operations, in run order
    #[arg(long, value_delimiter = ',', default_value = "get,put")]
    ops: Vec<Op>,
    /// Tools; ones that are not installed are skipped with a warning
    #[arg(long, value_delimiter = ',', default_value = "blob-beam,s5cmd")]
    tools: Vec<Tool>,
    /// Runs per cell; the median is reported
    #[arg(long, default_value_t = 3, value_parser = clap::value_parser!(u32).range(1..))]
    rounds: u32,
    /// First-byte latency loopback-s3 adds per request, in milliseconds
    #[arg(long, default_value_t = 0)]
    ttfb_ms: u64,
    /// loopback-s3's bandwidth cap per connection in MB/s, 0 for none
    #[arg(long, default_value_t = 0)]
    conn_mbps: u64,
    /// Use a loopback-s3 that is already running instead of starting one (its --ttfb-ms and
    /// --conn-mbps are then only recorded)
    #[arg(long, value_parser = crate::bench::parse_endpoint)]
    endpoint_url: Option<Url>,
    /// A prebuilt blob-beam binary; otherwise blob-beam is built in release mode
    #[arg(long)]
    bb: Option<PathBuf>,
    /// Extra blob-beam arguments for every get and put
    #[arg(long, allow_hyphen_values = true, default_value = "")]
    bb_args: String,
    /// Extra blob-beam get arguments
    #[arg(long, allow_hyphen_values = true, default_value = "")]
    bb_get_args: String,
    /// Extra blob-beam put arguments (puts always add `--provider aws`, so they send CRCs)
    #[arg(long, allow_hyphen_values = true, default_value = "")]
    bb_put_args: String,
    /// blob-beam-tuned's arguments
    #[arg(
        long,
        allow_hyphen_values = true,
        default_value = "--concurrency 64 --connections 64"
    )]
    tuned_args: String,
    /// Extra `s5cmd cp` arguments
    #[arg(long, allow_hyphen_values = true, default_value = "")]
    s5_args: String,
    /// Scratch directory on the disk under test; synthetic sources are kept here between runs
    #[arg(long, default_value = "target/bench-data")]
    data_dir: PathBuf,
    /// Where results go [default: <data-dir>/results/<run id>]
    #[arg(long)]
    out_dir: Option<PathBuf>,
    /// A tag stored with every result
    #[arg(long, default_value = "local")]
    label: String,
    /// What wraps each run in perf
    #[arg(long, value_enum, default_value_t = PerfMode::Auto)]
    perf: PerfMode,
    /// How uploads are checked
    #[arg(long, value_enum, default_value_t = VerifyPut::Crc)]
    verify_put: VerifyPut,
}

/// `--perf`
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum PerfMode {
    /// `stat` when perf is installed, else `off`
    Auto,
    Off,
    /// Count retired user and kernel instructions
    Stat,
    /// `perf record -g` the first round of every blob-beam cell (one profile per cell in the
    /// output directory), counting instructions in the other rounds
    Record,
}

pub fn run(args: Args) -> Result<()> {
    let run = run_id();
    std::fs::create_dir_all(&args.data_dir)?;
    let data_dir = args.data_dir.canonicalize()?;
    let out_dir = args
        .out_dir
        .clone()
        .unwrap_or_else(|| data_dir.join("results").join(&run));
    std::fs::create_dir_all(&out_dir)?;
    let work = data_dir.join(format!("work-{run}"));

    let mut env = ChildEnv::default();
    env.set("AWS_ACCESS_KEY_ID", "bench");
    env.set("AWS_SECRET_ACCESS_KEY", "bench");
    env.set("AWS_REGION", "us-east-1");
    env.set("AWS_DEFAULT_REGION", "us-east-1");
    for name in [
        "AWS_SESSION_TOKEN",
        "AWS_PROFILE",
        "AWS_ENDPOINT_URL",
        "AWS_ENDPOINT_URL_S3",
    ] {
        env.remove(name);
    }

    let tools = installed_tools(&args.tools, &env);
    if tools.is_empty() {
        bail!("none of the requested tools is installed");
    }
    let perf_installed = env.find_program("perf").is_some();
    let profiling = match args.perf {
        PerfMode::Auto => Profiling {
            stat: perf_installed,
            record: false,
        },
        PerfMode::Off => Profiling::default(),
        PerfMode::Stat | PerfMode::Record if !perf_installed => bail!("perf is not installed"),
        PerfMode::Stat => Profiling {
            stat: true,
            record: false,
        },
        PerfMode::Record => Profiling {
            stat: true,
            record: true,
        },
    };
    let bb = match &args.bb {
        Some(bb) => bb.clone(),
        None => build_blob_beam()?,
    };

    // declared before the session, so it outlives the session's cleanup requests
    let server = match &args.endpoint_url {
        Some(url) => {
            eprintln!("bench: using the loopback-s3 at {url}");
            Server::External(url.clone())
        }
        None => Server::spawn(&args, &out_dir, &data_dir.join(format!("port-{run}")))?,
    };
    let credentials = AwsCredentials {
        access_key_id: "bench".into(),
        secret_access_key: Secret::new("bench"),
        session_token: None,
    };
    let store = S3Store::new(
        Some(server.url()),
        "us-east-1",
        BUCKET.parse()?,
        credentials,
    )?;

    let plan = Plan {
        sizes: args.sizes.clone(),
        ops: args.ops.clone(),
        tools,
        rounds: args.rounds,
    };
    let mut bb_put = vec!["--provider".to_string(), "aws".to_string()];
    bb_put.extend(split_args(&args.bb_put_args));
    let setup = Setup {
        id: RunId {
            run: run.clone(),
            label: Some(args.label.clone()),
            server: Some(ServerModel {
                ttfb_ms: args.ttfb_ms,
                conn_mbps: args.conn_mbps,
            }),
        },
        bb: bb.clone(),
        store,
        env,
        work,
        source_dir: data_dir.clone(),
        source_bytes: SourceBytes::Synthetic,
        prefix: format!("blob-beam-bench/{run}"),
        get_objects: GetObjects::Synthetic,
        tool_args: ToolArgs {
            bb: split_args(&args.bb_args),
            bb_get: split_args(&args.bb_get_args),
            bb_put,
            bb_tuned: split_args(&args.tuned_args),
            s5: split_args(&args.s5_args),
            target_bandwidth: None,
        },
        verify_put: args.verify_put,
        cache: None,
        profiling,
    };
    let header = vec![
        format!(
            "label: {}; loopback-s3 at {} (ttfb {} ms, {} MB/s per connection)",
            args.label,
            server.url(),
            args.ttfb_ms,
            if args.conn_mbps == 0 {
                "unlimited".to_string()
            } else {
                args.conn_mbps.to_string()
            }
        ),
        format!("blob-beam: {}", bb.display()),
        format!(
            "data: {}; perf: {}",
            data_dir.display(),
            match (profiling.record, profiling.stat) {
                (true, _) => "record (first blob-beam round) + stat",
                (false, true) => "stat",
                (false, false) => "off",
            }
        ),
    ];
    let report = Report::create(
        &out_dir,
        &format!("blob-beam loopback benchmark {run}"),
        header,
    )?;
    let mut session = Session::new(setup, report, &plan)?;
    session.run(&plan)?;
    let table = session.report().finish(&plan.cells(), plan.rounds)?;
    println!("\n{table}");
    let failures = session.report().failures();
    let dir = session.report().dir().to_path_buf();
    drop(session);
    drop(server);
    eprintln!("bench: results in {}", dir.display());
    if failures > 0 {
        bail!("{failures} runs failed");
    }
    Ok(())
}

/// The requested tools that are on `PATH`, warning about the rest
pub fn installed_tools(tools: &[Tool], env: &ChildEnv) -> Vec<Tool> {
    tools
        .iter()
        .copied()
        .filter(|tool| {
            let program = match tool {
                Tool::S5cmd => "s5cmd",
                Tool::AwsCrt | Tool::AwsClassic => "aws",
                _ => return true,
            };
            let found = env.find_program(program).is_some();
            if !found {
                eprintln!("bench: {program} not found; skipping {tool}");
            }
            found
        })
        .collect()
}

/// The loopback-s3 the bench talks to
enum Server {
    /// A child this bench started, stopped (with its stats logged) on drop
    Spawned {
        child: Child,
        url: Url,
    },
    External(Url),
}

impl Server {
    fn spawn(args: &Args, out_dir: &Path, port_file: &Path) -> Result<Self> {
        use std::os::unix::process::CommandExt;

        let _ = std::fs::remove_file(port_file);
        let log = File::create(out_dir.join("server.log"))?;
        let mut child = Command::new(std::env::current_exe()?)
            .args(["loopback-s3", "serve", "--listen", "127.0.0.1:0"])
            .arg("--ttfb-ms")
            .arg(args.ttfb_ms.to_string())
            .arg("--conn-mbps")
            .arg(args.conn_mbps.to_string())
            .arg("--port-file")
            .arg(port_file)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(log)
            // its own process group, so a terminal's Ctrl-C leaves it serving the cleanup
            .process_group(0)
            .spawn()
            .wrap_err("starting loopback-s3")?;
        let deadline = Instant::now() + Duration::from_secs(30);
        let port = loop {
            if let Ok(port) = std::fs::read_to_string(port_file) {
                break port.trim().parse::<u16>()?;
            }
            if let Some(status) = child.try_wait()? {
                bail!(
                    "loopback-s3 exited ({status}); see {}/server.log",
                    out_dir.display()
                );
            }
            if Instant::now() > deadline {
                let _ = child.kill();
                bail!("loopback-s3 did not start within 30 s");
            }
            interrupt::check()?;
            std::thread::sleep(Duration::from_millis(20));
        };
        let _ = std::fs::remove_file(port_file);
        let url = Url::parse(&format!("http://127.0.0.1:{port}"))?;
        eprintln!("bench: loopback-s3 listening at {url}");
        Ok(Self::Spawned { child, url })
    }

    fn url(&self) -> &Url {
        match self {
            Self::Spawned { url, .. } | Self::External(url) => url,
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if let Self::Spawned { child, .. } = self {
            // SIGINT, so it logs its request and byte counts before exiting
            if let Ok(pid) = i32::try_from(child.id()) {
                // SAFETY: kill has no memory effects
                unsafe { libc::kill(pid, libc::SIGINT) };
            }
            let deadline = Instant::now() + Duration::from_secs(5);
            while Instant::now() < deadline {
                if let Ok(Some(_)) = child.try_wait() {
                    return;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}
