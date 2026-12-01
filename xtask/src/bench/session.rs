//! One bench run: the cells to measure, the commands each tool runs, and the guard that
//! deletes every object the run created however it ends

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use eyre::{Result, WrapErr, bail};

use crate::bench::files::{self, Source, SourceBytes};
use crate::bench::measure::{ChildEnv, Invocation, Logs, Measured, Wrapper, measure};
use crate::bench::report::{Cell, Record, Report, RunId};
use crate::bench::root::CacheDropper;
use crate::bench::s3::S3Store;
use crate::bench::{Op, Tool, VerifyPut, interrupt};
use crate::loopback_s3::synth_key;
use crate::units::ByteSize;

/// What to measure: every op on every size with every tool, `rounds` times
pub struct Plan {
    pub sizes: Vec<ByteSize>,
    pub ops: Vec<Op>,
    pub tools: Vec<Tool>,
    pub rounds: u32,
}

impl Plan {
    /// The table rows, ordered by op, then size, then tool
    pub fn cells(&self) -> Vec<Cell> {
        let mut cells = Vec::new();
        for &op in &self.ops {
            for &size in &self.sizes {
                for &tool in &self.tools {
                    cells.push(Cell { op, size, tool });
                }
            }
        }
        cells
    }
}

/// Extra arguments per tool
#[derive(Clone, Debug, Default)]
pub struct ToolArgs {
    /// For every blob-beam run (and the seeding upload)
    pub bb: Vec<String>,
    pub bb_get: Vec<String>,
    pub bb_put: Vec<String>,
    /// For the blob-beam-tuned variant only
    pub bb_tuned: Vec<String>,
    /// For `s5cmd cp`
    pub s5: Vec<String>,
    /// The AWS CLI's CRT `target_bandwidth`, e.g. `50Gb/s`
    pub target_bandwidth: Option<String>,
}

/// Which objects gets download
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GetObjects {
    /// An object this run uploads first, from the same source file
    Seeded,
    /// loopback-s3's `synth-<size>`, which exists without an upload
    Synthetic,
}

/// What wraps a measured run in `perf`
#[derive(Clone, Copy, Debug, Default)]
pub struct Profiling {
    /// Count retired instructions with `perf stat`
    pub stat: bool,
    /// `perf record -g` the first round of every blob-beam cell instead
    pub record: bool,
}

/// Everything a run needs besides the plan
pub struct Setup {
    pub id: RunId,
    pub bb: PathBuf,
    pub store: S3Store,
    pub env: ChildEnv,
    /// Scratch space for downloads, state and logs; removed when the run ends
    pub work: PathBuf,
    /// Where source files live (inside `work` unless they are kept between runs)
    pub source_dir: PathBuf,
    pub source_bytes: SourceBytes,
    /// Every key this run writes starts with this (no trailing `/`)
    pub prefix: String,
    pub get_objects: GetObjects,
    pub tool_args: ToolArgs,
    pub verify_put: VerifyPut,
    pub cache: Option<CacheDropper>,
    pub profiling: Profiling,
}

/// A run in progress; dropping it deletes the run's objects, aborts its open multipart
/// uploads and removes its scratch space
pub struct Session {
    setup: Setup,
    report: Report,
    sources: BTreeMap<ByteSize, Source>,
    aws_config: Option<PathBuf>,
    logs: Logs,
    created: BTreeSet<String>,
}

impl Session {
    pub fn new(setup: Setup, report: Report, plan: &Plan) -> Result<Self> {
        std::fs::create_dir_all(&setup.work)
            .wrap_err_with(|| format!("creating {}", setup.work.display()))?;
        std::fs::create_dir_all(&setup.source_dir)?;
        let logs = Logs::in_dir(&setup.work);
        let mut session = Self {
            setup,
            report,
            sources: BTreeMap::new(),
            aws_config: None,
            logs,
            created: BTreeSet::new(),
        };
        if plan.tools.iter().any(|tool| tool.is_aws_cli()) {
            session.aws_config = Some(session.write_aws_config()?);
        }
        Ok(session)
    }

    pub fn report(&self) -> &Report {
        &self.report
    }

    /// Runs every cell, in the same order for every size so tools alternate
    pub fn run(&mut self, plan: &Plan) -> Result<()> {
        for &size in &plan.sizes {
            interrupt::check()?;
            let source = Source::prepare(&self.setup.source_dir, size, self.setup.source_bytes)?;
            self.sources.insert(size, source);
            for &op in &plan.ops {
                let seed = if op == Op::Get {
                    self.seed(size)?
                } else {
                    None
                };
                for rep in 1..=plan.rounds {
                    for &tool in &plan.tools {
                        interrupt::check()?;
                        self.run_one(Cell { op, size, tool }, rep)?;
                    }
                }
                if let Some(seed) = seed {
                    self.delete(&seed);
                }
            }
            if let Some(source) = self.sources.remove(&size)
                && source.path.starts_with(&self.setup.work)
            {
                let _ = std::fs::remove_file(&source.path);
            }
        }
        Ok(())
    }

    fn get_key(&self, size: ByteSize) -> String {
        match self.setup.get_objects {
            GetObjects::Seeded => format!("{}/seed-{size}", self.setup.prefix),
            GetObjects::Synthetic => synth_key(&self.setup.prefix, size),
        }
    }

    /// Uploads the object gets will download, when they do not use synthetic ones
    fn seed(&mut self, size: ByteSize) -> Result<Option<String>> {
        if self.setup.get_objects == GetObjects::Synthetic {
            return Ok(None);
        }
        let key = self.get_key(size);
        let source = &self.sources[&size];
        eprintln!(
            "bench: seeding {} ({})",
            self.setup.store.s3_url(&key),
            size.label()
        );
        self.created.insert(key.clone());
        let status = self
            .blob_beam(&["put"])
            .arg(&source.path)
            .arg(self.setup.store.s3_url(&key))
            .args(["--quiet", "--state-dir"])
            .arg(self.setup.work.join("state"))
            .args(&self.setup.tool_args.bb)
            .run_quiet(&self.setup.env)?;
        interrupt::check()?;
        if !status.success() {
            bail!(
                "seeding {} failed ({status})",
                self.setup.store.s3_url(&key)
            );
        }
        Ok(Some(key))
    }

    fn run_one(&mut self, cell: Cell, rep: u32) -> Result<()> {
        let wrapper = self.wrapper(cell, rep);
        let (measured, sync_secs, ok) = match cell.op {
            Op::Get => self.run_get(cell, &wrapper)?,
            Op::Put => self.run_put(cell, rep, &wrapper)?,
        };
        if !ok {
            eprintln!(
                "bench: FAILED {} {} {} round {rep} ({}): {}",
                cell.tool,
                cell.op.name(),
                cell.size.label(),
                measured.status,
                self.logs.stderr_tail(3)
            );
        }
        eprintln!(
            "bench: {} {} {} round {rep}: {:.4}s (+{sync_secs:.4}s sync) ok={ok}",
            cell.tool,
            cell.op.name(),
            cell.size.label(),
            measured.elapsed.as_secs_f64()
        );
        let record = Record::new(&self.setup.id, cell, rep, &measured, sync_secs, ok);
        self.report.add(record)
    }

    fn wrapper(&self, cell: Cell, rep: u32) -> Wrapper {
        let profiling = self.setup.profiling;
        if profiling.record && rep == 1 && cell.tool.is_blob_beam() {
            return Wrapper::PerfRecord {
                output: self.report.dir().join(format!(
                    "perf-{}-{}-{}.data",
                    cell.tool,
                    cell.op.name(),
                    cell.size
                )),
            };
        }
        if profiling.stat {
            return Wrapper::PerfStat {
                output: self.setup.work.join("stat.txt"),
            };
        }
        Wrapper::None
    }

    fn run_get(&mut self, cell: Cell, wrapper: &Wrapper) -> Result<(Measured, f64, bool)> {
        let key = self.get_key(cell.size);
        let dest = self.setup.work.join(format!("dl-{}", cell.tool));
        files::remove_download(&dest)?;
        files::sync_all();
        if let Some(cache) = self.setup.cache {
            cache.drop_caches()?;
        }
        let invocation = self.get_invocation(cell.tool, &key, &dest, cell.size);
        let measured = measure(&invocation, &self.setup.env, wrapper, &self.logs)?;
        interrupt::check()?;
        let sync_secs = match files::fsync_time(&dest) {
            Ok(time) => time.as_secs_f64(),
            Err(_) => 0.0,
        };
        let expected = self.sources[&cell.size].blake3;
        let ok = measured.status.success()
            && files::blake3_file(&dest).is_ok_and(|digest| digest == expected);
        files::remove_download(&dest)?;
        Ok((measured, sync_secs, ok))
    }

    fn run_put(
        &mut self,
        cell: Cell,
        rep: u32,
        wrapper: &Wrapper,
    ) -> Result<(Measured, f64, bool)> {
        let key = format!(
            "{}/put-{}-{}-{rep}",
            self.setup.prefix, cell.tool, cell.size
        );
        let source = self.sources[&cell.size].path.clone();
        if let Some(cache) = self.setup.cache {
            cache.drop_caches()?;
        }
        files::evict(&source);
        // registered before the upload starts, so a killed run still deletes a partial object
        self.created.insert(key.clone());
        let invocation = self.put_invocation(cell.tool, &source, &key, cell.size);
        let measured = measure(&invocation, &self.setup.env, wrapper, &self.logs)?;
        interrupt::check()?;
        let ok = measured.status.success() && self.verify_put(&key, cell.size)?;
        // each object lives only until the next cell
        self.delete(&key);
        Ok((measured, 0.0, ok))
    }

    fn verify_put(&mut self, key: &str, size: ByteSize) -> Result<bool> {
        match self.setup.verify_put {
            VerifyPut::Off => Ok(true),
            VerifyPut::Crc => {
                let expected = self
                    .sources
                    .get_mut(&size)
                    .expect("source prepared")
                    .crc()?;
                match self.setup.store.head_crc(key) {
                    Ok(Some(crc)) => Ok(crc == expected),
                    Ok(None) => {
                        eprintln!(
                            "bench: {} has no CRC64NVME to verify",
                            self.setup.store.s3_url(key)
                        );
                        Ok(false)
                    }
                    Err(err) => {
                        eprintln!("bench: verifying the upload: {err:#}");
                        Ok(false)
                    }
                }
            }
            VerifyPut::Download => {
                let dest = self.setup.work.join("verify");
                files::remove_download(&dest)?;
                let status = self
                    .blob_beam(&["get"])
                    .arg(self.setup.store.s3_url(key))
                    .arg(&dest)
                    .arg("--quiet")
                    .run_quiet(&self.setup.env)?;
                interrupt::check()?;
                let expected = self.sources[&size].blake3;
                let ok = status.success()
                    && files::blake3_file(&dest).is_ok_and(|digest| digest == expected);
                files::remove_download(&dest)?;
                Ok(ok)
            }
        }
    }

    /// `blob-beam <command...>` pointed at the run's endpoint (the flag goes after the whole
    /// subcommand, which is where clap accepts it)
    fn blob_beam(&self, command: &[&str]) -> Invocation {
        let invocation = Invocation::new(&self.setup.bb).args(command);
        match self.setup.store.endpoint_url() {
            Some(url) => invocation.args(["--endpoint-url", url.as_str()]),
            None => invocation,
        }
    }

    fn blob_beam_variant(&self, tool: Tool, op: Op, size: ByteSize) -> Vec<String> {
        match (tool, op) {
            // get checks a BLAKE3 the caller already knows: the verified-download cost
            (Tool::BlobBeamBlake3, Op::Get) => vec![
                "--blake3".to_string(),
                self.sources[&size].blake3.to_hex().to_string(),
            ],
            (Tool::BlobBeamBlake3, Op::Put) => vec!["--blake3".to_string()],
            (Tool::BlobBeamTuned, _) => self.setup.tool_args.bb_tuned.clone(),
            _ => Vec::new(),
        }
    }

    fn aws_cli(&self, tool: Tool) -> Invocation {
        let dir = self
            .aws_config
            .as_ref()
            .expect("written when the plan has an aws tool");
        let client = if tool == Tool::AwsCrt {
            "crt"
        } else {
            "classic"
        };
        // each client gets its own config with a default profile: naming a profile (`--profile`
        // or AWS_PROFILE) makes the CLI skip the environment's credentials
        let invocation = Invocation::new("aws")
            .env("AWS_CONFIG_FILE", dir.join(client))
            .env("AWS_SHARED_CREDENTIALS_FILE", "/dev/null");
        let invocation = match self.setup.store.endpoint_url() {
            Some(url) => invocation.args(["--endpoint-url", url.as_str()]),
            None => invocation,
        };
        invocation.args(["s3", "cp", "--only-show-errors"])
    }

    fn s5cmd(&self) -> Invocation {
        let invocation = Invocation::new("s5cmd");
        let invocation = match self.setup.store.endpoint_url() {
            Some(url) => invocation.args(["--endpoint-url", url.as_str()]),
            None => invocation,
        };
        invocation.arg("cp").args(&self.setup.tool_args.s5)
    }

    fn get_invocation(&self, tool: Tool, key: &str, dest: &Path, size: ByteSize) -> Invocation {
        let url = self.setup.store.s3_url(key);
        let args = &self.setup.tool_args;
        match tool {
            Tool::BlobBeam | Tool::BlobBeamBlake3 | Tool::BlobBeamTuned => self
                .blob_beam(&["get"])
                .arg(url)
                .arg(dest)
                .arg("--quiet")
                .args(&args.bb)
                .args(&args.bb_get)
                .args(self.blob_beam_variant(tool, Op::Get, size)),
            Tool::AwsCrt | Tool::AwsClassic => self.aws_cli(tool).arg(url).arg(dest),
            Tool::S5cmd => self.s5cmd().arg(url).arg(dest),
        }
    }

    fn put_invocation(&self, tool: Tool, source: &Path, key: &str, size: ByteSize) -> Invocation {
        let url = self.setup.store.s3_url(key);
        let args = &self.setup.tool_args;
        match tool {
            Tool::BlobBeam | Tool::BlobBeamBlake3 | Tool::BlobBeamTuned => self
                .blob_beam(&["put"])
                .arg(source)
                .arg(url)
                .args(["--quiet", "--state-dir"])
                .arg(self.setup.work.join("state"))
                .args(&args.bb)
                .args(&args.bb_put)
                .args(self.blob_beam_variant(tool, Op::Put, size)),
            Tool::AwsCrt | Tool::AwsClassic => self.aws_cli(tool).arg(source).arg(url),
            Tool::S5cmd => self.s5cmd().arg(source).arg(url),
        }
    }

    /// Isolated AWS CLI configs, one per transfer client, so the user's own config is never
    /// read or changed; returns their directory
    fn write_aws_config(&self) -> Result<PathBuf> {
        let dir = self.setup.work.join("aws-config");
        std::fs::create_dir_all(&dir)?;
        let region = self
            .setup
            .env
            .get("AWS_REGION")
            .map(|region| region.to_string_lossy().into_owned())
            .unwrap_or_else(|| "us-east-1".to_string());
        let bandwidth = self
            .setup
            .tool_args
            .target_bandwidth
            .as_ref()
            .map(|bandwidth| format!("  target_bandwidth = {bandwidth}\n"))
            .unwrap_or_default();
        std::fs::write(
            dir.join("crt"),
            format!(
                "[default]\nregion = {region}\ns3 =\n  preferred_transfer_client = crt\n{bandwidth}"
            ),
        )?;
        std::fs::write(
            dir.join("classic"),
            format!(
                "[default]\nregion = {region}\ns3 =\n  preferred_transfer_client = classic\n  max_concurrent_requests = 64\n  multipart_chunksize = 16MB\n"
            ),
        )?;
        Ok(dir)
    }

    /// Deletes one of the run's objects now, leaving it for the final cleanup if that fails
    fn delete(&mut self, key: &str) {
        match self.setup.store.delete(key) {
            Ok(()) => {
                self.created.remove(key);
            }
            Err(err) => eprintln!("bench: {err:#}; retrying at exit"),
        }
    }

    fn cleanup(&mut self) {
        if !self.created.is_empty() {
            eprintln!(
                "bench: deleting {} test objects under {}/",
                self.created.len(),
                self.setup.store.s3_url(&self.setup.prefix)
            );
        }
        for key in std::mem::take(&mut self.created) {
            if let Err(err) = self.setup.store.delete(&key) {
                eprintln!("bench: could not delete: {err:#}");
            }
        }
        // multipart uploads a killed run left open under the run prefix (by any tool); an empty
        // journal directory, so blob-beam skips none of them as resumable
        let no_journals = self.setup.work.join("no-journals");
        let aborted = std::fs::create_dir_all(&no_journals)
            .map_err(eyre::Report::from)
            .and_then(|()| {
                self.blob_beam(&["uploads", "abort"])
                    .arg(format!("{}/", self.setup.store.s3_url(&self.setup.prefix)))
                    .arg("--state-dir")
                    .arg(&no_journals)
                    .arg("--quiet")
                    .output(&self.setup.env)
            });
        if let Err(err) = aborted {
            eprintln!(
                "bench: could not abort open uploads under {}/: {err:#}",
                self.setup.store.s3_url(&self.setup.prefix)
            );
        }
        if let Err(err) = std::fs::remove_dir_all(&self.setup.work) {
            eprintln!(
                "bench: could not remove {}: {err}",
                self.setup.work.display()
            );
        }
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.cleanup();
    }
}
