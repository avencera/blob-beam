//! Running one tool and measuring it: wall time from the monotonic clock, CPU time and peak RSS
//! from `wait4`, and retired instructions from an optional `perf stat` wrapper

use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use eyre::{Result, WrapErr, bail};

use crate::bench::interrupt;

/// Environment every child gets: the run's credentials and region, with ambient AWS settings
/// that could redirect a tool removed
///
/// Holds secrets, so it has no `Debug` and is never printed
#[derive(Clone, Default)]
pub struct ChildEnv {
    set: Vec<(OsString, OsString)>,
    removed: Vec<OsString>,
}

impl ChildEnv {
    pub fn set(&mut self, name: impl Into<OsString>, value: impl Into<OsString>) {
        let name = name.into();
        self.removed.retain(|removed| *removed != name);
        self.set.retain(|(set, _)| *set != name);
        self.set.push((name, value.into()));
    }

    pub fn remove(&mut self, name: impl Into<OsString>) {
        let name = name.into();
        self.set.retain(|(set, _)| *set != name);
        self.removed.push(name);
    }

    /// The value children see for `name`, falling back to this process's environment
    pub fn get(&self, name: &str) -> Option<OsString> {
        if let Some((_, value)) = self.set.iter().find(|(set, _)| set == name) {
            return Some(value.clone());
        }
        if self.removed.iter().any(|removed| removed == name) {
            return None;
        }
        std::env::var_os(name)
    }

    fn apply(&self, command: &mut Command) {
        for name in &self.removed {
            command.env_remove(name);
        }
        for (name, value) in &self.set {
            command.env(name, value);
        }
    }

    /// `program` resolved against the children's `PATH`
    pub fn find_program(&self, program: &str) -> Option<PathBuf> {
        let path = self.get("PATH")?;
        std::env::split_paths(&path)
            .map(|dir| dir.join(program))
            .find(|candidate| is_executable(candidate))
    }
}

fn is_executable(path: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    path.metadata()
        .is_ok_and(|meta| meta.is_file() && meta.permissions().mode() & 0o111 != 0)
}

/// A program and its arguments
#[derive(Clone, Debug)]
pub struct Invocation {
    program: OsString,
    args: Vec<OsString>,
    env: Vec<(OsString, OsString)>,
}

impl Invocation {
    pub fn new(program: impl Into<OsString>) -> Self {
        Self {
            program: program.into(),
            args: Vec::new(),
            env: Vec::new(),
        }
    }

    pub fn arg(mut self, arg: impl AsRef<OsStr>) -> Self {
        self.args.push(arg.as_ref().to_owned());
        self
    }

    pub fn args<I, S>(mut self, args: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        self.args
            .extend(args.into_iter().map(|arg| arg.as_ref().to_owned()));
        self
    }

    /// Runs this through a wrapper such as `["sudo", "-n"]`
    pub fn prepend<I, S>(self, words: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        let mut words = words.into_iter().map(|word| word.as_ref().to_owned());
        let Some(program) = words.next() else {
            return self;
        };
        let mut args: Vec<OsString> = words.collect();
        args.push(self.program);
        args.extend(self.args);
        Self {
            program,
            args,
            env: self.env,
        }
    }

    /// An extra variable for this invocation only (non-secret: it shows in `Debug`)
    pub fn env(mut self, name: impl Into<OsString>, value: impl Into<OsString>) -> Self {
        self.env.push((name.into(), value.into()));
        self
    }

    fn command(&self, env: &ChildEnv, wrapper: &Wrapper) -> Command {
        let mut command = match wrapper {
            Wrapper::None => Command::new(&self.program),
            Wrapper::PerfStat { output } => {
                let mut command = Command::new("perf");
                command
                    .args(["stat", "-x,", "-e", "instructions:u,instructions:k", "-o"])
                    .arg(output)
                    .arg("--")
                    .arg(&self.program);
                command
            }
            Wrapper::PerfRecord { output } => {
                let mut command = Command::new("perf");
                command
                    .args(["record", "-g", "-o"])
                    .arg(output)
                    .arg("--")
                    .arg(&self.program);
                command
            }
        };
        command.args(&self.args);
        env.apply(&mut command);
        for (name, value) in &self.env {
            command.env(name, value);
        }
        command
    }

    /// Runs to completion with output discarded, stopping on a signal like a measured run
    pub fn run_quiet(&self, env: &ChildEnv) -> Result<ExitStatus> {
        let mut command = self.command(env, &Wrapper::None);
        command
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        let mut child = command
            .spawn()
            .wrap_err_with(|| format!("starting {}", self.program.to_string_lossy()))?;
        let _tracked = interrupt::track(child.id());
        Ok(child.wait()?)
    }

    /// Runs to completion, returning stdout; failures carry stderr
    pub fn output(&self, env: &ChildEnv) -> Result<String> {
        let output = self
            .command(env, &Wrapper::None)
            .stdin(Stdio::null())
            .output()
            .wrap_err_with(|| format!("running {}", self.program.to_string_lossy()))?;
        if !output.status.success() {
            bail!(
                "{} failed ({}): {}",
                self.program.to_string_lossy(),
                output.status,
                String::from_utf8_lossy(&output.stderr).trim()
            );
        }
        Ok(String::from_utf8_lossy(&output.stdout).into_owned())
    }
}

/// What wraps a measured run
pub enum Wrapper {
    None,
    PerfStat { output: PathBuf },
    PerfRecord { output: PathBuf },
}

/// Retired instructions, in billions
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Instructions {
    pub user_g: f64,
    pub kernel_g: f64,
}

/// One measured run
#[derive(Debug)]
pub struct Measured {
    pub elapsed: Duration,
    pub status: ExitStatus,
    pub user: Duration,
    pub sys: Duration,
    /// Peak resident set of the child or any of its waited-for descendants
    pub peak_rss_bytes: u64,
    pub instructions: Option<Instructions>,
}

impl Measured {
    pub fn cpu_pct(&self) -> f64 {
        let elapsed = self.elapsed.as_secs_f64();
        if elapsed > 0.0 {
            (self.user + self.sys).as_secs_f64() / elapsed * 100.0
        } else {
            0.0
        }
    }
}

/// Runs `invocation` with stdout and stderr in `logs`, timing it from spawn to reap
pub fn measure(
    invocation: &Invocation,
    env: &ChildEnv,
    wrapper: &Wrapper,
    logs: &Logs,
) -> Result<Measured> {
    let mut command = invocation.command(env, wrapper);
    command
        .stdin(Stdio::null())
        .stdout(File::create(&logs.stdout)?)
        .stderr(File::create(&logs.stderr)?);
    if let Wrapper::PerfStat { output } = wrapper {
        let _ = std::fs::remove_file(output);
    }
    reset_peak_rss();
    let start = Instant::now();
    let child = command
        .spawn()
        .wrap_err_with(|| format!("starting {}", invocation.program.to_string_lossy()))?;
    let pid = child.id();
    let tracked = interrupt::track(pid);
    let (raw_status, usage) = wait4(pid)?;
    let elapsed = start.elapsed();
    drop(tracked);
    let instructions = match wrapper {
        Wrapper::PerfStat { output } => std::fs::read_to_string(output)
            .ok()
            .and_then(|text| parse_perf_stat(&text)),
        _ => None,
    };
    Ok(Measured {
        elapsed,
        status: ExitStatus::from_raw(raw_status),
        user: timeval(usage.ru_utime),
        sys: timeval(usage.ru_stime),
        peak_rss_bytes: max_rss_bytes(usage.ru_maxrss),
        instructions,
    })
}

/// Where a measured run's output goes
pub struct Logs {
    pub stdout: PathBuf,
    pub stderr: PathBuf,
}

impl Logs {
    pub fn in_dir(dir: &Path) -> Self {
        Self {
            stdout: dir.join("cmd.out"),
            stderr: dir.join("cmd.err"),
        }
    }

    /// The last lines of stderr, joined, for failure messages
    pub fn stderr_tail(&self, lines: usize) -> String {
        let text = std::fs::read_to_string(&self.stderr).unwrap_or_default();
        let all: Vec<&str> = text
            .lines()
            .filter(|line| !line.trim().is_empty())
            .collect();
        all[all.len().saturating_sub(lines)..].join(" | ")
    }
}

/// Reaps `pid` with its resource usage (std's `Child::wait` would drop the `rusage`)
fn wait4(pid: u32) -> Result<(i32, libc::rusage)> {
    let pid = libc::pid_t::try_from(pid)?;
    let mut status = 0;
    // SAFETY: rusage is plain old data, so all zeroes is a valid value
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    loop {
        // SAFETY: both out-pointers point at live, writable locals
        let reaped = unsafe { libc::wait4(pid, &mut status, 0, &mut usage) };
        if reaped == pid {
            return Ok((status, usage));
        }
        let err = std::io::Error::last_os_error();
        if err.kind() != std::io::ErrorKind::Interrupted {
            return Err(err).wrap_err("waiting for the child");
        }
    }
}

/// Lowers this process's peak-RSS mark to its current resident set
///
/// A child's `ru_maxrss` starts from the high-water mark of the address space it was spawned
/// from (Linux carries it across fork and exec), so without this every tool would report at
/// least the bench's own peak, such as a hashed multi-GiB mmap
fn reset_peak_rss() {
    #[cfg(target_os = "linux")]
    {
        // "5" resets the high-water mark (Linux 4.0+); failure only loosens the floor
        let _ = std::fs::write("/proc/self/clear_refs", "5");
    }
}

fn timeval(value: libc::timeval) -> Duration {
    Duration::from_secs(u64::try_from(value.tv_sec).unwrap_or(0))
        + Duration::from_micros(u64::try_from(value.tv_usec).unwrap_or(0))
}

fn max_rss_bytes(max_rss: libc::c_long) -> u64 {
    let max_rss = u64::try_from(max_rss).unwrap_or(0);
    // Linux reports KiB, macOS bytes
    if cfg!(target_os = "macos") {
        max_rss
    } else {
        max_rss * 1024
    }
}

/// Sums `perf stat -x,` instruction counts by privilege level; hybrid CPUs print one line per
/// core type (`cpu_core/instructions/u`), others one line (`instructions:u`)
fn parse_perf_stat(text: &str) -> Option<Instructions> {
    let (mut user, mut kernel, mut seen) = (0u64, 0u64, false);
    for line in text.lines().filter(|line| !line.starts_with('#')) {
        let fields: Vec<&str> = line.split(',').collect();
        let (Some(value), Some(event)) = (fields.first(), fields.get(2)) else {
            continue;
        };
        let Ok(value) = value.parse::<u64>() else {
            continue;
        };
        if !event.contains("instructions") {
            continue;
        }
        let event = event.trim_end_matches('/');
        if event.ends_with(":u") || event.ends_with("/u") {
            user += value;
            seen = true;
        } else if event.ends_with(":k") || event.ends_with("/k") {
            kernel += value;
            seen = true;
        }
    }
    seen.then(|| Instructions {
        user_g: user as f64 / 1e9,
        kernel_g: kernel as f64 / 1e9,
    })
}

#[cfg(test)]
mod tests {
    use super::{ChildEnv, Instructions, Invocation, Logs, Wrapper, measure, parse_perf_stat};

    #[test]
    fn sums_hybrid_and_plain_perf_stat_lines() {
        let hybrid = "# started on Tue Dec  1 16:01:25 2026\n\n180826,,cpu_atom/instructions/u,186428,67.00,,\n71764,,cpu_core/instructions/u,89475,32.00,,\n701039,,cpu_atom/instructions/k,186428,67.00,,\n792395,,cpu_core/instructions/k,89475,32.00,,\n";
        let parsed = parse_perf_stat(hybrid).expect("counts");
        assert!((parsed.user_g - 252_590e-9).abs() < 1e-15);
        assert!((parsed.kernel_g - 1_493_434e-9).abs() < 1e-15);
        let plain =
            "2000000000,,instructions:u,1,100.00,,\n<not counted>,,instructions:k,0,0.00,,\n";
        assert_eq!(
            parse_perf_stat(plain),
            Some(Instructions {
                user_g: 2.0,
                kernel_g: 0.0
            })
        );
        assert_eq!(parse_perf_stat("1,,cycles:u,1,100.00,,\n"), None);
    }

    #[test]
    fn measures_exit_status_time_and_output() {
        let dir = tempfile::tempdir().expect("tempdir");
        let logs = Logs::in_dir(dir.path());
        let run = Invocation::new("sh").args(["-c", "echo out; echo err >&2; sleep 0.05; exit 3"]);
        let measured = measure(&run, &ChildEnv::default(), &Wrapper::None, &logs).expect("runs");
        assert_eq!(measured.status.code(), Some(3));
        assert!(measured.elapsed.as_millis() >= 50);
        assert!(measured.peak_rss_bytes > 0);
        assert_eq!(logs.stderr_tail(1), "err");
        assert_eq!(
            std::fs::read_to_string(&logs.stdout).expect("stdout"),
            "out\n"
        );
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn child_peak_rss_ignores_the_parents_old_peak() {
        // the parent touches 512 MiB and frees it; a child that does nothing must not report it
        let mut big = vec![0u8; 512 << 20];
        for page in big.chunks_mut(4096) {
            page[0] = 1;
        }
        std::hint::black_box(&big);
        drop(big);
        let dir = tempfile::tempdir().expect("tempdir");
        let measured = measure(
            &Invocation::new("true"),
            &ChildEnv::default(),
            &Wrapper::None,
            &Logs::in_dir(dir.path()),
        )
        .expect("runs");
        // other tests share this process, so allow for their live allocations
        assert!(
            measured.peak_rss_bytes < 300 << 20,
            "peak {} MiB",
            measured.peak_rss_bytes >> 20
        );
    }

    #[test]
    fn child_env_overrides_and_removes_variables() {
        let mut env = ChildEnv::default();
        env.set("XTASK_TEST_SET", "one");
        env.remove("HOME");
        let printed = Invocation::new("sh")
            .args([
                "-c",
                "printf '%s|%s' \"$XTASK_TEST_SET\" \"${HOME:-unset}\"",
            ])
            .output(&env)
            .expect("runs");
        assert_eq!(printed, "one|unset");
        assert!(env.get("HOME").is_none());
        assert!(env.find_program("sh").is_some());
    }
}
