//! Bench results: one JSON line per run as it finishes, then per-cell medians as a Markdown
//! table and a JSON summary

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use eyre::{Result, WrapErr};
use serde::Serialize;

use crate::bench::measure::Measured;
use crate::bench::{Op, Tool};
use crate::units::ByteSize;

/// Settings stored with every record of a loopback run
#[derive(Clone, Debug, Serialize)]
pub struct ServerModel {
    pub ttfb_ms: u64,
    pub conn_mbps: u64,
}

/// One run of one tool
#[derive(Clone, Debug, Serialize)]
pub struct Record {
    pub run: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    pub tool: Tool,
    pub op: Op,
    pub size: u64,
    pub rep: u32,
    #[serde(flatten)]
    pub server: Option<ServerModel>,
    pub elapsed_secs: f64,
    pub mb_per_sec: f64,
    pub gbps: f64,
    /// Time to fsync the downloaded file afterwards (0 for puts)
    pub sync_secs: f64,
    pub durable_mb_per_sec: f64,
    pub peak_rss_mb: f64,
    pub cpu_pct: f64,
    pub user_secs: f64,
    pub sys_secs: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub insn_user_g: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub insn_kernel_g: Option<f64>,
    pub ok: bool,
}

/// What identifies a run within a bench
#[derive(Clone, Debug)]
pub struct RunId {
    pub run: String,
    pub label: Option<String>,
    pub server: Option<ServerModel>,
}

impl Record {
    pub fn new(
        id: &RunId,
        cell: Cell,
        rep: u32,
        measured: &Measured,
        sync_secs: f64,
        ok: bool,
    ) -> Self {
        let bytes = cell.size.bytes() as f64;
        let elapsed = measured.elapsed.as_secs_f64();
        Self {
            run: id.run.clone(),
            label: id.label.clone(),
            tool: cell.tool,
            op: cell.op,
            size: cell.size.bytes(),
            rep,
            server: id.server.clone(),
            elapsed_secs: round(elapsed, 4),
            mb_per_sec: round(rate_mb(bytes, elapsed), 1),
            gbps: round(rate_gbit(bytes, elapsed), 3),
            sync_secs: round(sync_secs, 4),
            durable_mb_per_sec: round(rate_mb(bytes, elapsed + sync_secs), 1),
            peak_rss_mb: round(measured.peak_rss_bytes as f64 / (1 << 20) as f64, 0),
            cpu_pct: round(measured.cpu_pct(), 0),
            user_secs: round(measured.user.as_secs_f64(), 3),
            sys_secs: round(measured.sys.as_secs_f64(), 3),
            insn_user_g: measured.instructions.map(|insn| round(insn.user_g, 3)),
            insn_kernel_g: measured.instructions.map(|insn| round(insn.kernel_g, 3)),
            ok,
        }
    }

    fn cell(&self) -> (Op, u64, Tool) {
        (self.op, self.size, self.tool)
    }
}

/// One table row: an operation on one size with one tool
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Cell {
    pub op: Op,
    pub size: ByteSize,
    pub tool: Tool,
}

/// The medians of one cell's runs
#[derive(Debug, Serialize)]
pub struct Summary {
    pub op: Op,
    pub size: u64,
    pub tool: Tool,
    pub runs: usize,
    pub elapsed_secs: f64,
    pub mb_per_sec: f64,
    pub gbps: f64,
    pub durable_secs: f64,
    pub durable_mb_per_sec: f64,
    pub cpu_pct: f64,
    pub peak_rss_mb: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub insn_user_g: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub insn_kernel_g: Option<f64>,
    pub ok: bool,
}

impl Summary {
    fn of(cell: Cell, records: &[&Record]) -> Self {
        let median_of = |field: fn(&Record) -> f64| median(records.iter().map(|r| field(r)));
        let optional = |field: fn(&Record) -> Option<f64>| {
            let values: Vec<f64> = records.iter().filter_map(|r| field(r)).collect();
            (!values.is_empty()).then(|| round(median(values), 3))
        };
        let bytes = cell.size.bytes() as f64;
        let elapsed = median_of(|r| r.elapsed_secs);
        let durable = median_of(|r| r.elapsed_secs + r.sync_secs);
        Self {
            op: cell.op,
            size: cell.size.bytes(),
            tool: cell.tool,
            runs: records.len(),
            elapsed_secs: round(elapsed, 4),
            mb_per_sec: round(rate_mb(bytes, elapsed), 1),
            gbps: round(rate_gbit(bytes, elapsed), 3),
            durable_secs: round(durable, 4),
            durable_mb_per_sec: round(rate_mb(bytes, durable), 1),
            cpu_pct: round(median_of(|r| r.cpu_pct), 0),
            peak_rss_mb: round(median_of(|r| r.peak_rss_mb), 0),
            insn_user_g: optional(|r| r.insn_user_g),
            insn_kernel_g: optional(|r| r.insn_kernel_g),
            ok: records.iter().all(|r| r.ok),
        }
    }
}

/// Where results go: `results.jsonl` as runs finish, `summary.md` and `summary.json` at the end
pub struct Report {
    dir: PathBuf,
    jsonl: File,
    header: Vec<String>,
    records: Vec<Record>,
}

impl Report {
    pub fn create(dir: &Path, title: &str, header: Vec<String>) -> Result<Self> {
        std::fs::create_dir_all(dir).wrap_err_with(|| format!("creating {}", dir.display()))?;
        let jsonl = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(dir.join("results.jsonl"))?;
        let mut lines = vec![format!("# {title}"), String::new()];
        lines.extend(header.into_iter().map(|line| format!("- {line}")));
        for line in &lines {
            eprintln!("{line}");
        }
        Ok(Self {
            dir: dir.to_path_buf(),
            jsonl,
            header: lines,
            records: Vec::new(),
        })
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn add(&mut self, record: Record) -> Result<()> {
        // one line per run as it lands, so an interrupted run keeps what it measured
        writeln!(self.jsonl, "{}", serde_json::to_string(&record)?)?;
        self.jsonl.flush()?;
        self.records.push(record);
        Ok(())
    }

    /// Writes the summaries for `cells` (in table order) and returns the Markdown
    pub fn finish(&self, cells: &[Cell], rounds: u32) -> Result<String> {
        let summaries: Vec<Summary> = cells
            .iter()
            .filter_map(|cell| {
                let records: Vec<&Record> = self
                    .records
                    .iter()
                    .filter(|r| r.cell() == (cell.op, cell.size.bytes(), cell.tool))
                    .collect();
                (!records.is_empty()).then(|| Summary::of(*cell, &records))
            })
            .collect();
        let table = markdown_table(&summaries, rounds);
        let mut markdown = self.header.join("\n");
        markdown.push_str("\n\n");
        markdown.push_str(&table);
        std::fs::write(self.dir.join("summary.md"), &markdown)?;
        std::fs::write(
            self.dir.join("summary.json"),
            serde_json::to_string_pretty(&summaries)? + "\n",
        )?;
        Ok(table)
    }

    pub fn failures(&self) -> usize {
        self.records.iter().filter(|r| !r.ok).count()
    }
}

fn markdown_table(summaries: &[Summary], rounds: u32) -> String {
    let insn = summaries.iter().any(|s| s.insn_user_g.is_some());
    let mut out = format!(
        "| op | size | tool | secs (median of {rounds}) | MB/s | Gbit/s | secs incl. sync | MB/s incl. sync | CPU % | peak RSS MB |{} ok |\n|---|---|---|---|---|---|---|---|---|---|{}---|\n",
        if insn { " Ginsn user/kernel |" } else { "" },
        if insn { "---|" } else { "" },
    );
    for s in summaries {
        let insn_cell = if insn {
            match (s.insn_user_g, s.insn_kernel_g) {
                (Some(user), Some(kernel)) => format!(" {user:.3} / {kernel:.3} |"),
                _ => " - |".to_string(),
            }
        } else {
            String::new()
        };
        out.push_str(&format!(
            "| {} | {} | {} | {:.4} | {:.1} | {:.3} | {:.4} | {:.1} | {:.0} | {:.0} |{insn_cell} {} |\n",
            s.op.name(),
            ByteSize::label_bytes(s.size),
            s.tool.name(),
            s.elapsed_secs,
            s.mb_per_sec,
            s.gbps,
            s.durable_secs,
            s.durable_mb_per_sec,
            s.cpu_pct,
            s.peak_rss_mb,
            if s.ok { "yes" } else { "NO" },
        ));
    }
    out
}

fn rate_mb(bytes: f64, secs: f64) -> f64 {
    if secs > 0.0 { bytes / 1e6 / secs } else { 0.0 }
}

fn rate_gbit(bytes: f64, secs: f64) -> f64 {
    if secs > 0.0 {
        bytes * 8.0 / 1e9 / secs
    } else {
        0.0
    }
}

fn round(value: f64, places: i32) -> f64 {
    let scale = 10f64.powi(places);
    (value * scale).round() / scale
}

fn median(values: impl IntoIterator<Item = f64>) -> f64 {
    let mut values: Vec<f64> = values.into_iter().collect();
    if values.is_empty() {
        return 0.0;
    }
    values.sort_by(f64::total_cmp);
    let mid = values.len() / 2;
    if values.len() % 2 == 1 {
        values[mid]
    } else {
        (values[mid - 1] + values[mid]) / 2.0
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::process::ExitStatusExt;
    use std::process::ExitStatus;
    use std::time::Duration;

    use super::{Cell, Record, Report, RunId, median};
    use crate::bench::measure::{Instructions, Measured};
    use crate::bench::{Op, Tool};

    fn measured(secs: f64) -> Measured {
        Measured {
            elapsed: Duration::from_secs_f64(secs),
            status: ExitStatus::from_raw(0),
            user: Duration::from_millis(500),
            sys: Duration::from_millis(250),
            peak_rss_bytes: 200 << 20,
            instructions: Some(Instructions {
                user_g: 1.5,
                kernel_g: 0.5,
            }),
        }
    }

    #[test]
    fn medians_handle_odd_even_and_empty_inputs() {
        assert_eq!(median([3.0, 1.0, 2.0]), 2.0);
        assert_eq!(median([4.0, 1.0, 2.0, 3.0]), 2.5);
        assert_eq!(median(Vec::new()), 0.0);
    }

    #[test]
    fn summarizes_cells_into_markdown_jsonl_and_json() {
        let dir = tempfile::tempdir().expect("tempdir");
        let id = RunId {
            run: "run-1".into(),
            label: Some("local".into()),
            server: None,
        };
        let cell = Cell {
            op: Op::Get,
            size: "100MB".parse().expect("size"),
            tool: Tool::BlobBeam,
        };
        let mut report =
            Report::create(dir.path(), "test", vec!["machine: x".into()]).expect("report");
        report
            .add(Record::new(&id, cell, 1, &measured(1.0), 0.5, true))
            .expect("add");
        report
            .add(Record::new(&id, cell, 2, &measured(2.0), 0.0, false))
            .expect("add");
        report
            .add(Record::new(&id, cell, 3, &measured(4.0), 0.0, true))
            .expect("add");
        assert_eq!(report.failures(), 1);
        let table = report.finish(&[cell], 3).expect("finish");
        // median 2 s for 100 MB is 50 MB/s; the durable median is also 2 s
        assert!(
            table.contains("| get | 95.37 MiB | blob-beam | 2.0000 | 50.0 | 0.400 | 2.0000 | 50.0 | 38 | 200 | 1.500 / 0.500 | NO |"),
            "{table}"
        );
        let lines = std::fs::read_to_string(dir.path().join("results.jsonl")).expect("jsonl");
        let first: serde_json::Value =
            serde_json::from_str(lines.lines().next().expect("line")).expect("json");
        assert_eq!(first["tool"], "blob-beam");
        assert_eq!(first["op"], "get");
        assert_eq!(first["mb_per_sec"], 100.0);
        assert_eq!(first["durable_mb_per_sec"], 66.7);
        assert_eq!(first["label"], "local");
        let summary: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(dir.path().join("summary.json")).expect("summary"),
        )
        .expect("json");
        assert_eq!(summary[0]["runs"], 3);
        assert_eq!(summary[0]["ok"], false);
        assert!(
            std::fs::read_to_string(dir.path().join("summary.md"))
                .expect("md")
                .starts_with("# test\n\n- machine: x\n\n| op |")
        );
    }
}
