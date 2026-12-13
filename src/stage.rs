//! `pull-stage`: pulls a sealed staging run through CloudFront
//!
//! A run lives at `<origin>/<prefix><run>/<name>`. It is sealed once `BLAKE3SUMS` exists: one
//! `<64-hex blake3>  <name>` line per object (`ASSEMBLE` included when files were split), and
//! `ASSEMBLE` holds `<whole blake3>  <base>  <parts>` lines for files staged as
//! `<base>.part-0000..`. Only `BLAKE3SUMS` and the names it lists are fetched, every name must
//! be a [`SafeRelPath`], and `BLAKE3SUMS` may not list itself

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::io::{Read, Write};
use std::num::NonZeroUsize;
use std::path::Path;
use std::str::FromStr;

use eyre::{Result, WrapErr, bail, eyre};

use crate::bulk::{
    BulkFile, BulkJoin, BulkOptions, BulkPlan, BulkReport, check_layout, check_no_symlinks,
    run_bulk,
};
use crate::cloudfront::SignedQuery;
use crate::engine::{DownloadJob, Fetcher, PARTIAL_SUFFIX, Verification, with_suffix};
use crate::source::RemoteObject;
use crate::transport::ObjectReply;
use crate::types::{Blake3Hex, ExpectedDigest, RedactedUrl, SafeRelPath};
use crate::workfile::open_locked;

/// The seal file listing every staged object's BLAKE3
pub const SUMS: &str = "BLAKE3SUMS";
/// The split-file join list
pub const ASSEMBLE: &str = "ASSEMBLE";
/// The largest `BLAKE3SUMS` or `ASSEMBLE` read into memory
const MAX_LIST_BYTES: usize = 64 << 20;

/// A run name: `[A-Za-z0-9_-][A-Za-z0-9._-]*`
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StageRun(String);

impl FromStr for StageRun {
    type Err = eyre::Report;

    fn from_str(text: &str) -> Result<Self> {
        let mut bytes = text.bytes();
        let first_ok = bytes
            .next()
            .is_some_and(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'));
        if !first_ok
            || !bytes.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
        {
            bail!(
                "run must be letters, digits, '.', '_' and '-' (not starting with '.'): {text:?}"
            );
        }
        Ok(Self(text.to_string()))
    }
}

impl fmt::Display for StageRun {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// The text put directly before the run name, so a run lives at `<prefix><run>/`: empty,
/// directories such as `staging/` (the default), or a partial name such as `cache-` (runs then
/// live at `cache-<run>/`); `<prefix><run>` is always safe path segments
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StagePrefix(String);

impl FromStr for StagePrefix {
    type Err = eyre::Report;

    fn from_str(text: &str) -> Result<Self> {
        if text.is_empty() {
            return Ok(Self(String::new()));
        }
        // a run is one segment that never starts with '.', so a stand-in run covers every run
        format!("{text}r")
            .parse::<SafeRelPath>()
            .wrap_err_with(|| {
                format!("STAGE_PREFIX {text:?} followed by a run name is not a safe key path")
            })?;
        Ok(Self(text.to_string()))
    }
}

/// `<prefix><run>`, the key path a run's objects live under
pub fn run_root(prefix: &StagePrefix, run: &StageRun) -> Result<SafeRelPath> {
    format!("{prefix}{run}").parse()
}

impl fmt::Display for StagePrefix {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A distribution domain name (`d111111abcdef8.cloudfront.net`)
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StageDomain(String);

impl FromStr for StageDomain {
    type Err = eyre::Report;

    fn from_str(text: &str) -> Result<Self> {
        if text.is_empty()
            || !text
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b':'))
        {
            bail!(
                "STAGE_DOMAIN must be a host name such as d111111abcdef8.cloudfront.net: {text:?}"
            );
        }
        Ok(Self(text.to_string()))
    }
}

impl fmt::Display for StageDomain {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// The policy `Resource` covering every object of a run: `https://<domain>/<prefix><run>/*`
pub fn run_resource(domain: &StageDomain, prefix: &StagePrefix, run: &StageRun) -> String {
    format!("https://{domain}/{prefix}{run}/*")
}

/// One `BLAKE3SUMS` line
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SumsEntry {
    /// The object's BLAKE3
    pub digest: Blake3Hex,
    /// Its name under the run
    pub name: SafeRelPath,
}

/// Parses `BLAKE3SUMS` strictly: every line is `<64 lowercase hex>  <safe name>`, no blank lines,
/// no duplicates
pub fn parse_sums(text: &str) -> Result<Vec<SumsEntry>> {
    let mut seen = HashSet::new();
    let entries = text
        .lines()
        .map(|line| {
            let bad = || eyre!("bad {SUMS} line: {line:?}");
            let (digest, name) = line.split_once("  ").ok_or_else(bad)?;
            let entry = SumsEntry {
                digest: digest.parse().map_err(|_| bad())?,
                name: name.parse().wrap_err_with(bad)?,
            };
            if !seen.insert(entry.name.clone()) {
                bail!("{SUMS} lists {} twice", entry.name);
            }
            Ok(entry)
        })
        .collect::<Result<Vec<_>>>()?;
    if entries.is_empty() {
        bail!("{SUMS} is empty");
    }
    Ok(entries)
}

/// One `ASSEMBLE` line
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AssembleEntry {
    /// The joined file's BLAKE3
    pub whole: Blake3Hex,
    /// The joined file's name
    pub base: SafeRelPath,
    /// The number of parts, 1 to 9999
    pub parts: u16,
}

impl AssembleEntry {
    /// The part names `<base>.part-0000` .. in order
    pub fn part_names(&self) -> Result<Vec<SafeRelPath>> {
        (0..self.parts)
            .map(|index| self.base.with_suffix(&format!(".part-{index:04}")))
            .collect()
    }
}

/// Parses `ASSEMBLE`: whitespace-separated `<64 hex> <safe base> <1-9999>` per line, with no
/// duplicate bases
pub fn parse_assemble(text: &str) -> Result<Vec<AssembleEntry>> {
    let mut seen = HashSet::new();
    text.lines()
        .map(|line| {
            let bad = || eyre!("bad {ASSEMBLE} line: {line:?}");
            let fields: Vec<&str> = line.split_whitespace().collect();
            let [whole, base, parts] = fields.as_slice() else {
                return Err(bad());
            };
            let parts_ok = !parts.starts_with('0')
                && parts.len() <= 4
                && parts.bytes().all(|byte| byte.is_ascii_digit());
            let entry = AssembleEntry {
                whole: whole.parse().map_err(|_| bad())?,
                base: base.parse().wrap_err_with(bad)?,
                parts: if parts_ok {
                    parts.parse().map_err(|_| bad())?
                } else {
                    return Err(bad());
                },
            };
            if !seen.insert(entry.base.clone()) {
                bail!("{ASSEMBLE} lists {} twice", entry.base);
            }
            Ok(entry)
        })
        .collect()
}

/// Everything `pull-stage` needs
#[derive(Clone, Debug)]
pub struct PullStage {
    /// Where requests go: `https://<domain>` or a `STAGE_ORIGIN` override, without a trailing `/`
    pub origin: String,
    /// The key prefix
    pub prefix: StagePrefix,
    /// The run
    pub run: StageRun,
    /// The signed query appended to every request
    pub query: SignedQuery,
    /// The expected BLAKE3 of `BLAKE3SUMS`, recorded when the run was sealed, if given
    pub sums_blake3: Option<Blake3Hex>,
    /// Hash every file and joined file (off with `--no-verify`); `ASSEMBLE` and `sums_blake3`
    /// are checked either way
    pub verify: bool,
    /// Bulk settings
    pub options: BulkOptions,
}

impl PullStage {
    fn object(&self, name: &str) -> Result<RemoteObject> {
        let url = RedactedUrl::parse(&format!(
            "{}/{}/{name}?{}",
            self.origin,
            run_root(&self.prefix, &self.run)?,
            self.query.expose()
        ))?;
        Ok(RemoteObject::plain(url))
    }
}

/// Pulls the run into `out_dir`: `BLAKE3SUMS`, then `ASSEMBLE`, then every other object, then
/// joins split files. Safe to rerun after a failure
pub async fn pull_stage(
    fetcher: &Fetcher,
    stage: &PullStage,
    out_dir: &Path,
) -> Result<BulkReport> {
    std::fs::create_dir_all(out_dir).wrap_err_with(|| format!("creating {}", out_dir.display()))?;
    let sums_object = stage.object(SUMS)?;
    let sums_bytes = fetcher
        .fetch_bytes(&sums_object, MAX_LIST_BYTES)
        .await
        .and_then(ObjectReply::into_found)
        .wrap_err_with(|| {
            format!(
                "no {SUMS} for run {}: it is not sealed yet, or the run name is wrong",
                stage.run
            )
        })?;
    if let Some(expected) = stage.sums_blake3 {
        let actual = Blake3Hex::digest(&sums_bytes);
        if actual != expected {
            bail!("{SUMS} does not match STAGE_SUMS_BLAKE3: expected {expected}, got {actual}");
        }
    }
    let sums_text =
        std::str::from_utf8(&sums_bytes).wrap_err_with(|| format!("{SUMS} is not UTF-8"))?;
    let entries = parse_sums(sums_text)?;
    // nothing is written until the listed names are known not to collide or lead through a
    // symlink (joins are checked again once ASSEMBLE names them)
    let sums_path: SafeRelPath = SUMS.parse()?;
    let listed: Vec<&SafeRelPath> = entries
        .iter()
        .map(|entry| &entry.name)
        .chain([&sums_path])
        .collect();
    check_layout(listed.iter().copied())?;
    for path in &listed {
        check_no_symlinks(out_dir, path)?;
    }
    write_atomic(&sums_path.join_under(out_dir), &sums_bytes)?;

    let verification = |digest: Blake3Hex| {
        if stage.verify {
            Verification::Digest(ExpectedDigest::Blake3(digest))
        } else {
            Verification::None
        }
    };
    let assemble_name: SafeRelPath = ASSEMBLE.parse()?;
    let mut joins = Vec::new();
    if let Some(entry) = entries.iter().find(|entry| entry.name == assemble_name) {
        // ASSEMBLE is always checked: it decides which files get joined
        let dest = assemble_name.join_under(out_dir);
        fetcher
            .download(&DownloadJob {
                object: stage.object(ASSEMBLE)?,
                dest: dest.clone(),
                verification: Verification::Digest(ExpectedDigest::Blake3(entry.digest)),
                size: None,
                force: stage.options.force,
            })
            .await
            .wrap_err_with(|| format!("fetching {ASSEMBLE}"))?;
        let mut text = String::new();
        std::fs::File::open(&dest)
            .and_then(|file| {
                file.take(MAX_LIST_BYTES as u64 + 1)
                    .read_to_string(&mut text)
            })
            .wrap_err_with(|| format!("reading {}", dest.display()))?;
        if text.len() > MAX_LIST_BYTES {
            bail!("{ASSEMBLE} is over {MAX_LIST_BYTES} bytes");
        }
        let listed: HashMap<&SafeRelPath, &SumsEntry> =
            entries.iter().map(|entry| (&entry.name, entry)).collect();
        for item in parse_assemble(&text)? {
            let parts = item.part_names()?;
            if let Some(missing) = parts.iter().find(|part| !listed.contains_key(part)) {
                bail!(
                    "{ASSEMBLE} joins {} from {missing}, which {SUMS} does not list",
                    item.base
                );
            }
            joins.push(BulkJoin {
                rel_path: item.base,
                parts,
                verification: verification(item.whole),
            });
        }
    }

    let files = entries
        .iter()
        .filter(|entry| entry.name != assemble_name)
        .map(|entry| {
            Ok(BulkFile {
                object: stage.object(entry.name.as_str())?,
                rel_path: entry.name.clone(),
                verification: verification(entry.digest),
                size: None,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let mut paths: Vec<&SafeRelPath> = entries.iter().map(|entry| &entry.name).collect();
    paths.extend(joins.iter().map(|join| &join.rel_path));
    paths.push(&sums_path);
    check_layout(paths)?;

    run_bulk(fetcher, BulkPlan { files, joins }, out_dir, stage.options).await
}

/// Writes `data` to a locked `<path>.blob-beam.partial`, syncs it and renames it into place
fn write_atomic(path: &Path, data: &[u8]) -> Result<()> {
    let tmp = with_suffix(path, PARTIAL_SUFFIX);
    let mut file = open_locked(&tmp, "download of the same file")?;
    let _tmpfs_guard = crate::writer::reserve_tmpfs_bytes(&file, data.len() as u64)
        .wrap_err_with(|| format!("reserving space for {}", tmp.display()))?;
    file.set_len(0)
        .and_then(|()| file.write_all(data))
        .and_then(|()| file.sync_data())
        .wrap_err_with(|| format!("writing {}", tmp.display()))?;
    std::fs::rename(&tmp, path).wrap_err_with(|| format!("moving {} into place", tmp.display()))?;
    drop(file);
    Ok(())
}

/// Default bulk options for `pull-stage`: 8 large files at once (the `STAGE_JOBS` default)
/// and [`crate::bulk::DEFAULT_SMALL_STREAMS`] small ones
pub fn default_options() -> BulkOptions {
    BulkOptions {
        file_concurrency: NonZeroUsize::new(8).expect("non-zero"),
        ..BulkOptions::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sums_parse_strictly() {
        let hash = Blake3Hex::digest(b"a");
        let good = format!("{hash}  ASSEMBLE\n{hash}  a.bin\n{hash}  sub/b.part-0000\n");
        assert_eq!(parse_sums(&good).unwrap().len(), 3);
        for bad in [
            format!("{hash} a.bin"),
            format!("{hash}  ../a"),
            format!("{hash}  a b"),
            format!("{hash}  a\n\n{hash}  b"),
            format!("{hash}  a\n{hash}  a"),
            format!("{}  a", hash.to_string().to_uppercase()),
            String::new(),
        ] {
            assert!(parse_sums(&bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn assemble_parses_strictly() {
        let hash = Blake3Hex::digest(b"a");
        let entries = parse_assemble(&format!("{hash}  big.bin  2\n")).unwrap();
        assert_eq!(
            entries[0].part_names().unwrap(),
            vec![
                "big.bin.part-0000".parse::<SafeRelPath>().unwrap(),
                "big.bin.part-0001".parse().unwrap()
            ]
        );
        for bad in ["0", "01", "10000", "x", "-1"] {
            assert!(
                parse_assemble(&format!("{hash}  big.bin  {bad}")).is_err(),
                "{bad}"
            );
        }
        assert!(parse_assemble(&format!("{hash}  ../big  1")).is_err());
    }

    #[test]
    fn names_validate() {
        assert!("run-1.a_b".parse::<StageRun>().is_ok());
        assert!(".run".parse::<StageRun>().is_err());
        assert!("a/b".parse::<StageRun>().is_err());
        assert!("staging/".parse::<StagePrefix>().is_ok());
        assert!("".parse::<StagePrefix>().is_ok());
        assert!("a/b/".parse::<StagePrefix>().is_ok());
        for bad in ["../", "/staging/", "a//", "a b/", "./"] {
            assert!(bad.parse::<StagePrefix>().is_err(), "{bad}");
        }
        // runs live at `<prefix><run>/`, so a prefix need not end in '/'
        let prefix: StagePrefix = "cache-".parse().unwrap();
        let run: StageRun = "r1".parse().unwrap();
        assert_eq!(run_root(&prefix, &run).unwrap().as_str(), "cache-r1");
        assert_eq!(
            run_resource(&"d1.cloudfront.net".parse().unwrap(), &prefix, &run),
            "https://d1.cloudfront.net/cache-r1/*"
        );
        assert_eq!(
            run_root(&"a/..".parse().unwrap(), &run).unwrap().as_str(),
            "a/..r1"
        );
        assert_eq!(
            run_resource(
                &"d1.cloudfront.net".parse().unwrap(),
                &"staging/".parse().unwrap(),
                &"r1".parse().unwrap()
            ),
            "https://d1.cloudfront.net/staging/r1/*"
        );
    }
}
