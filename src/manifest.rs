//! The JSON download manifest (`version: 1`)
//!
//! ```json
//! {
//!   "version": 1,
//!   "files": [
//!     { "source": "s3://bucket/key", "rel_path": "a/b.bin", "blake3": "<64 hex>", "size": 123 },
//!     { "source": "https://host/x?sig=...", "rel_path": "x.part-0000", "sha256": "<64 hex>" }
//!   ],
//!   "assemble": [
//!     { "rel_path": "x", "parts": ["x.part-0000", "x.part-0001"], "blake3": "<64 hex>" }
//!   ]
//! }
//! ```

use std::path::Path;

use eyre::{Result, WrapErr, bail};
use serde::Deserialize;

use crate::bulk::{BulkFile, BulkJoin, BulkPlan};
use crate::engine::Verification;
use crate::source::{ObjectSource, SourceResolver};
use crate::types::{Blake3Hex, ExpectedDigest, SafeRelPath, Sha256Hex};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawManifest {
    version: u32,
    files: Vec<RawFile>,
    #[serde(default)]
    assemble: Vec<RawAssemble>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawFile {
    source: String,
    rel_path: SafeRelPath,
    sha256: Option<Sha256Hex>,
    blake3: Option<Blake3Hex>,
    size: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawAssemble {
    rel_path: SafeRelPath,
    parts: Vec<SafeRelPath>,
    sha256: Option<Sha256Hex>,
    blake3: Option<Blake3Hex>,
}

/// One manifest file entry
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ManifestFile {
    /// Where from
    pub source: ObjectSource,
    /// Where to, under the output directory
    pub rel_path: SafeRelPath,
    /// The digest it must match, if any
    pub digest: Option<ExpectedDigest>,
    /// Its size, if known
    pub size: Option<u64>,
}

/// One manifest join entry
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ManifestJoin {
    /// The joined file
    pub rel_path: SafeRelPath,
    /// Its parts, in order
    pub parts: Vec<SafeRelPath>,
    /// The digest the joined file must match, if any
    pub digest: Option<ExpectedDigest>,
}

/// A parsed manifest
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Manifest {
    /// Files to download
    pub files: Vec<ManifestFile>,
    /// Files to join from parts
    pub assemble: Vec<ManifestJoin>,
}

impl Manifest {
    /// Parses manifest JSON
    pub fn parse(text: &str) -> Result<Self> {
        let raw: RawManifest = serde_json::from_str(text).wrap_err("invalid manifest")?;
        if raw.version != 1 {
            bail!("unsupported manifest version {}; expected 1", raw.version);
        }
        let files = raw
            .files
            .into_iter()
            .map(|file| {
                Ok(ManifestFile {
                    source: file
                        .source
                        .parse()
                        .wrap_err_with(|| format!("source of {}", file.rel_path))?,
                    digest: ExpectedDigest::from_options(file.sha256, file.blake3)
                        .wrap_err_with(|| format!("entry {}", file.rel_path))?,
                    rel_path: file.rel_path,
                    size: file.size,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let assemble = raw
            .assemble
            .into_iter()
            .map(|join| {
                Ok(ManifestJoin {
                    digest: ExpectedDigest::from_options(join.sha256, join.blake3)
                        .wrap_err_with(|| format!("assemble entry {}", join.rel_path))?,
                    rel_path: join.rel_path,
                    parts: join.parts,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Self { files, assemble })
    }

    /// Reads and parses a manifest file
    pub fn load(path: &Path) -> Result<Self> {
        Self::parse(
            &std::fs::read_to_string(path)
                .wrap_err_with(|| format!("reading {}", path.display()))?,
        )
    }

    /// Resolves each source and optionally checks manifest digests, always retaining GCS CRC32C
    pub fn plan(&self, resolver: &SourceResolver, verify: bool) -> Result<BulkPlan> {
        let check = |digest: &Option<ExpectedDigest>| match (verify, digest) {
            (true, Some(digest)) => Verification::Digest(*digest),
            _ => Verification::None,
        };
        Ok(BulkPlan {
            files: self
                .files
                .iter()
                .map(|file| {
                    Ok(BulkFile {
                        object: resolver.resolve(&file.source)?,
                        rel_path: file.rel_path.clone(),
                        verification: check(&file.digest),
                        size: file.size,
                    })
                })
                .collect::<Result<_>>()?,
            joins: self
                .assemble
                .iter()
                .map(|join| BulkJoin {
                    rel_path: join.rel_path.clone(),
                    parts: join.parts.clone(),
                    verification: check(&join.digest),
                })
                .collect(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_and_rejects() {
        let blake = Blake3Hex::digest(b"x").to_string();
        let text = format!(
            r#"{{"version":1,"files":[{{"source":"s3://b/k","rel_path":"a/k","blake3":"{blake}","size":1}}],
               "assemble":[{{"rel_path":"j","parts":["a/k"],"blake3":"{blake}"}}]}}"#
        );
        let manifest = Manifest::parse(&text).unwrap();
        assert_eq!(manifest.files[0].size, Some(1));
        assert!(matches!(
            manifest.assemble[0].digest,
            Some(ExpectedDigest::Blake3(_))
        ));

        for bad in [
            r#"{"version":2,"files":[]}"#,
            r#"{"version":1,"files":[{"source":"s3://b/k","rel_path":"../x"}]}"#,
            r#"{"version":1,"files":[{"source":"s3://b/k","rel_path":"x","extra":1}]}"#,
            r#"{"version":1,"files":[{"source":"ftp://b/k","rel_path":"x"}]}"#,
            r#"{"version":1,"files":[{"source":"s3://b/k","rel_path":"x","sha256":"ABC"}]}"#,
        ] {
            assert!(Manifest::parse(bad).is_err(), "{bad}");
        }
        let both = format!(
            r#"{{"version":1,"files":[{{"source":"s3://b/k","rel_path":"x","blake3":"{blake}","sha256":"{}"}}]}}"#,
            Sha256Hex::digest(b"x")
        );
        assert!(Manifest::parse(&both).is_err());
    }
}
