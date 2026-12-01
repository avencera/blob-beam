//! The run's target and credentials, from a dotenv-style file (the STS env file cloudlease's
//! mint.sh writes) over the process environment
//!
//! Values are secrets: errors name the variable or line number, never a value

use std::collections::HashMap;
use std::fmt;
use std::path::Path;

use blob_beam::sigv4::{AwsCredentials, Secret};
use blob_beam::source::BucketName;
use eyre::{Result, WrapErr, bail, eyre};

/// Where a run writes and how it signs
pub struct Target {
    pub credentials: AwsCredentials,
    pub region: Region,
    pub bucket: BucketName,
    /// `STAGE_PREFIX` (plus `STAGE_RUN` when set) without surrounding slashes, empty when unset
    pub stage_prefix: String,
}

impl fmt::Debug for Target {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Target")
            .field("region", &self.region)
            .field("bucket", &self.bucket)
            .field("stage_prefix", &self.stage_prefix)
            .finish_non_exhaustive()
    }
}

/// An AWS region name such as `us-east-1`
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Region(String);

impl Region {
    pub fn parse(text: &str) -> Result<Self> {
        if text.is_empty()
            || !text
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        {
            bail!("AWS_REGION must be lowercase letters, digits and '-'");
        }
        Ok(Self(text.to_string()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Region {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl Target {
    /// Reads `env_file` (when given) over `process_env`; the file wins, as sourcing it would
    pub fn load(
        env_file: Option<&Path>,
        process_env: &dyn Fn(&str) -> Option<String>,
    ) -> Result<Self> {
        let file = match env_file {
            Some(path) => {
                let text = std::fs::read_to_string(path)
                    .wrap_err_with(|| format!("reading {}", path.display()))?;
                parse_env_file(&text).wrap_err_with(|| format!("parsing {}", path.display()))?
            }
            None => HashMap::new(),
        };
        let lookup = |name: &str| {
            file.get(name)
                .cloned()
                .or_else(|| process_env(name))
                .filter(|value| !value.is_empty())
        };
        let require = |name: &str| {
            lookup(name).ok_or_else(|| {
                eyre!("{name} is not set (pass --env-file <mint.sh env file> or export it)")
            })
        };
        let credentials = AwsCredentials {
            access_key_id: require("AWS_ACCESS_KEY_ID")?,
            secret_access_key: Secret::new(require("AWS_SECRET_ACCESS_KEY")?),
            session_token: lookup("AWS_SESSION_TOKEN").map(Secret::new),
        };
        // mint.sh writes STAGE_REGION and STAGE_RUN alongside STAGE_PREFIX and restricts its STS
        // session policy strictly to `<STAGE_PREFIX><STAGE_RUN>/*`
        // either name in the file beats both in the process environment, so an exported
        // AWS_REGION never points a minted file's credentials at another region
        let in_file = |name: &str| file.get(name).filter(|value| !value.is_empty()).cloned();
        let region_raw = in_file("AWS_REGION")
            .or_else(|| in_file("STAGE_REGION"))
            .or_else(|| lookup("AWS_REGION"))
            .or_else(|| lookup("STAGE_REGION"))
            .ok_or_else(|| {
                eyre!(
                    "AWS_REGION or STAGE_REGION is not set (pass --env-file <mint.sh env file> or export it)"
                )
            })?;
        let region = Region::parse(&region_raw)?;
        let bucket = require("STAGE_BUCKET")?
            .parse()
            .wrap_err("STAGE_BUCKET is not a bucket name")?;
        let prefix_part = lookup("STAGE_PREFIX")
            .unwrap_or_default()
            .trim_matches('/')
            .to_string();
        let run_part = lookup("STAGE_RUN")
            .unwrap_or_default()
            .trim_matches('/')
            .to_string();
        let stage_prefix = match (prefix_part.is_empty(), run_part.is_empty()) {
            (true, true) => String::new(),
            (false, true) => prefix_part,
            (true, false) => run_part,
            (false, false) => format!("{prefix_part}/{run_part}"),
        };
        Ok(Self {
            credentials,
            region,
            bucket,
            stage_prefix,
        })
    }

    /// The run's own prefix: every object it writes lives under here
    pub fn run_prefix(&self, run: &str) -> String {
        if self.stage_prefix.is_empty() {
            format!("blob-beam-bench/{run}")
        } else {
            format!("{}/blob-beam-bench/{run}", self.stage_prefix)
        }
    }
}

/// Parses `NAME=value` lines: blank lines and `#` comments are skipped, `export ` is allowed,
/// values may be single-quoted (literal) or double-quoted (with `\"`, `\\` and `\$` escapes),
/// and unquoted values end at ` #`
fn parse_env_file(text: &str) -> Result<HashMap<String, String>> {
    let mut vars = HashMap::new();
    for (index, line) in text.lines().enumerate() {
        let number = index + 1;
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let line = line.strip_prefix("export ").unwrap_or(line).trim_start();
        let Some((name, raw)) = line.split_once('=') else {
            bail!("line {number} is not NAME=value");
        };
        let name = name.trim_end();
        let valid_name = name
            .bytes()
            .next()
            .is_some_and(|first| first.is_ascii_alphabetic() || first == b'_')
            && name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_');
        if !valid_name {
            bail!("line {number} has an invalid variable name");
        }
        let value = parse_value(raw.trim_start())
            .ok_or_else(|| eyre!("line {number} ({name}) has an unterminated quote"))?;
        vars.insert(name.to_string(), value);
    }
    Ok(vars)
}

fn parse_value(raw: &str) -> Option<String> {
    if let Some(rest) = raw.strip_prefix('\'') {
        return rest.split_once('\'').map(|(value, _)| value.to_string());
    }
    if let Some(rest) = raw.strip_prefix('"') {
        let mut value = String::new();
        let mut chars = rest.chars();
        while let Some(ch) = chars.next() {
            match ch {
                '"' => return Some(value),
                '\\' => match chars.next()? {
                    escaped @ ('"' | '\\' | '$' | '`') => value.push(escaped),
                    other => {
                        value.push('\\');
                        value.push(other);
                    }
                },
                other => value.push(other),
            }
        }
        return None;
    }
    let value = match raw.find(" #") {
        Some(at) => &raw[..at],
        None => raw,
    };
    Some(value.trim_end().to_string())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use blob_beam::sigv4::Secret;

    use super::{Target, parse_env_file};

    #[test]
    fn parses_mint_style_env_files() {
        let text = "# minted\nexport AWS_ACCESS_KEY_ID=ASIAEXAMPLE\nAWS_SECRET_ACCESS_KEY='se/cr+et=='\nAWS_SESSION_TOKEN=\"tok\\\"en\"\n\nAWS_REGION=us-west-2 # comment\nSTAGE_BUCKET=bench-bucket\nSTAGE_PREFIX=/runs/a/\n";
        let vars = parse_env_file(text).expect("parses");
        assert_eq!(vars["AWS_ACCESS_KEY_ID"], "ASIAEXAMPLE");
        assert_eq!(vars["AWS_SECRET_ACCESS_KEY"], "se/cr+et==");
        assert_eq!(vars["AWS_SESSION_TOKEN"], "tok\"en");
        assert_eq!(vars["AWS_REGION"], "us-west-2");

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("sts.env");
        std::fs::write(&path, text).expect("write");
        let process: HashMap<&str, &str> =
            [("AWS_REGION", "eu-west-1"), ("STAGE_BUCKET", "other")].into();
        let target = Target::load(Some(&path), &|name| {
            process.get(name).map(ToString::to_string)
        })
        .expect("loads");
        assert_eq!(target.region.as_str(), "us-west-2");
        assert_eq!(target.bucket.as_str(), "bench-bucket");
        assert_eq!(target.run_prefix("r1"), "runs/a/blob-beam-bench/r1");
        assert_eq!(
            target
                .credentials
                .session_token
                .as_ref()
                .map(Secret::expose),
            Some("tok\"en")
        );
        let debug = format!("{target:?}");
        assert!(
            !debug.contains("se/cr+et") && !debug.contains("ASIAEXAMPLE"),
            "{debug}"
        );

        let mint_env: HashMap<&str, &str> = [
            ("AWS_ACCESS_KEY_ID", "ASIAEXAMPLE"),
            ("AWS_SECRET_ACCESS_KEY", "secret"),
            ("STAGE_REGION", "us-east-1"),
            ("STAGE_BUCKET", "bench-bucket"),
            ("STAGE_PREFIX", "staging/"),
            ("STAGE_RUN", "perf-hillclimb"),
        ]
        .into();
        let mint_target = Target::load(None, &|name| mint_env.get(name).map(ToString::to_string))
            .expect("loads mint.sh env");
        assert_eq!(mint_target.region.as_str(), "us-east-1");
        assert_eq!(
            mint_target.run_prefix("r2"),
            "staging/perf-hillclimb/blob-beam-bench/r2"
        );

        // a minted file's STAGE_REGION beats an exported AWS_REGION
        let minted = dir.path().join("mint.env");
        std::fs::write(
            &minted,
            "AWS_ACCESS_KEY_ID=ASIAEXAMPLE\nAWS_SECRET_ACCESS_KEY=secret\nSTAGE_REGION=us-east-1\nSTAGE_BUCKET=bench-bucket\n",
        )
        .expect("write");
        let exported: HashMap<&str, &str> = [("AWS_REGION", "us-west-2")].into();
        let target = Target::load(Some(&minted), &|name| {
            exported.get(name).map(ToString::to_string)
        })
        .expect("loads");
        assert_eq!(target.region.as_str(), "us-east-1");
    }

    #[test]
    fn errors_name_lines_and_variables_never_values() {
        let err = parse_env_file("A=1\nnot a pair secretvalue\n").expect_err("bad line");
        assert_eq!(err.to_string(), "line 2 is not NAME=value");
        let err = parse_env_file("TOKEN=\"secretvalue\n").expect_err("unterminated");
        assert!(!err.to_string().contains("secretvalue"));

        let missing = Target::load(None, &|name| {
            (name == "AWS_ACCESS_KEY_ID").then(|| "id".to_string())
        })
        .expect_err("no secret");
        assert!(
            missing
                .to_string()
                .starts_with("AWS_SECRET_ACCESS_KEY is not set")
        );
    }
}
