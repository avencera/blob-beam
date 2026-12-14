//! CloudFront custom-policy URL signing with `ring`, byte-compatible with the query an
//! `openssl dgst -sha256 -sign` pipeline produces for the same key, policy and expiry
//!
//! Signatures are RSASSA-PKCS1-v1_5 over SHA-256 with `Hash-Algorithm=SHA256`, which CloudFront
//! accepts alongside its SHA-1 default. SHA-1 signing is not offered: `ring` only signs with
//! SHA-256 or stronger

use std::fmt;
use std::path::Path;
use std::str::FromStr;
use std::time::{SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use eyre::{Result, WrapErr, bail, eyre};
use ring::rand::SystemRandom;
use ring::signature::{RSA_PKCS1_SHA256, RsaKeyPair};

use crate::sigv4::Secret;

/// CloudFront's URL-safe base64: standard base64 with `+=/` replaced by `-_~`
pub fn cloudfront_base64(bytes: &[u8]) -> String {
    STANDARD
        .encode(bytes)
        .chars()
        .map(|ch| match ch {
            '+' => '-',
            '=' => '_',
            '/' => '~',
            other => other,
        })
        .collect()
}

/// A CloudFront public key ID (`K2JCJMDEHXQW5F`)
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyPairId(String);

impl FromStr for KeyPairId {
    type Err = eyre::Report;

    fn from_str(text: &str) -> Result<Self> {
        if text.is_empty()
            || text.len() > 128
            || !text.bytes().all(|byte| byte.is_ascii_alphanumeric())
        {
            bail!("key pair ID must be letters and digits: {text:?}");
        }
        Ok(Self(text.to_string()))
    }
}

impl fmt::Display for KeyPairId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A signed query string (`Policy=...&Signature=...&Key-Pair-Id=...[&Hash-Algorithm=SHA256]`),
/// as `blob-beam stage-sign <run>` prints it; `Debug` never shows it
#[derive(Clone, PartialEq, Eq)]
pub struct SignedQuery(Secret);

impl SignedQuery {
    /// The query string, for building request URLs only
    pub fn expose(&self) -> &str {
        self.0.expose()
    }
}

impl fmt::Debug for SignedQuery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SignedQuery(<redacted>)")
    }
}

impl FromStr for SignedQuery {
    type Err = eyre::Report;

    /// Accepts a canned (`Expires`) or custom (`Policy`) signed query, with or without a leading
    /// `?` and trailing newline; values must already be URL-safe
    fn from_str(text: &str) -> Result<Self> {
        let query = text.trim().trim_start_matches('?');
        if query.is_empty()
            || !query.bytes().all(|byte| {
                byte.is_ascii_alphanumeric()
                    || matches!(byte, b'-' | b'_' | b'~' | b'.' | b'=' | b'&' | b'%')
            })
        {
            bail!(
                "signed query must be URL-safe name=value pairs, as `blob-beam stage-sign` prints"
            );
        }
        let names: Vec<&str> = query
            .split('&')
            .map(|pair| pair.split_once('=').map_or(pair, |(name, _)| name))
            .collect();
        let has = |name: &str| names.contains(&name);
        if !(has("Signature") && has("Key-Pair-Id") && (has("Policy") || has("Expires"))) {
            bail!("signed query needs Signature, Key-Pair-Id and Policy or Expires");
        }
        Ok(Self(Secret::new(query)))
    }
}

/// Signs custom-policy URLs with one RSA key
pub struct CloudFrontSigner {
    key_pair_id: KeyPairId,
    key: RsaKeyPair,
}

impl fmt::Debug for CloudFrontSigner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CloudFrontSigner")
            .field("key_pair_id", &self.key_pair_id)
            .finish_non_exhaustive()
    }
}

impl CloudFrontSigner {
    /// Loads an unencrypted RSA key from PEM: PKCS#8 (`PRIVATE KEY`, what OpenSSL 3's `genrsa`
    /// writes) or PKCS#1 (`RSA PRIVATE KEY`)
    pub fn from_pem(pem: &str, key_pair_id: KeyPairId) -> Result<Self> {
        Ok(Self {
            key_pair_id,
            key: rsa_key_from_pem(pem)?,
        })
    }

    /// Reads [`CloudFrontSigner::from_pem`] input from a file
    pub fn from_pem_file(path: &Path, key_pair_id: KeyPairId) -> Result<Self> {
        let pem = std::fs::read_to_string(path)
            .wrap_err_with(|| format!("cannot read {}", path.display()))?;
        Self::from_pem(&pem, key_pair_id)
    }

    /// The RSA public key (PKCS#1 DER), for verifying signatures
    pub fn public_key_der(&self) -> &[u8] {
        use ring::signature::KeyPair;
        self.key.public_key().as_ref()
    }

    /// A CloudFront custom policy: one `Resource` with a `DateLessThan` expiry
    pub fn custom_policy(resource: &str, expires_epoch: u64) -> String {
        format!(
            r#"{{"Statement":[{{"Resource":"{resource}","Condition":{{"DateLessThan":{{"AWS:EpochTime":{expires_epoch}}}}}}}]}}"#
        )
    }

    /// `Policy=...&Signature=...&Key-Pair-Id=...&Hash-Algorithm=SHA256` for `resource`
    pub fn sign_query(&self, resource: &str, expires_epoch: u64) -> Result<SignedQuery> {
        let policy = Self::custom_policy(resource, expires_epoch);
        let mut signature = vec![0u8; self.key.public().modulus_len()];
        self.key
            .sign(
                &RSA_PKCS1_SHA256,
                &SystemRandom::new(),
                policy.as_bytes(),
                &mut signature,
            )
            .map_err(|_| eyre!("RSA signing failed"))?;
        Ok(SignedQuery(Secret::new(format!(
            "Policy={}&Signature={}&Key-Pair-Id={}&Hash-Algorithm=SHA256",
            cloudfront_base64(policy.as_bytes()),
            cloudfront_base64(&signature),
            self.key_pair_id
        ))))
    }

    /// Signs `resource` to expire `hours` from now
    pub fn sign_for_hours(&self, resource: &str, hours: u64) -> Result<SignedQuery> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        self.sign_query(resource, now + hours * 3600)
    }
}

/// Loads an unencrypted RSA key from PEM: PKCS#8 (`PRIVATE KEY`) or PKCS#1
/// (`RSA PRIVATE KEY`); errors never quote the key
pub(crate) fn rsa_key_from_pem(pem: &str) -> Result<RsaKeyPair> {
    let (format, der) = decode_pem(pem)?;
    match format {
        KeyFormat::Pkcs8 => {
            RsaKeyPair::from_pkcs8(&der).map_err(|err| eyre!("bad PKCS#8 RSA key: {err}"))
        }
        KeyFormat::Pkcs1 => {
            RsaKeyPair::from_der(&der).map_err(|err| eyre!("bad PKCS#1 RSA key: {err}"))
        }
    }
}

enum KeyFormat {
    Pkcs8,
    Pkcs1,
}

fn decode_pem(pem: &str) -> Result<(KeyFormat, Vec<u8>)> {
    let mut lines = pem
        .lines()
        .map(str::trim)
        .skip_while(|line| !line.starts_with("-----BEGIN "));
    let begin = lines.next().ok_or_else(|| eyre!("no PEM block found"))?;
    let (format, end) = match begin {
        "-----BEGIN PRIVATE KEY-----" => (KeyFormat::Pkcs8, "-----END PRIVATE KEY-----"),
        "-----BEGIN RSA PRIVATE KEY-----" => (KeyFormat::Pkcs1, "-----END RSA PRIVATE KEY-----"),
        _ => bail!("unsupported PEM block; need an unencrypted RSA PRIVATE KEY or PRIVATE KEY"),
    };
    let mut body = String::new();
    for line in lines.by_ref() {
        if line == end {
            // the decode error names an offending byte of the key, so it is dropped
            let der = STANDARD
                .decode(body.as_bytes())
                .map_err(|_| eyre!("PEM body is not base64"))?;
            return Ok((format, der));
        }
        if line.contains(':') {
            bail!("encrypted PEM keys are not supported");
        }
        body.push_str(line);
    }
    bail!("PEM block has no matching end line")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unknown_pem_labels_are_rejected_before_reading_the_body() {
        for body in ["", "YWJj\n-----END KEYMATERIAL-----", "not: a key"] {
            let pem = format!("-----BEGIN KEYMATERIAL-----\n{body}");
            let error = rsa_key_from_pem(&pem).unwrap_err().to_string();
            assert!(error.contains("unsupported PEM block"));
            assert!(!error.contains("KEYMATERIAL"));
        }
    }

    #[test]
    fn base64_matches_tr_mapping() {
        assert_eq!(cloudfront_base64(&[0xfb, 0xff]), "-~8_");
        assert_eq!(cloudfront_base64(&[0xff, 0xff, 0xfe]), "~~~-");
    }

    #[test]
    fn signed_query_parsing() {
        let query: SignedQuery = "Policy=abc&Signature=x-_~&Key-Pair-Id=K1&Hash-Algorithm=SHA256\n"
            .parse()
            .unwrap();
        assert_eq!(
            query.expose(),
            "Policy=abc&Signature=x-_~&Key-Pair-Id=K1&Hash-Algorithm=SHA256"
        );
        assert_eq!(format!("{query:?}"), "SignedQuery(<redacted>)");
        assert!("Signature=x&Key-Pair-Id=K".parse::<SignedQuery>().is_err());
        assert!(
            "Policy=a b&Signature=x&Key-Pair-Id=K"
                .parse::<SignedQuery>()
                .is_err()
        );
    }
}
