//! The HTTP client: HTTP/1.1 connection per range worker, exact bytes (no decompression), a
//! per-read stall timeout instead of a whole-request timeout, and manual redirects that drop
//! auth when they leave the original origin, never downgrade to `http`, and never carry a
//! signed query to another origin

use std::time::{Duration, SystemTime};

use bytes::Bytes;
use eyre::{Result, WrapErr, bail, eyre};
use http::header::{ACCEPT_ENCODING, AUTHORIZATION, LOCATION, RETRY_AFTER};
use http::{HeaderMap, HeaderValue, Method, StatusCode};

use crate::retry::{AttemptError, is_retryable_status, parse_retry_after};
use crate::sigv4::AmzDate;
use crate::source::{Auth, RemoteObject, StoredCoding};
use crate::types::RedactedUrl;

/// Redirect hops followed before giving up
pub const MAX_REDIRECTS: usize = 10;

/// Headers removed when a redirect leaves the original origin
const CROSS_ORIGIN_STRIP: [&str; 4] = [
    "authorization",
    "x-amz-security-token",
    "x-amz-date",
    "x-amz-content-sha256",
];

/// Client construction settings
#[derive(Clone, Copy, Debug)]
pub struct ClientOptions {
    /// Allow HTTP/2 through ALPN instead of forcing HTTP/1.1 (needs the `http2` feature)
    pub http2: bool,
    /// Upper bound on concurrent connections, used to size the idle pool
    pub max_connections: usize,
    /// The longest wait for response headers or for any single body read
    pub stall_timeout: Duration,
}

/// The shared HTTP client
#[derive(Clone, Debug)]
pub struct HttpClient {
    client: reqwest::Client,
    stall_timeout: Duration,
}

/// A response with the redacted URL of the hop that produced it
#[derive(Debug)]
pub(crate) struct Response {
    pub(crate) inner: reqwest::Response,
    pub(crate) url: RedactedUrl,
}

impl Response {
    pub(crate) fn status(&self) -> StatusCode {
        self.inner.status()
    }

    pub(crate) fn header(&self, name: &str) -> Option<&str> {
        self.inner
            .headers()
            .get(name)
            .and_then(|value| value.to_str().ok())
    }
}

/// Formats a reqwest error and its sources without the URL reqwest would include
pub(crate) fn describe_reqwest(err: reqwest::Error) -> String {
    let err = err.without_url();
    let mut message = err.to_string();
    let mut source = std::error::Error::source(&err);
    while let Some(cause) = source {
        message.push_str(": ");
        message.push_str(&cause.to_string());
        source = cause.source();
    }
    message
}

impl HttpClient {
    /// Builds the client
    pub fn new(options: ClientOptions) -> Result<Self> {
        let builder = reqwest::Client::builder()
            .no_gzip()
            .no_brotli()
            .no_deflate()
            .no_zstd()
            .redirect(reqwest::redirect::Policy::none())
            .pool_max_idle_per_host(options.max_connections.max(32))
            .pool_idle_timeout(Duration::from_secs(90))
            .tcp_keepalive(Duration::from_secs(30))
            .tcp_nodelay(true)
            .connect_timeout(Duration::from_secs(15))
            .user_agent(concat!("blob-fetch/", env!("CARGO_PKG_VERSION")));
        let builder = if options.http2 {
            if !cfg!(feature = "http2") {
                eyre::bail!("--http2 needs blob-fetch built with `--features http2`");
            }
            builder
        } else {
            builder.http1_only()
        };
        Ok(Self {
            client: builder.build().wrap_err("building the HTTP client")?,
            stall_timeout: options.stall_timeout,
        })
    }

    /// The per-read stall timeout
    pub fn stall_timeout(&self) -> Duration {
        self.stall_timeout
    }

    /// Sends `method` to `target` with `headers`, following up to [`MAX_REDIRECTS`] redirects
    ///
    /// Auth is applied on every hop to the original origin and never on another one, and
    /// `Authorization`/`x-amz-*` signing headers never leave the origin; see [`check_redirect`]
    /// for the hops refused outright
    pub(crate) async fn send(
        &self,
        method: Method,
        target: &RemoteObject,
        headers: &HeaderMap,
    ) -> Result<Response, AttemptError> {
        let origin = target.url.origin_key();
        let mut url = target.url.clone();
        let mut method = method;
        for _ in 0..=MAX_REDIRECTS {
            let same_origin = url.origin_key() == origin;
            let mut hop_headers = headers.clone();
            if target.coding == StoredCoding::AcceptGzip {
                hop_headers.insert(ACCEPT_ENCODING, HeaderValue::from_static("gzip"));
            }
            if same_origin {
                apply_auth(&target.auth, &method, &url, &mut hop_headers)
                    .map_err(AttemptError::Fatal)?;
            } else {
                for name in CROSS_ORIGIN_STRIP {
                    hop_headers.remove(name);
                }
            }
            let request = self
                .client
                .request(method.clone(), url.expose().clone())
                .headers(hop_headers);
            let response = match tokio::time::timeout(self.stall_timeout, request.send()).await {
                Err(_) => {
                    return Err(AttemptError::transient(format!(
                        "no response headers from {url} within {:?}",
                        self.stall_timeout
                    )));
                }
                Ok(Err(err)) => {
                    let fatal = err.is_builder();
                    let reason = format!("request to {url} failed: {}", describe_reqwest(err));
                    return Err(if fatal {
                        AttemptError::Fatal(eyre!(reason))
                    } else {
                        AttemptError::transient(reason)
                    });
                }
                Ok(Ok(response)) => response,
            };
            let status = response.status();
            if status.is_redirection() && status != StatusCode::NOT_MODIFIED {
                let Some(location) = response
                    .headers()
                    .get(LOCATION)
                    .and_then(|value| value.to_str().ok())
                else {
                    return Ok(Response {
                        inner: response,
                        url,
                    });
                };
                let next = url.expose().join(location).map_err(|err| {
                    AttemptError::fatal(eyre!("bad redirect Location from {url}: {err}"))
                })?;
                let next = RedactedUrl::from_url(next).map_err(AttemptError::Fatal)?;
                check_redirect(target, &url, &next).map_err(AttemptError::Fatal)?;
                url = next;
                if status == StatusCode::SEE_OTHER && method != Method::HEAD {
                    method = Method::GET;
                }
                continue;
            }
            return Ok(Response {
                inner: response,
                url,
            });
        }
        Err(AttemptError::fatal(eyre!(
            "more than {MAX_REDIRECTS} redirects from {}",
            target.url
        )))
    }

    /// Reads the next body chunk, failing transiently if none arrives within the stall timeout
    pub(crate) async fn next_chunk(
        &self,
        response: &mut Response,
    ) -> Result<Option<Bytes>, AttemptError> {
        match tokio::time::timeout(self.stall_timeout, response.inner.chunk()).await {
            Err(_) => Err(AttemptError::transient(format!(
                "body from {} stalled for {:?}",
                response.url, self.stall_timeout
            ))),
            Ok(Err(err)) => Err(AttemptError::transient(format!(
                "reading body from {} failed: {}",
                response.url,
                describe_reqwest(err)
            ))),
            Ok(Ok(chunk)) => Ok(chunk),
        }
    }

    /// Reads a whole body of at most `limit` bytes
    pub(crate) async fn read_body(
        &self,
        mut response: Response,
        limit: usize,
    ) -> Result<Bytes, AttemptError> {
        let mut body = Vec::new();
        while let Some(chunk) = self.next_chunk(&mut response).await? {
            if body.len() + chunk.len() > limit {
                return Err(AttemptError::fatal(eyre!(
                    "body from {} exceeds {limit} bytes",
                    response.url
                )));
            }
            body.extend_from_slice(&chunk);
        }
        Ok(Bytes::from(body))
    }
}

/// Refuses a redirect from `from` to `to` that would downgrade `https` to `http`, or that would
/// take signature parameters to another origin when the original request carried credentials
/// (a signed query or auth headers), since that hands a still-valid signature to a third party
pub(crate) fn check_redirect(
    original: &RemoteObject,
    from: &RedactedUrl,
    to: &RedactedUrl,
) -> Result<()> {
    if from.expose().scheme() == "https" && to.expose().scheme() != "https" {
        bail!("{from} redirected to {to}, which would downgrade https to http");
    }
    let credentialed = original.url.carries_signature() || !matches!(original.auth, Auth::None);
    if credentialed && to.origin_key() != original.url.origin_key() && to.carries_signature() {
        bail!(
            "{from} redirected to another origin, {to}, with signature parameters in the URL; refusing to pass a signature on"
        );
    }
    Ok(())
}

fn apply_auth(
    auth: &Auth,
    method: &Method,
    url: &RedactedUrl,
    headers: &mut HeaderMap,
) -> Result<()> {
    match auth {
        Auth::None => Ok(()),
        Auth::SigV4(signer) => signer.sign(method.as_str(), url.expose(), headers, &AmzDate::now()),
        Auth::Bearer(token) => {
            let mut value = HeaderValue::from_str(&format!("Bearer {}", token.expose()))
                .map_err(|_| eyre!("bearer token has characters not allowed in a header"))?;
            value.set_sensitive(true);
            headers.insert(AUTHORIZATION, value);
            Ok(())
        }
    }
}

/// Turns an unexpected status into a classified error, reading a short body for S3/GCS error
/// codes and keeping the region hint S3 sends on wrong-region requests
pub(crate) async fn status_error(
    client: &HttpClient,
    response: Response,
    context: &str,
) -> AttemptError {
    let status = response.status();
    let url = response.url.clone();
    let retry_after = response
        .header(RETRY_AFTER.as_str())
        .and_then(|value| parse_retry_after(value, SystemTime::now()));
    let region = response.header("x-amz-bucket-region").map(str::to_string);
    // a HEAD response has an empty body, so this returns at once
    let body = client
        .read_body(response, 16 * 1024)
        .await
        .unwrap_or_default();
    let mut message = format!("{context}: {url} returned {status}");
    if let Some(detail) = error_detail(&body) {
        message.push_str(&format!(" ({detail})"));
    }
    if let Some(region) = region {
        message.push_str(&format!(
            "; the bucket is in region {region}, pass --region {region}"
        ));
    }
    if is_retryable_status(status) {
        AttemptError::Transient {
            reason: message,
            retry_after,
        }
    } else {
        AttemptError::Fatal(eyre!(message))
    }
}

/// Pulls `Code` and `Message` out of an S3/GCS XML error body; never echoes anything else, since
/// `SignatureDoesNotMatch` bodies carry the string to sign. A `Code` outside
/// `[A-Za-z0-9._-]` is dropped, and so is a `Message` that could quote a URL, query or signature
fn error_detail(body: &[u8]) -> Option<String> {
    let text = std::str::from_utf8(body).ok()?;
    let field = |tag: &str| {
        let start = text.find(&format!("<{tag}>"))? + tag.len() + 2;
        let end = start + text[start..].find(&format!("</{tag}>"))?;
        Some(&text[start..end])
    };
    let code = field("Code").filter(|code| {
        !code.is_empty()
            && code.len() <= 64
            && code
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
    })?;
    let message = field("Message").filter(|message| {
        let lower = message.to_ascii_lowercase();
        !["://", "?", "signature=", "x-amz-", "x-goog-"]
            .iter()
            .any(|marker| lower.contains(marker))
    });
    Some(match message {
        Some(message) => {
            let message: String = message
                .chars()
                .filter(|ch| !ch.is_control())
                .take(300)
                .collect();
            format!("{code}: {message}")
        }
        None => code.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_detail_keeps_code_and_message_only() {
        let body = b"<Error><Code>SignatureDoesNotMatch</Code><Message>nope</Message><StringToSign>SECRET</StringToSign></Error>";
        assert_eq!(
            error_detail(body).as_deref(),
            Some("SignatureDoesNotMatch: nope")
        );
        assert_eq!(error_detail(b"plain"), None);
        // a code with odd characters is dropped with its message
        assert_eq!(
            error_detail(b"<Error><Code>Bad Code<x></Code><Message>m</Message></Error>"),
            None
        );
        // a message that could quote a URL or signature is dropped, the code kept
        for message in [
            "see https://h/p",
            "bad query a=b?c",
            "Signature=SECRET was wrong",
            "X-Amz-Credential=AKIA mismatched",
            "x-goog-signature mismatch",
        ] {
            let body =
                format!("<Error><Code>AccessDenied</Code><Message>{message}</Message></Error>");
            assert_eq!(
                error_detail(body.as_bytes()).as_deref(),
                Some("AccessDenied"),
                "{message}"
            );
        }
    }

    #[test]
    fn redirects_never_downgrade_or_pass_signatures_on() {
        let url = |raw: &str| RedactedUrl::parse(raw).unwrap();
        let plain = RemoteObject::plain(url("https://a.example/x"));
        assert!(check_redirect(&plain, &plain.url, &url("http://a.example/x")).is_err());
        assert!(
            check_redirect(&plain, &plain.url, &url("https://b.example/x?Signature=s")).is_ok()
        );

        let signed = RemoteObject::plain(url(
            "https://a.example/x?Policy=p&Signature=s&Key-Pair-Id=k",
        ));
        assert!(
            check_redirect(
                &signed,
                &signed.url,
                &url("https://b.example/x?Policy=p&Signature=s")
            )
            .is_err()
        );
        // the same origin, or another one without the signature, is fine
        assert!(
            check_redirect(
                &signed,
                &signed.url,
                &url("https://a.example/y?Signature=s")
            )
            .is_ok()
        );
        assert!(check_redirect(&signed, &signed.url, &url("https://b.example/x")).is_ok());
        let http_signed = RemoteObject::plain(url("http://a.example/x?X-Amz-Signature=s"));
        assert!(
            check_redirect(
                &http_signed,
                &http_signed.url,
                &url("http://b.example/x?x-amz-signature=s")
            )
            .is_err()
        );
        assert!(check_redirect(&http_signed, &http_signed.url, &url("http://a.example/z")).is_ok());
    }
}
