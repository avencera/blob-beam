//! JSON listing state, scoped to one bucket and prefix

use std::collections::HashSet;

use eyre::{Result, bail, eyre};
use serde::Deserialize;

use super::http::WireObject;
use super::{GcsBucketTarget, GcsSnapshot};
use crate::retry::AttemptError;
use crate::sigv4::encode_query_component;
use crate::source::{Auth, RemoteObject};
use crate::transport::Transport;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Page {
    kind: String,
    #[serde(default)]
    items: Vec<WireObject>,
    #[serde(default, deserialize_with = "page_token")]
    next_page_token: Option<String>,
}

// an explicit null is a malformed cursor, only omission means the last page
fn page_token<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    String::deserialize(deserializer).map(Some)
}

pub(crate) struct GcsCursor {
    bucket: GcsBucketTarget,
    prefix: String,
    next: Next,
    seen: HashSet<String>,
}

enum Next {
    First,
    After(String),
    Finished,
}

impl GcsCursor {
    pub(crate) fn new(bucket: GcsBucketTarget, prefix: &str) -> Self {
        Self {
            bucket,
            prefix: prefix.into(),
            next: Next::First,
            seen: HashSet::new(),
        }
    }

    pub(crate) fn finished(&self) -> bool {
        matches!(self.next, Next::Finished)
    }

    pub(crate) async fn request(
        &self,
        transport: &Transport,
    ) -> Result<RemoteObject, AttemptError> {
        let auth = Auth::from(self.bucket.auth());
        let client = transport.gcs(&auth).await?;
        let mut path = format!(
            "{}/o?prefix={}",
            self.bucket.bucket(),
            encode_query_component(&self.prefix)
        );
        if let Next::After(token) = &self.next {
            path.push_str("&pageToken=");
            path.push_str(&encode_query_component(token));
        }
        client.json(&path).map_err(AttemptError::Fatal)
    }

    pub(crate) fn advance(&mut self, body: &[u8]) -> Result<Vec<GcsSnapshot>> {
        let page: Page = serde_json::from_slice(body)
            .map_err(|_| eyre!("invalid Cloud Storage listing page"))?;
        if page.kind != "storage#objects" {
            bail!("unexpected Cloud Storage listing response");
        }
        let mut entries = Vec::with_capacity(page.items.len());
        for item in page.items {
            let snapshot = item.snapshot()?;
            let identity = snapshot.identity();
            if &identity.bucket != self.bucket.bucket()
                || !identity.object.as_str().starts_with(&self.prefix)
            {
                bail!("GCS listed an object outside the requested prefix");
            }
            entries.push(snapshot);
        }
        self.next = match page.next_page_token {
            None => Next::Finished,
            Some(token) if token.is_empty() || !self.seen.insert(token.clone()) => {
                bail!("empty or repeated GCS page token")
            }
            Some(token) => Next::After(token),
        };
        Ok(entries)
    }
}
