//! JSON listing state, scoped to one bucket and prefix

use std::collections::HashSet;

use bytes::Bytes;
use eyre::{Result, bail, eyre};
use http::HeaderMap;
use serde::Deserialize;

use super::http::WireObject;
use super::{GcsBucketTarget, GcsSnapshot};
use crate::retry::AttemptError;
use crate::sigv4::encode_query_component;
use crate::source::Auth;
use crate::transport::{ObjectReply, Transport};

pub(crate) enum GcsPage {
    Http(ObjectReply<Bytes>),
    #[cfg(feature = "gcs-grpc")]
    Grpc(Vec<GcsSnapshot>, Option<String>),
}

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

    pub(crate) async fn fetch_page(
        &self,
        transport: &Transport,
        headers: &HeaderMap,
        limit: usize,
    ) -> Result<GcsPage, AttemptError> {
        let auth = Auth::from(self.bucket.auth());
        let client = transport.gcs(&auth).await?;
        #[cfg(feature = "gcs-grpc")]
        if let Some(grpc) = client.grpc {
            let _permit = transport
                .request_permit()
                .await
                .map_err(AttemptError::Fatal)?;
            let token = match &self.next {
                Next::First => "",
                Next::After(token) => token,
                Next::Finished => unreachable!(),
            };
            let (entries, next) = grpc.list(self.bucket.bucket(), &self.prefix, token).await?;
            return Ok(GcsPage::Grpc(entries, next));
        }
        let mut path = format!(
            "{}/o?prefix={}",
            self.bucket.bucket(),
            encode_query_component(&self.prefix)
        );
        if let Next::After(token) = &self.next {
            path.push_str("&pageToken=");
            path.push_str(&encode_query_component(token));
        }
        let object = client.json(&path).map_err(AttemptError::Fatal)?;
        transport
            .get_bytes(&object, headers, limit)
            .await
            .map(GcsPage::Http)
    }

    pub(crate) fn advance(&mut self, body: &[u8]) -> Result<Vec<GcsSnapshot>> {
        let page: Page = serde_json::from_slice(body)
            .map_err(|_| eyre!("invalid Cloud Storage listing page"))?;
        if page.kind != "storage#objects" {
            bail!("unexpected Cloud Storage listing response");
        }
        let entries = page
            .items
            .into_iter()
            .map(WireObject::snapshot)
            .collect::<Result<_>>()?;
        self.accept(entries, page.next_page_token)
    }

    pub(crate) fn accept(
        &mut self,
        entries: Vec<GcsSnapshot>,
        next: Option<String>,
    ) -> Result<Vec<GcsSnapshot>> {
        for snapshot in &entries {
            let identity = snapshot.identity();
            if &identity.bucket != self.bucket.bucket()
                || !identity.object.as_str().starts_with(&self.prefix)
            {
                bail!("GCS listed an object outside the requested prefix");
            }
        }
        self.next = match next {
            None => Next::Finished,
            Some(token) if token.is_empty() || !self.seen.insert(token.clone()) => {
                bail!("empty or repeated GCS page token")
            }
            Some(token) => Next::After(token),
        };
        Ok(entries)
    }
}
