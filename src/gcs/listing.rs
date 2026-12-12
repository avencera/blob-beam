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

    #[cfg(feature = "gcs-grpc")]
    pub(crate) async fn uses_grpc(&self, transport: &Transport) -> Result<bool> {
        transport
            .uses_gcs_grpc(&Auth::from(self.bucket.auth()))
            .await
    }

    #[cfg(feature = "gcs-grpc")]
    pub(crate) async fn grpc_page(
        &self,
        transport: &Transport,
    ) -> Result<(Vec<GcsSnapshot>, Option<String>), AttemptError> {
        let _permit = transport
            .request_permit()
            .await
            .map_err(AttemptError::Fatal)?;
        let grpc = transport
            .gcs(&Auth::from(self.bucket.auth()))
            .await?
            .grpc
            .expect("gRPC mode");
        let token = match &self.next {
            Next::First => "",
            Next::After(token) => token,
            Next::Finished => unreachable!(),
        };
        grpc.list(self.bucket.bucket(), &self.prefix, token).await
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
