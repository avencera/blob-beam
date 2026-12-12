//! Bucket eligibility, single-source publication and owned generation cleanup

use std::time::{Duration, Instant};

use bytes::Bytes;
use eyre::{Result, ensure, eyre};
use http::{HeaderMap, StatusCode};
use serde_json::{Value, json};

use super::journal::Record;
use super::{
    Confirmation, Endpoint, GcsInfo, GcsObjectTarget, GcsReceipt, Generation, ObjectReply, Post,
    Publication, RedactedUrl, UploadOutcome, Uploader, WRITE_MARKER_NAME, WriteBody, WriteMethod,
    WriteRequest, encode_query_component, head, resource,
};
use crate::retry::{AttemptError, is_retryable_status, retry};
use crate::source::Auth;

const REQUIRED: [&str; 3] = [
    "storage.objects.create",
    "storage.objects.get",
    "storage.objects.delete",
];

pub(super) struct StagingAllowed(());

fn compatible(bucket: &str, p: &Value) -> bool {
    let off = |key: &str| {
        p.get(key)
            .is_none_or(|v| v.get("enabled") == Some(&Value::Bool(false)))
    };
    p["name"] == bucket
        && p["storageClass"] == "STANDARD"
        && p.get("softDeletePolicy")
            .is_some_and(|policy| policy["retentionDurationSeconds"] == "0")
        && p.get("defaultEventBasedHold").is_none_or(|v| v == false)
        && off("versioning")
        && off("autoclass")
        && off("hierarchicalNamespace")
        && ["retentionPolicy", "objectRetention", "encryption"]
            .iter()
            .all(|key| p.get(key).is_none())
}

const STAGING_POLICY_TTL: Duration = Duration::from_secs(60);

pub(super) async fn eligible(
    uploader: &Uploader,
    target: &GcsObjectTarget,
    reprobe_denied: bool,
) -> Option<StagingAllowed> {
    let read = uploader
        .transport()
        .gcs(&Auth::from(target.auth()))
        .await
        .ok()?;
    let bucket = target.identity().bucket.as_str();
    let cell = read.client.staging_policy(bucket);
    let mut cached = cell.lock().await;
    if let Some((allowed, checked_at)) = *cached
        && checked_at.elapsed() < STAGING_POLICY_TTL
        && (allowed || !reprobe_denied)
    {
        return allowed.then_some(StagingAllowed(()));
    }
    let read = &read;
    let get = |path: String| async move {
        let object = read.json(&path)?;
        let headers = HeaderMap::new();
        let data = retry(
            &uploader.config().retry,
            |_| {},
            |_| uploader.transport().get_bytes(&object, &headers, 1 << 20),
        )
        .await?;
        // denied or absent is definitive, a transient probe must leave the cache unchanged
        match data {
            ObjectReply::Found(bytes) => {
                Ok::<_, eyre::Report>(serde_json::from_slice::<Value>(&bytes)?)
            }
            ObjectReply::Forbidden(_) | ObjectReply::Missing(_) => Ok(Value::Null),
        }
    };
    let probe = async {
        if !compatible(bucket, &get(bucket.to_owned()).await?) {
            return Ok::<_, eyre::Report>(false);
        }
        let query = REQUIRED.map(|p| format!("permissions={p}")).join("&");
        let reply = get(format!("{bucket}/iam/testPermissions?{query}")).await?;
        Ok(reply["permissions"].as_array().is_some_and(|grants| {
            REQUIRED
                .iter()
                .all(|wanted| grants.iter().any(|p| p == wanted))
        }))
    };
    let allowed = probe.await.ok()?;
    *cached = Some((allowed, Instant::now()));
    allowed.then_some(StagingAllowed(()))
}

fn owned(info: &GcsInfo, record: &Record) -> Result<GcsReceipt> {
    ensure!(
        info.metadata.get(WRITE_MARKER_NAME).map(String::as_str) == Some(record.marker.as_str()),
        "GCS staging owner changed"
    );
    let (len, crc) = record.proof()?;
    info.receipt()?.verify(len, crc)
}

pub(super) async fn inspect(
    uploader: &Uploader,
    stage: &GcsObjectTarget,
    record: &Record,
) -> Result<Option<Generation>> {
    match head(uploader, stage, None).await? {
        ObjectReply::Missing(_) => Ok(None),
        reply => Ok(Some(owned(&reply.into_found()?, record)?.generation)),
    }
}

pub(super) async fn cleanup(
    uploader: &Uploader,
    stage: &GcsObjectTarget,
    record: &Record,
    generation: Generation,
) -> Result<()> {
    ensure!(
        record.staged() && record.key() != stage.identity().object.as_str(),
        "refusing to delete a GCS destination"
    );
    match head(uploader, stage, Some(generation)).await? {
        ObjectReply::Missing(_) => return Ok(()),
        reply => ensure!(
            owned(&reply.into_found()?, record)?.generation == generation,
            "GCS source generation changed"
        ),
    }
    let endpoint = Endpoint::new(uploader, stage).await?;
    let id = stage.identity();
    let url = RedactedUrl::parse(&format!(
        "{}/storage/v1/b/{}/o/{}?generation={generation}&ifGenerationMatch={generation}",
        endpoint.origin,
        id.bucket,
        encode_query_component(id.object.as_str())
    ))?;
    retry(
        &uploader.config().retry,
        |_| {},
        |_| async {
            let req = WriteRequest::new(
                WriteMethod::Delete,
                &url,
                &endpoint.auth,
                WriteBody::empty(),
            );
            let reply = uploader.transport().send_write(req).await?;
            match reply.status {
                StatusCode::NO_CONTENT | StatusCode::NOT_FOUND => Ok(()),
                status if is_retryable_status(status) || reply.has_transient_token_error() => {
                    Err(AttemptError::transient("GCS stage cleanup failed"))
                }
                status => Err(AttemptError::fatal(eyre!(
                    "GCS stage cleanup returned {status}"
                ))),
            }
        },
    )
    .await
    .map_err(crate::retry::GaveUp::into_report)
}

pub(super) enum Reply {
    Published(UploadOutcome),
    Ambiguous,
    Rejected(StatusCode),
    Deferred(StatusCode),
    Unsent(eyre::Report),
}

pub(super) async fn publish(
    p: &mut Publication,
    permit: &StagingAllowed,
    stage: &GcsObjectTarget,
    generation: Generation,
    record: &Record,
) -> Result<Reply> {
    let StagingAllowed(()) = permit;
    let target = &p.plan.target;
    let id = target.identity();
    let guard = p
        .plan
        .condition()
        .wire()
        .ok_or_else(|| eyre!("missing GCS compose precondition"))?;
    let url = RedactedUrl::parse(&format!(
        "{}/storage/v1/b/{}/o/{}/compose?ifGenerationMatch={guard}",
        p.endpoint.origin,
        id.bucket,
        encode_query_component(id.object.as_str())
    ))?;
    let pin = generation.to_string();
    let body = json!({"sourceObjects":[{"name":stage.identity().object.as_str(),"generation":pin,"objectPreconditions":{"ifGenerationMatch":pin}}],
        "destination":p.destination(),"deleteSourceObjects":true});
    let mut headers = HeaderMap::new();
    headers.insert("content-type", "application/json".parse()?);
    let reply = match p
        .post(
            &url,
            headers,
            WriteBody::unsigned(Bytes::from(serde_json::to_vec(&body)?)),
        )
        .await
    {
        Post::Response(reply) => reply,
        Post::Deferred(status) => return Ok(Reply::Deferred(status)),
        Post::Unsent(err) => return Ok(Reply::Unsent(err)),
        Post::Ambiguous => return Ok(Reply::Ambiguous),
    };
    if reply.status.is_success() {
        let Ok(info) = resource(&reply.body, &p.plan.target, None) else {
            return Ok(Reply::Ambiguous);
        };
        let receipt = owned(&info, record)?;
        return Ok(Reply::Published(UploadOutcome::GcsUploaded {
            receipt,
            confirmed_by: Confirmation::Reply,
        }));
    }
    if reply.status == StatusCode::PRECONDITION_FAILED
        && inspect(&p.uploader, stage, record).await.ok().flatten() == Some(generation)
    {
        return Ok(Reply::Published(UploadOutcome::Conflict));
    }
    if reply.status.is_server_error() || reply.status == StatusCode::REQUEST_TIMEOUT {
        return Ok(Reply::Ambiguous);
    }
    Ok(Reply::Rejected(reply.status))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn staging_requires_known_standard_cleanup_policy() {
        let policy = json!({"name":"bucket","storageClass":"STANDARD","softDeletePolicy":{"retentionDurationSeconds":"0"}});
        assert!(compatible("bucket", &policy));
        for (key, value) in [
            ("storageClass", json!("NEARLINE")),
            (
                "softDeletePolicy",
                json!({"retentionDurationSeconds":"604800"}),
            ),
            ("versioning", json!({"enabled":true})),
            ("autoclass", json!({"enabled":true})),
            ("hierarchicalNamespace", json!({"enabled":true})),
            ("retentionPolicy", json!({})),
            ("defaultEventBasedHold", json!(true)),
            ("objectRetention", json!({})),
            ("encryption", json!({})),
            ("softDeletePolicy", json!({})),
        ] {
            let mut p = policy.clone();
            p[key] = value;
            assert!(!compatible("bucket", &p), "{key}");
        }
        assert!(!compatible("bucket", &Value::Null));
        assert!(!compatible("bucket", &json!({"error":{"code":403}})));
        let mut missing = policy.clone();
        missing.as_object_mut().unwrap().remove("softDeletePolicy");
        assert!(!compatible("bucket", &missing));
    }
}
