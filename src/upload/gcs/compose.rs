//! Bucket eligibility, single-source publication and owned generation cleanup

use bytes::Bytes;
use eyre::{Result, ensure, eyre};
use http::{HeaderMap, StatusCode};
use serde_json::{Value, json};

use super::journal::Record;
use super::{
    Confirmation, Endpoint, GcsInfo, GcsObjectTarget, GcsReceipt, Generation, ObjectReply,
    Publication, RedactedUrl, UploadOutcome, Uploader, WRITE_MARKER_NAME, WriteBody, WriteMethod,
    WriteRequest, encode_query_component, head, resource,
};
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
        && ["retentionPolicy", "objectRetention", "encryption"]
            .iter()
            .all(|key| p.get(key).is_none())
}

pub(super) async fn eligible(
    uploader: &Uploader,
    target: &GcsObjectTarget,
) -> Option<StagingAllowed> {
    let read = uploader
        .transport()
        .gcs(&Auth::from(target.auth()))
        .await
        .ok()?;
    let bucket = target.identity().bucket.as_str();
    let cell = read.client.staging_policy(bucket);
    let read = &read;
    let get = |path: String| async move {
        let object = read.json(&path).ok()?;
        let data = uploader
            .transport()
            .get_bytes(&object, &HeaderMap::new(), 1 << 20)
            .await
            .ok()?
            .into_found()
            .ok()?;
        serde_json::from_slice::<Value>(&data).ok()
    };
    let allowed = cell
        .get_or_init(|| async {
            if !get(bucket.to_owned())
                .await
                .is_some_and(|p| compatible(bucket, &p))
            {
                return false;
            }
            let query = REQUIRED.map(|p| format!("permissions={p}")).join("&");
            let Some(reply) = get(format!("{bucket}/iam/testPermissions?{query}")).await else {
                return false;
            };
            reply["permissions"].as_array().is_some_and(|grants| {
                REQUIRED
                    .iter()
                    .all(|wanted| grants.iter().any(|p| p == wanted))
            })
        })
        .await;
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
) -> Result<Generation> {
    let info = head(uploader, stage, None).await?.into_found()?;
    Ok(owned(&info, record)?.generation)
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
    let req = WriteRequest::new(
        WriteMethod::Delete,
        &url,
        &endpoint.auth,
        WriteBody::empty(),
    );
    let reply = uploader
        .transport()
        .send_write(req)
        .await
        .map_err(|_| eyre!("GCS stage cleanup failed"))?;
    ensure!(
        matches!(reply.status, StatusCode::NO_CONTENT | StatusCode::NOT_FOUND),
        "GCS stage cleanup returned {}",
        reply.status
    );
    Ok(())
}

pub(super) enum Reply {
    Published(UploadOutcome),
    Ambiguous,
    Rejected(StatusCode),
}

pub(super) async fn publish(
    p: &Publication,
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
    let mut req = WriteRequest::new(
        WriteMethod::Post,
        &url,
        &p.endpoint.auth,
        WriteBody::unsigned(Bytes::from(serde_json::to_vec(&body)?)),
    );
    req.headers
        .insert("content-type", "application/json".parse()?);
    let Ok(reply) = p.send_unstoppable(req).await else {
        return Ok(Reply::Ambiguous);
    };
    if reply.status.is_success() {
        let Ok(info) = resource(&reply.body, target, None) else {
            return Ok(Reply::Ambiguous);
        };
        let receipt = owned(&info, record)?;
        return Ok(Reply::Published(UploadOutcome::GcsUploaded {
            receipt,
            confirmed_by: Confirmation::Reply,
        }));
    }
    if reply.status == StatusCode::PRECONDITION_FAILED
        && inspect(&p.uploader, stage, record).await.ok() == Some(generation)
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
