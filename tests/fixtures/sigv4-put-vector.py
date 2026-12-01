# independent SigV4 vectors for blob-beam's sign_request, from botocore's S3SigV4Auth
# and from a from-scratch stdlib implementation of the spec
import datetime, hashlib, hmac
from unittest import mock

from botocore.auth import S3SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.config import Config
from botocore.credentials import Credentials

URL = "https://examplebucket.s3.amazonaws.com/photos/a%20b.jpg?partNumber=3&uploadId=VXBsb2FkSUQ"
BODY = b"hello multipart part three\n"
HEADERS = {
    "x-amz-meta-blake3": "af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262",
    "x-amz-meta-note": "  two   spaces  inside ",
    "x-amz-checksum-crc64nvme": "rosUhgp5mIg=",
    "x-amz-checksum-type": "FULL_OBJECT",
    "if-none-match": "*",
}
AKID, SECRET, TOKEN = "AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", "SESSIONTOKEN"
WHEN = datetime.datetime(2013, 5, 24, 0, 0, 0)


def botocore_sign(payload_hash):
    req = AWSRequest(method="PUT", url=URL, data=BODY, headers=dict(HEADERS))
    # botocore decides signed vs unsigned from this context flag
    req.context["client_config"] = Config(
        s3={"payload_signing_enabled": payload_hash != "UNSIGNED-PAYLOAD"}
    )
    auth = S3SigV4Auth(Credentials(AKID, SECRET, TOKEN), "s3", "us-east-1")
    # add_auth's steps with a fixed timestamp instead of the clock
    req.context["timestamp"] = WHEN.strftime("%Y%m%dT%H%M%SZ")
    auth._modify_request_before_signing(req)
    assert req.headers["X-Amz-Content-SHA256"] == payload_hash, req.headers["X-Amz-Content-SHA256"]
    canonical = auth.canonical_request(req)
    signature = auth.signature(auth.string_to_sign(req, canonical), req)
    auth._inject_signature_to_request(req, signature)
    return req.headers["Authorization"], canonical


def stdlib_sign(payload_hash):
    amz_date, date = "20130524T000000Z", "20130524"
    headers = {k.lower(): " ".join(v.split()) for k, v in HEADERS.items()}
    headers.update({
        "host": "examplebucket.s3.amazonaws.com",
        "x-amz-content-sha256": payload_hash,
        "x-amz-date": amz_date,
        "x-amz-security-token": TOKEN,
    })
    names = sorted(headers)
    canonical = "\n".join([
        "PUT",
        "/photos/a%20b.jpg",
        "partNumber=3&uploadId=VXBsb2FkSUQ",
        "".join(f"{n}:{headers[n]}\n" for n in names),
        ";".join(names),
        payload_hash,
    ])
    scope = f"{date}/us-east-1/s3/aws4_request"
    sts = "\n".join(["AWS4-HMAC-SHA256", amz_date, scope, hashlib.sha256(canonical.encode()).hexdigest()])
    key = ("AWS4" + SECRET).encode()
    for part in (date, "us-east-1", "s3", "aws4_request"):
        key = hmac.new(key, part.encode(), hashlib.sha256).digest()
    sig = hmac.new(key, sts.encode(), hashlib.sha256).hexdigest()
    return f"AWS4-HMAC-SHA256 Credential={AKID}/{scope}, SignedHeaders={';'.join(names)}, Signature={sig}", canonical


for label, payload in [("unsigned", "UNSIGNED-PAYLOAD"), ("sha256", hashlib.sha256(BODY).hexdigest())]:
    boto_auth, boto_canonical = botocore_sign(payload)
    std_auth, std_canonical = stdlib_sign(payload)
    print(f"== {label} payload={payload}")
    print("botocore:", boto_auth)
    print("stdlib:  ", std_auth)
    print("agree:", boto_auth == std_auth)
    if boto_auth != std_auth:
        print(boto_canonical)
        print("---")
        print(std_canonical)
