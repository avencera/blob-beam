# Test fixtures

`cf-test-pkcs8.pem` and `cf-test-pkcs1.pem` are one test-only RSA key pair, in PKCS#8 and
PKCS#1 PEM, for the CloudFront signing tests. `cf-test-other-pkcs8.pem` is an unrelated
test-only key, whose signatures the tests expect to be refused. Never use any of them for
anything else.

`cf-golden-query.txt` is the signed query OpenSSL produces with that key for domain
`d111111abcdef8.cloudfront.net`, prefix `staging/`, run `run-1`, expiry `1767225600` and key
pair `K2JCJMDEHXQW5F`. `signing_matches_openssl_golden_output_for_both_key_formats` checks that
`CloudFrontSigner` produces the same bytes. It was made with (no trailing newline):

```sh
url_base64() { openssl base64 -A | tr '+=/' '-_~'; }
policy='{"Statement":[{"Resource":"https://d111111abcdef8.cloudfront.net/staging/run-1/*","Condition":{"DateLessThan":{"AWS:EpochTime":1767225600}}}]}'
printf 'Policy=%s&Signature=%s&Key-Pair-Id=%s&Hash-Algorithm=SHA256' \
  "$(printf '%s' "$policy" | url_base64)" \
  "$(printf '%s' "$policy" | openssl dgst -sha256 -sign cf-test-pkcs8.pem | url_base64)" \
  K2JCJMDEHXQW5F
```

`sigv4-put-vector.py`, in the git repository but not the published crate, prints the expected
`Authorization` values in `sigv4.rs`'s `sign_request_matches_botocore_put_vector`, from
botocore's `S3SigV4Auth` and from a stdlib-only implementation of the spec. Run it with
`uv run --no-project --with botocore python -I sigv4-put-vector.py`; it was checked against
botocore 1.44.17.
