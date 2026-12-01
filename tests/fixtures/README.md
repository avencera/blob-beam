# test-only RSA key pair for CloudFront signing tests; cf-golden-query.txt is pull.sh's sign output for domain d111111abcdef8.cloudfront.net, prefix staging/, run run-1, expires 1767225600, key pair K2JCJMDEHXQW5F, made with the openssl pipeline in pull.sh

sigv4-put-vector.py prints the expected Authorization values in sigv4.rs's `sign_request_matches_botocore_put_vector`, from botocore's S3SigV4Auth and from a stdlib-only implementation of the spec (run with `uv run --no-project --with botocore python -I sigv4-put-vector.py`; checked against botocore 1.44.17)
