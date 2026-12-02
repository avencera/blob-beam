#!/usr/bin/env bash
# Builds the real-S3 benchmark binary, blob-beam's s3-bench example at a commit (default HEAD),
# with Docker Buildx in an ubuntu:24.04 image. The source is exported with `git archive`,
# so the checkout is not touched and the binary is exactly the committed code. Writes the
# binary, SHA256SUMS and build-info.json to <out-dir> and prints its sha256.
#
#   bench/build-binaries.sh <out-dir> [blob-beam-ref]
#
# Environment: WORK_ROOT for the source export (default ~/.cache/blob-beam-s3-bench), JOBS
# (cargo -j, default 16)
set -euo pipefail

out=${1:?usage: build-binaries.sh <out-dir> [blob-beam-ref]}
bb_ref=${2:-HEAD}
here=$(cd "$(dirname "$0")/.." && pwd)
work_root=${WORK_ROOT:-$HOME/.cache/blob-beam-s3-bench}

bb_sha=$(git -C "$here" rev-parse --verify "$bb_ref^{commit}")

mkdir -p "$work_root" "$out"
work=$(mktemp -d "$work_root/src.XXXXXX")
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/blob-beam"
git -C "$here" archive "$bb_sha" | tar -x -C "$work/blob-beam"

docker buildx build -f "$here/bench/Dockerfile.build" --target export \
	--build-context "src=$work" --build-arg "JOBS=${JOBS:-16}" \
	--output "type=local,dest=$out" "$here/bench"

(cd "$out" && sha256sum s3-bench | tee SHA256SUMS)
printf '{"blob_beam":"%s","rustc":"%s"}\n' "$bb_sha" "$(cat "$out/rustc-version")" >"$out/build-info.json"
cat "$out/build-info.json"
echo "s3-bench links: $(objdump -p "$out/s3-bench" | awk '/NEEDED/ { printf "%s ", $2 }')"
