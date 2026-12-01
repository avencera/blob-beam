#!/usr/bin/env bash
# Builds the two P4 benchmark binaries with Docker Buildx in an ubuntu:24.04 image on `code`:
#   s3-bench      blob-beam's example at a blob-beam commit (default HEAD)
#   spark-pm-ref  spark-pm's put_tree at a spark-harness commit (default 5166881)
# Both sources are exported with `git archive`, so neither checkout is touched and the
# binaries are exactly the committed code. Writes the binaries, SHA256SUMS and
# build-info.json to <out-dir> and prints each binary's sha256.
#
#   bench/build-binaries.sh <out-dir> [blob-beam-ref] [spark-harness-ref]
#
# Environment: SPARK_HARNESS (default ~/code/spark-harness), WORK_ROOT for the source export
# (default ~/.cache/blob-beam-p4), JOBS (cargo -j, default 16)
set -euo pipefail

out=${1:?usage: build-binaries.sh <out-dir> [blob-beam-ref] [spark-harness-ref]}
bb_ref=${2:-HEAD}
sh_ref=${3:-5166881}
here=$(cd "$(dirname "$0")/.." && pwd)
spark_harness=${SPARK_HARNESS:-$HOME/code/spark-harness}
work_root=${WORK_ROOT:-$HOME/.cache/blob-beam-p4}

bb_sha=$(git -C "$here" rev-parse --verify "$bb_ref^{commit}")
sh_sha=$(git -C "$spark_harness" rev-parse --verify "$sh_ref^{commit}")

mkdir -p "$work_root" "$out"
work=$(mktemp -d "$work_root/src.XXXXXX")
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/blob-beam" "$work/spark-harness"
git -C "$here" archive "$bb_sha" | tar -x -C "$work/blob-beam"
git -C "$spark_harness" archive "$sh_sha" | tar -x -C "$work/spark-harness"
# the wrapper sits next to the export its path dependency points into, starting from the
# pinned commit's lockfile so it builds the dependency versions that commit released with
cp -r "$work/blob-beam/bench/spark-pm-ref" "$work/spark-pm-ref"
cp "$work/spark-harness/spark-harness/Cargo.lock" "$work/spark-pm-ref/Cargo.lock"

docker buildx build -f "$here/bench/Dockerfile.build" --target export \
	--build-context "src=$work" --build-arg "JOBS=${JOBS:-16}" \
	--output "type=local,dest=$out" "$here/bench"

(cd "$out" && sha256sum s3-bench spark-pm-ref | tee SHA256SUMS)
printf '{"blob_beam":"%s","spark_harness":"%s","rustc":"%s"}\n' \
	"$bb_sha" "$sh_sha" "$(cat "$out/rustc-version")" >"$out/build-info.json"
cat "$out/build-info.json"
for bin in s3-bench spark-pm-ref; do
	echo "$bin links: $(objdump -p "$out/$bin" | awk '/NEEDED/ { printf "%s ", $2 }')"
done
