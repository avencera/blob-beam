#!/usr/bin/env bash
# Single-file S3 throughput benchmark on an EC2 node with local NVMe: blob-beam against the AWS
# CLI (CRT transfer client) and s5cmd, uploading and downloading one object at a time between
# local disk and a same-region bucket
#
# Usage (from a checkout of blob-beam, on a fresh Ubuntu 24.04 instance):
#   ENV_FILE=/path/to/sts.env bench/ec2-s3.sh
#
# Credentials and target come from the environment, or from ENV_FILE (the STS env file that
# cloudlease's mint.sh writes): AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN,
# AWS_REGION, STAGE_BUCKET, STAGE_PREFIX. Every object this run uploads lives under
# s3://$STAGE_BUCKET/$STAGE_PREFIX/blob-beam-bench/<run id>/ and is deleted on exit.
#
# Settings (environment):
#   SIZES          object sizes in bytes        [104857600 1073741824 10737418240]
#   OPS            get and/or put               [put get]
#   TOOLS          any of blob-beam blob-beam-blake3 blob-beam-tuned aws-crt aws-classic s5cmd
#                                               [blob-beam blob-beam-blake3 aws-crt s5cmd]
#   REPS           runs per cell (median reported) [3]
#   SCRATCH        local NVMe directory          [/scratch]
#   SETUP_NVME     1 to format and mount instance-store NVMe at $SCRATCH when nothing is
#                  mounted there (RAID0 when there are several devices) [1]
#   INSTALL        1 to install missing tools (aws CLI v2, s5cmd, b3sum, Rust) [1]
#   BB             a prebuilt blob-beam binary; otherwise `cargo build --release` here
#   BB_ARGS        extra blob-beam arguments for every run
#   BB_TUNED_ARGS  arguments for the blob-beam-tuned variant [--concurrency 64 --connections 64]
#   TARGET_BANDWIDTH  aws CLI CRT target_bandwidth, e.g. 50Gb/s [detected by the CLI]
#   S5_ARGS        extra s5cmd cp arguments
#   VERIFY_PUT     1 to download every uploaded object (untimed) and compare digests [1]
#   OUT_DIR        where results go              [$SCRATCH/blob-beam-bench-results/<run id>]
#   ENDPOINT_URL   an S3-compatible endpoint instead of AWS (smoke tests against loopback-s3)
#   SYNTH_GET      1 to download loopback-s3's synthetic objects (synth-<size>) instead of the
#                  objects this run uploaded (smoke tests only) [0]
#   SYNTH_GEN      loopback-s3 binary that writes matching local sources (with SYNTH_GET=1)
#   DRY_RUN        1 to print the plan and exit without touching S3 [0]
#
# Output: a markdown table on stdout and in $OUT_DIR/summary.md, one JSON object per run in
# $OUT_DIR/results.jsonl (mb_per_sec, gbps, elapsed_secs, peak_rss_mb, cpu_pct, ...), and the
# medians in $OUT_DIR/summary.json. Gets also report the time to fsync the downloaded file
# afterwards (sync_secs, durable_mb_per_sec): blob-beam syncs before it finishes, the others
# leave dirty pages behind
set -euo pipefail

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)

if [[ -n ${ENV_FILE:-} ]]; then
    set -a
    # shellcheck disable=SC1090
    source "$ENV_FILE"
    set +a
fi

SIZES=${SIZES:-"104857600 1073741824 10737418240"}
OPS=${OPS:-"put get"}
TOOLS=${TOOLS:-"blob-beam blob-beam-blake3 aws-crt s5cmd"}
REPS=${REPS:-3}
SCRATCH=${SCRATCH:-/scratch}
SETUP_NVME=${SETUP_NVME:-1}
INSTALL=${INSTALL:-1}
BB_TUNED_ARGS=${BB_TUNED_ARGS:-"--concurrency 64 --connections 64"}
VERIFY_PUT=${VERIFY_PUT:-1}
SYNTH_GET=${SYNTH_GET:-0}
SYNTH_GEN=${SYNTH_GEN:-}
DRY_RUN=${DRY_RUN:-0}
ENDPOINT_URL=${ENDPOINT_URL:-}
run_id=$(date -u +%Y%m%dT%H%M%SZ)-$$
read -r -a BB_ARGS_ARR <<<"${BB_ARGS:-}"
read -r -a BB_TUNED_ARR <<<"$BB_TUNED_ARGS"
read -r -a S5_ARGS_ARR <<<"${S5_ARGS:-}"

say() { echo "ec2-s3: $*" >&2; }
die() {
    say "$*"
    exit 1
}

for name in AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_REGION STAGE_BUCKET; do
    [[ -n ${!name:-} ]] || die "$name is not set (pass ENV_FILE=<mint.sh env file> or export it)"
done
export AWS_DEFAULT_REGION=$AWS_REGION
prefix=${STAGE_PREFIX:-}
prefix=${prefix%/}
prefix=${prefix:+$prefix/}blob-beam-bench/$run_id
bucket=$STAGE_BUCKET

as_root() {
    if [[ $(id -u) == 0 ]]; then
        "$@"
    else
        sudo -n "$@"
    fi
}
can_root() { [[ $(id -u) == 0 ]] || sudo -n true 2>/dev/null; }

# --- local NVMe ------------------------------------------------------------------------------

setup_nvme() {
    if mountpoint -q "$SCRATCH"; then
        say "$SCRATCH is already mounted ($(findmnt -no SOURCE,FSTYPE "$SCRATCH" | tr -s ' '))"
        return
    fi
    [[ $SETUP_NVME == 1 ]] || {
        say "$SCRATCH is not a mount point and SETUP_NVME=0; using it on the root disk"
        mkdir -p "$SCRATCH"
        return
    }
    can_root || die "formatting instance-store NVMe needs root or passwordless sudo"
    local devices=()
    local dev
    for dev in /dev/nvme*n1; do
        [[ -b $dev ]] || continue
        # instance store only: never the EBS root volume, never a device in use
        if [[ $(cat "/sys/block/$(basename "$dev")/device/model" 2>/dev/null) == *"Instance Storage"* ]] &&
            [[ -z $(lsblk -no MOUNTPOINT "$dev" | tr -d '[:space:]') ]] &&
            [[ $(lsblk -no TYPE "$dev" | wc -l) == 1 ]]; then
            devices+=("$dev")
        fi
    done
    ((${#devices[@]} > 0)) || die "no unused instance-store NVMe devices; mount one at $SCRATCH first"
    local target=${devices[0]}
    if ((${#devices[@]} > 1)); then
        command -v mdadm >/dev/null || as_root apt-get install -y -qq mdadm >/dev/null
        target=/dev/md/blob-beam-scratch
        as_root mdadm --create "$target" --run --level=0 --raid-devices=${#devices[@]} "${devices[@]}"
    fi
    say "formatting ${devices[*]} as xfs on $SCRATCH"
    as_root mkfs.xfs -f -q "$target"
    as_root mkdir -p "$SCRATCH"
    as_root mount -o noatime "$target" "$SCRATCH"
    as_root chown "$(id -u):$(id -g)" "$SCRATCH"
}

# --- tools -----------------------------------------------------------------------------------

arch=$(uname -m)
install_tools() {
    local tmp
    tmp=$(mktemp -d)
    if ! command -v unzip >/dev/null || ! command -v curl >/dev/null; then
        as_root apt-get update -qq && as_root apt-get install -y -qq unzip curl >/dev/null
    fi
    if [[ " $TOOLS " == *" aws-"* ]] && ! aws --version 2>/dev/null | grep -q 'aws-cli/2'; then
        say "installing the AWS CLI v2"
        curl -fsSL "https://awscli.amazonaws.com/awscli-exe-linux-$arch.zip" -o "$tmp/awscli.zip"
        unzip -q "$tmp/awscli.zip" -d "$tmp"
        if can_root; then
            as_root "$tmp/aws/install" --update >/dev/null
        else
            "$tmp/aws/install" -i "$HOME/.local/aws-cli" -b "$HOME/.local/bin" --update >/dev/null
            export PATH=$HOME/.local/bin:$PATH
        fi
    fi
    # s5cmd also deletes the test objects when the AWS CLI is not installed
    if ! command -v s5cmd >/dev/null && { [[ " $TOOLS " == *" s5cmd "* ]] || ! command -v aws >/dev/null; }; then
        say "installing s5cmd"
        local s5arch=64bit
        [[ $arch == aarch64 ]] && s5arch=arm64
        local version=2.3.0
        curl -fsSL "https://github.com/peak/s5cmd/releases/download/v$version/s5cmd_${version}_Linux-$s5arch.tar.gz" |
            tar -xz -C "$tmp" s5cmd
        mkdir -p "$HOME/.local/bin"
        install -m 755 "$tmp/s5cmd" "$HOME/.local/bin/s5cmd"
        export PATH=$HOME/.local/bin:$PATH
    fi
    if ! command -v b3sum >/dev/null && can_root; then
        as_root apt-get install -y -qq b3sum >/dev/null 2>&1 || true
    fi
    if [[ -z ${BB:-} ]] && ! command -v cargo >/dev/null; then
        say "installing Rust"
        curl -fsSL https://sh.rustup.rs | sh -s -- -y --profile minimal >/dev/null
        # shellcheck disable=SC1091
        source "$HOME/.cargo/env"
    fi
    rm -rf "$tmp"
}

digest() {
    if command -v b3sum >/dev/null; then
        b3sum --no-names "$1"
    else
        sha256sum "$1" | cut -d' ' -f1
    fi
}

# --- plan ------------------------------------------------------------------------------------

endpoint_args=()
[[ -n $ENDPOINT_URL ]] && endpoint_args=(--endpoint-url "$ENDPOINT_URL")

if [[ $DRY_RUN == 1 ]]; then
    say "dry run: s3://$bucket/$prefix/ in $AWS_REGION, sizes [$SIZES], ops [$OPS], tools [$TOOLS], $REPS reps, scratch $SCRATCH"
    exit 0
fi

[[ $INSTALL == 1 ]] && install_tools
setup_nvme
OUT_DIR=${OUT_DIR:-$SCRATCH/blob-beam-bench-results/$run_id}
mkdir -p "$OUT_DIR"
work=$SCRATCH/blob-beam-bench-work-$run_id
mkdir -p "$work"

if [[ -z ${BB:-} ]]; then
    say "building blob-beam (release)"
    (cd "$repo" && cargo build --release --quiet)
    BB=$repo/target/release/blob-beam
fi

# an isolated AWS CLI config, so the user's own config is never read or changed
aws_dir=$work/aws-config
mkdir -p "$aws_dir"
{
    echo "[profile crt]"
    echo "region = $AWS_REGION"
    echo "s3 ="
    echo "  preferred_transfer_client = crt"
    [[ -n ${TARGET_BANDWIDTH:-} ]] && echo "  target_bandwidth = $TARGET_BANDWIDTH"
    echo "[profile classic]"
    echo "region = $AWS_REGION"
    echo "s3 ="
    echo "  preferred_transfer_client = classic"
    echo "  max_concurrent_requests = 64"
    echo "  multipart_chunksize = 16MB"
} >"$aws_dir/config"
aws_env=(env "AWS_CONFIG_FILE=$aws_dir/config" AWS_SHARED_CREDENTIALS_FILE=/dev/null)
aws_cli() { "${aws_env[@]}" aws "$@"; }

# deletes one test object, with whichever client is installed
delete_key() {
    if command -v aws >/dev/null; then
        aws_cli --profile classic "${endpoint_args[@]}" s3api delete-object --bucket "$bucket" --key "$1" >/dev/null 2>&1
    else
        s5cmd "${endpoint_args[@]}" rm "s3://$bucket/$1" >/dev/null 2>&1
    fi
}
command -v aws >/dev/null || command -v s5cmd >/dev/null ||
    die "deleting the test objects needs the AWS CLI or s5cmd (run with INSTALL=1)"

keys_file=$work/uploaded-keys
: >"$keys_file"
cleanup() {
    local status=$?
    if [[ -s $keys_file ]]; then
        say "deleting $(wc -l <"$keys_file") test objects under s3://$bucket/$prefix/"
        while read -r key; do
            delete_key "$key" || say "could not delete s3://$bucket/$key"
        done <"$keys_file"
    fi
    # multipart uploads a killed run left open under the run prefix (by any tool); an empty
    # journal directory, so blob-beam skips none of them as resumable
    mkdir -p "$work/no-journals"
    "$BB" uploads abort "s3://$bucket/$prefix/" --state-dir "$work/no-journals" --quiet \
        "${endpoint_args[@]}" >/dev/null 2>&1 || say "could not abort open uploads under s3://$bucket/$prefix/"
    rm -rf "$work"
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

# a container can have root yet no write access to drop_caches, so try it once
can_drop=0
can_root && sync && echo 3 | as_root tee /proc/sys/vm/drop_caches >/dev/null 2>&1 && can_drop=1
drop_caches() {
    sync
    if [[ $can_drop == 1 ]]; then
        echo 3 | as_root tee /proc/sys/vm/drop_caches >/dev/null
    fi
}
# drops one file's clean pages, for when the whole cache cannot be dropped
evict() { dd if="$1" iflag=nocache count=0 status=none 2>/dev/null || true; }

declare -A src_digest
source_file() {
    local size=$1 path=$work/src-$1
    if [[ ! -f $path ]]; then
        if [[ $SYNTH_GET == 1 ]]; then
            "$SYNTH_GEN" gen "$size" "$path"
        else
            # incompressible, so no tool or link gains from compression
            head -c "$size" /dev/urandom >"$path"
        fi
        src_digest[$size]=$(digest "$path")
    fi
    echo "$path"
}

seed_key() {
    if [[ $SYNTH_GET == 1 ]]; then
        echo "synth-$1"
    else
        echo "$prefix/seed-$1"
    fi
}

seed_object() {
    local size=$1 src key
    [[ $SYNTH_GET == 1 ]] && return
    src=$(source_file "$size")
    key=$(seed_key "$size")
    say "seeding s3://$bucket/$key ($size bytes)"
    echo "$key" >>"$keys_file"
    "$BB" put "$src" "s3://$bucket/$key" --quiet --state-dir "$work/state" "${endpoint_args[@]}" "${BB_ARGS_ARR[@]}" >/dev/null
}

# runs "$@", printing "elapsed rss_kb cpu_pct user sys exit"
timed() {
    local stats=$work/time.txt status=0 start end
    start=$(date +%s%N)
    /usr/bin/time -f '%M %P %U %S' -o "$stats" "$@" >"$work/cmd.out" 2>"$work/cmd.err" || status=$?
    end=$(date +%s%N)
    echo "$(awk -v a="$start" -v b="$end" 'BEGIN { printf "%.4f", (b - a) / 1e9 }') $(tail -1 "$stats" | tr -d '%') $status"
}

bb_variant_args() {
    case $1 in
        blob-beam) ;;
        blob-beam-blake3) echo "--blake3" ;;
        blob-beam-tuned) echo "${BB_TUNED_ARR[*]}" ;;
    esac
}

run_get() {
    local tool=$1 size=$2 dest=$work/dl key
    key=$(seed_key "$size")
    rm -f "$dest" "$dest".blob-beam.*
    drop_caches
    local variant=()
    read -r -a variant <<<"$(bb_variant_args "$tool")"
    if [[ $tool == blob-beam-blake3 ]]; then
        # get checks a BLAKE3 the caller already knows; this is the verified-download cost
        variant=(--blake3 "${src_digest[$size]}")
        command -v b3sum >/dev/null || variant=(--sha256 "${src_digest[$size]}")
    fi
    case $tool in
        blob-beam*) timed "$BB" get "s3://$bucket/$key" "$dest" --quiet "${endpoint_args[@]}" "${BB_ARGS_ARR[@]}" "${variant[@]}" ;;
        aws-crt) timed "${aws_env[@]}" aws --profile crt "${endpoint_args[@]}" s3 cp --only-show-errors "s3://$bucket/$key" "$dest" ;;
        aws-classic) timed "${aws_env[@]}" aws --profile classic "${endpoint_args[@]}" s3 cp --only-show-errors "s3://$bucket/$key" "$dest" ;;
        s5cmd) timed s5cmd "${endpoint_args[@]}" cp "${S5_ARGS_ARR[@]}" "s3://$bucket/$key" "$dest" ;;
    esac
}

run_put() {
    local tool=$1 size=$2 key=$3 src
    src=$(source_file "$size")
    drop_caches
    evict "$src"
    local variant=()
    read -r -a variant <<<"$(bb_variant_args "$tool")"
    case $tool in
        blob-beam*) timed "$BB" put "$src" "s3://$bucket/$key" --quiet --state-dir "$work/state" "${endpoint_args[@]}" \
            "${BB_ARGS_ARR[@]}" "${variant[@]}" ;;
        aws-crt) timed "${aws_env[@]}" aws --profile crt "${endpoint_args[@]}" s3 cp --only-show-errors "$src" "s3://$bucket/$key" ;;
        aws-classic) timed "${aws_env[@]}" aws --profile classic "${endpoint_args[@]}" s3 cp --only-show-errors "$src" "s3://$bucket/$key" ;;
        s5cmd) timed s5cmd "${endpoint_args[@]}" cp "${S5_ARGS_ARR[@]}" "$src" "s3://$bucket/$key" ;;
    esac
}

results=$OUT_DIR/results.jsonl
: >"$results"
declare -A cells
# seconds to fsync a downloaded file: blob-beam syncs before it renames the file into place,
# while the other tools leave dirty pages behind, so a fair get time includes this
sync_time() {
    local start end
    start=$(date +%s%N)
    sync "$1"
    end=$(date +%s%N)
    awk -v ns=$((end - start)) 'BEGIN { printf "%.4f", ns / 1e9 }'
}

record() {
    local tool=$1 op=$2 size=$3 rep=$4 elapsed=$5 rss_kb=$6 cpu=$7 user=$8 sys=$9 ok=${10} sync_secs=${11}
    local line durable
    durable=$(awk -v t="$elapsed" -v s="$sync_secs" 'BEGIN { printf "%.4f", t + s }')
    line=$(awk -v tool="$tool" -v op="$op" -v size="$size" -v rep="$rep" -v t="$elapsed" -v rss="$rss_kb" \
        -v cpu="${cpu:-0}" -v user="$user" -v sys="$sys" -v ok="$ok" -v run="$run_id" -v sync="$sync_secs" -v d="$durable" 'BEGIN {
        printf "{\"run\":\"%s\",\"tool\":\"%s\",\"op\":\"%s\",\"size\":%s,\"rep\":%s,\"elapsed_secs\":%s,\"mb_per_sec\":%.1f,\"gbps\":%.3f,\"sync_secs\":%s,\"durable_mb_per_sec\":%.1f,\"peak_rss_mb\":%.0f,\"cpu_pct\":%s,\"user_secs\":%s,\"sys_secs\":%s,\"ok\":%s}\n",
            run, tool, op, size, rep, t, (t > 0 ? size / 1e6 / t : 0), (t > 0 ? size * 8 / 1e9 / t : 0), sync, (d > 0 ? size / 1e6 / d : 0), rss / 1024, cpu, user, sys, ok }')
    echo "$line" >>"$results"
    cells["$tool|$op|$size"]+="$elapsed:$cpu:$((rss_kb / 1024)):$ok:$durable "
}

{
    echo "# blob-beam single-file S3 benchmark $run_id"
    echo
    echo "- instance: $(curl -sf -m 2 -H "X-aws-ec2-metadata-token: $(curl -sf -m 2 -X PUT -H 'X-aws-ec2-metadata-token-ttl-seconds: 60' http://169.254.169.254/latest/api/token 2>/dev/null)" \
        http://169.254.169.254/latest/meta-data/instance-type 2>/dev/null || echo unknown), $(nproc) vCPUs, $(awk '/MemTotal/ {printf "%.0f GiB", $2 / 1048576}' /proc/meminfo)"
    echo "- kernel: $(uname -r); scratch: $(findmnt -no SOURCE,FSTYPE --target "$SCRATCH" | tr -s ' ')"
    echo "- region: $AWS_REGION; target: s3://$bucket/$prefix/ ${ENDPOINT_URL:+(endpoint $ENDPOINT_URL)}"
    echo "- blob-beam: $("$BB" --version 2>/dev/null) ($(cd "$repo" && git rev-parse --short HEAD 2>/dev/null || echo unknown)); aws: $(aws --version 2>/dev/null | cut -d' ' -f1); s5cmd: $(s5cmd version 2>/dev/null || echo none)"
    echo "- page cache: $([[ $can_drop == 1 ]] && echo 'dropped before every run' || echo 'not droppable (no root, or a container); sources evicted per file')"
} | tee "$OUT_DIR/summary.md" >&2

for size in $SIZES; do
    source_file "$size" >/dev/null
    for op in $OPS; do
        [[ $op == get ]] && seed_object "$size"
        for rep in $(seq "$REPS"); do
            for tool in $TOOLS; do
                ok=true
                sync_secs=0
                if [[ $op == put ]]; then
                    key=$prefix/put-$tool-$size-$rep
                    echo "$key" >>"$keys_file"
                    read -r elapsed rss cpu user sys status < <(run_put "$tool" "$size" "$key")
                    if [[ $status != 0 ]]; then
                        ok=false
                    elif [[ $VERIFY_PUT == 1 ]]; then
                        rm -f "$work/verify"
                        if ! "$BB" get "s3://$bucket/$key" "$work/verify" --quiet "${endpoint_args[@]}" >/dev/null 2>&1 ||
                            [[ $(digest "$work/verify") != "${src_digest[$size]}" ]]; then
                            ok=false
                        fi
                        rm -f "$work/verify"
                    fi
                    # each tool leaves its object behind only until the next cell
                    delete_key "$key" || true
                else
                    read -r elapsed rss cpu user sys status < <(run_get "$tool" "$size")
                    [[ -f $work/dl ]] && sync_secs=$(sync_time "$work/dl")
                    if [[ $status != 0 || $(digest "$work/dl") != "${src_digest[$size]}" ]]; then
                        ok=false
                    fi
                    rm -f "$work/dl"
                fi
                [[ $ok == true ]] || say "FAILED $tool $op $size rep $rep (exit $status): $(tail -2 "$work/cmd.err" | tr '\n' ' ')"
                record "$tool" "$op" "$size" "$rep" "$elapsed" "$rss" "$cpu" "$user" "$sys" "$ok" "$sync_secs"
                say "$tool $op $size rep $rep: ${elapsed}s (+${sync_secs}s sync) ok=$ok"
            done
        done
    done
done

median() {
    sort -g | awk '{ v[NR] = $1 } END { if (NR == 0) print 0; else if (NR % 2) print v[(NR + 1) / 2]; else printf "%.4f\n", (v[NR / 2] + v[NR / 2 + 1]) / 2 }'
}
field() { tr ' ' '\n' <<<"$1" | grep -v '^$' | cut -d: -f"$2" | median; }

{
    echo
    echo "| op | size | tool | secs (median of $REPS) | MB/s | Gbit/s | secs incl. sync | MB/s incl. sync | CPU % | peak RSS MB | ok |"
    echo "|---|---|---|---|---|---|---|---|---|---|---|"
} | tee -a "$OUT_DIR/summary.md"
echo "[" >"$OUT_DIR/summary.json"
first=1
for op in $OPS; do
    for size in $SIZES; do
        for tool in $TOOLS; do
            cell=${cells["$tool|$op|$size"]:-}
            [[ -n $cell ]] || continue
            secs=$(field "$cell" 1)
            cpu=$(field "$cell" 2)
            rss=$(field "$cell" 3)
            durable=$(field "$cell" 5)
            ok=$([[ $cell == *false* ]] && echo false || echo true)
            read -r mbps gbps durable_mbps < <(awk -v s="$size" -v t="$secs" -v d="$durable" \
                'BEGIN { printf "%.1f %.3f %.1f\n", (t > 0 ? s / 1e6 / t : 0), (t > 0 ? s * 8 / 1e9 / t : 0), (d > 0 ? s / 1e6 / d : 0) }')
            echo "| $op | $(awk -v s="$size" 'BEGIN { printf (s >= 1073741824 ? "%g GiB" : "%g MiB"), (s >= 1073741824 ? s / 1073741824 : s / 1048576) }') | $tool | $secs | $mbps | $gbps | $durable | $durable_mbps | $cpu | $rss | $ok |" |
                tee -a "$OUT_DIR/summary.md"
            ((first)) || echo "," >>"$OUT_DIR/summary.json"
            first=0
            printf '{"op":"%s","size":%s,"tool":"%s","elapsed_secs":%s,"mb_per_sec":%s,"gbps":%s,"durable_secs":%s,"durable_mb_per_sec":%s,"cpu_pct":%s,"peak_rss_mb":%s,"ok":%s}' \
                "$op" "$size" "$tool" "$secs" "$mbps" "$gbps" "$durable" "$durable_mbps" "$cpu" "$rss" "$ok" >>"$OUT_DIR/summary.json"
        done
    done
done
echo "]" >>"$OUT_DIR/summary.json"
say "results in $OUT_DIR"
