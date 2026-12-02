#!/usr/bin/env bash
# P4 benchmark job for one aws-c6id-24xl Spot machine (a homebased pool job; bench/README.md):
# mounts the NVMe RAID 0 at /scratch, pulls the two pinned binaries from the run's bin/,
# writes the release-shaped tree once, then uploads it with spark-pm's put_tree (the
# reference) and with blob-beam at several settings, each to its own prefix under the run, each
# from a cold page cache, verifying and deleting each run's objects before the next. Everything
# under the run is deleted again on any exit. The results are printed at the end as a base64
# tar between `P4 RESULTS BEGIN` and `P4 RESULTS END`.
#
#   bench/p4-job.sh <s3-bench sha256> <spark-pm-ref sha256>
#
# Environment (the pool's --env-file, from cloudlease infra/aws-staging/mint.sh):
#   STAGE_BUCKET STAGE_REGION STAGE_PREFIX STAGE_RUN
#   AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN
# Optional:
#   BENCH_RUNS         runs in order (default: ref bb-c48-p64 bb-c96-p64 bb-c128-p64 bb-c96-p128);
#                      bb-cN-pM is blob-beam with N connections, M MiB parts and 2*N*M MiB of
#                      buffers (bb-c48-p64: 6 GiB, the reference's 48 x 128 MiB)
#   BENCH_SCALE BENCH_SMALL_FILES BENCH_SPLIT_BYTES  a smaller tree (dry runs)
#   BENCH_DRY_RUN=1    any directory as SCRATCH and BENCH_S3_ENDPOINT (a local MinIO) allowed
#   BENCH_S3_ENDPOINT  path-style endpoint, dry runs only
#   SCRATCH            default /scratch
#
# The pool, from `code` (see bench/README.md for the minting and binary upload):
#   homebased pool create blob-beam-bench --machine-class aws-c6id-24xl --max 1 --slots 1 \
#     --deadline 60m --spend-cap 4 --job-retries 0 --idle-limit 2m --stall-after 15m \
#     --env-file ~/.config/cloudlease/stage-blob-beam-bench-1.env
set -euo pipefail

bb_sha256=${1:?usage: p4-job.sh <s3-bench sha256> <spark-pm-ref sha256>}
ref_sha256=${2:?usage: p4-job.sh <s3-bench sha256> <spark-pm-ref sha256>}
scratch=${SCRATCH:-/scratch}
dry=${BENCH_DRY_RUN:-0}
runs=${BENCH_RUNS:-ref bb-c48-p64 bb-c96-p64 bb-c128-p64 bb-c96-p128}
split_bytes=${BENCH_SPLIT_BYTES:-25769803776}
region=${STAGE_REGION:-us-east-1}
root="${STAGE_PREFIX:-staging/}${STAGE_RUN:?STAGE_RUN is required}/"
: "${STAGE_BUCKET:?STAGE_BUCKET is required}" "${AWS_ACCESS_KEY_ID:?}" "${AWS_SECRET_ACCESS_KEY:?}"
export STAGE_REGION=$region

log() { echo "p4: $(date -u +%H:%M:%S) $*"; }

# the job stops starting runs, and stops a run's uploader, early enough that the cleanup
# finishes well inside the pool job's --kill-after (45m)
budget=${BENCH_BUDGET_SECS:-2400}

if [[ $dry == 1 ]]; then
	: "${BENCH_S3_ENDPOINT:?a dry run needs BENCH_S3_ENDPOINT}"
	port=${BENCH_S3_ENDPOINT##*:}
	port=${port%%/*}
	bin_base="$BENCH_S3_ENDPOINT/$STAGE_BUCKET/${root}bin"
	ref_endpoint=(--endpoint "$BENCH_S3_ENDPOINT/$STAGE_BUCKET")
else
	unset BENCH_S3_ENDPOINT
	port=443
	bin_base="https://$STAGE_BUCKET.s3.$region.amazonaws.com/${root}bin"
	ref_endpoint=()
fi

# Stripes every NVMe instance-store disk into one RAID 0 array, formats it ext4 and mounts it
# at $1, as private-workbench ops/spark/pmc-9m-aws-run.sh does
mount_scratch() {
	set -euo pipefail
	local mount_point=$1 disks count device
	mountpoint -q "$mount_point" && return 0
	disks=$(lsblk -dnpo NAME,MODEL | awk '/Amazon EC2 NVMe Instance Storage/ { print $1 }')
	count=$(printf '%s\n' "$disks" | grep -c . || true)
	if [[ $count -eq 0 ]]; then
		echo "scratch: no NVMe instance store on this machine" >&2
		return 1
	fi
	if [[ $count -eq 1 ]]; then
		device=$disks
	else
		device=/dev/md/scratch
		if [[ ! -e $device ]]; then
			if ! command -v mdadm >/dev/null 2>&1; then
				apt-get update -q
				DEBIAN_FRONTEND=noninteractive apt-get install -y -q mdadm
			fi
			# shellcheck disable=SC2086 # one word per disk
			mdadm --create "$device" --run --level=0 --raid-devices="$count" $disks
		fi
	fi
	if [[ $(blkid -o value -s LABEL "$device" || true) != scratch ]]; then
		# instance store arrives trimmed, so skipping discard makes mkfs take seconds
		mkfs.ext4 -F -q -m 0 -L scratch -E nodiscard,lazy_itable_init=1,lazy_journal_init=1 "$device"
	fi
	mkdir -p "$mount_point"
	mount -o noatime "$device" "$mount_point"
	chmod 1777 "$mount_point"
}

work=$scratch/blob-beam-p4
bindir=$work/bin
tree=$work/tree
results=$work/results
bb=$bindir/s3-bench
ref=$bindir/spark-pm-ref

# whatever happens, nothing of this run stays in the bucket: stop the uploaders, then delete
# the whole run root (bin/ included). Installed before anything else, so a failed mount or
# fetch also ends here; with no s3-bench yet there is nothing it can delete, and the submitter
# sweeps the run from outside afterwards (bench/README.md), which also aborts multipart
# uploads a killed uploader left open (the run's credentials cannot list those)
cleanup() {
	local status=$?
	trap - EXIT INT TERM
	pkill -TERM -f "^$bindir/" 2>/dev/null || true
	sleep 0.5
	pkill -KILL -f "^$bindir/" 2>/dev/null || true
	if [[ -x $bb ]]; then
		mkdir -p "$results"
		log "cleanup: deleting everything under $root"
		if "$bb" delete --prefix "$root" >"$results/final-delete.json"; then
			log "cleanup: $(cat "$results/final-delete.json")"
		else
			log "cleanup: DELETE FAILED; the bucket's 7-day expiry is the backstop"
			status=1
		fi
	fi
	log "exit $status"
	exit "$status"
}
trap cleanup EXIT
trap 'exit 143' INT TERM

# bash runs a trap only once its foreground command returns, so long steps run in the
# background and are waited for, which a signal interrupts at once
bg() {
	"$@" &
	wait "$!"
}

if [[ $dry != 1 ]]; then
	if ! mountpoint -q "$scratch"; then
		if [[ $EUID -eq 0 ]]; then
			mount_scratch "$scratch"
		else
			sudo -n bash -c "$(declare -f mount_scratch); mount_scratch $(printf '%q' "$scratch")"
		fi
	fi
	# the benchmark reads from disk: refuse anything but the c6id's striped instance store
	source_dev=$(findmnt -no SOURCE --mountpoint "$scratch" || true)
	size_bytes=$(df --output=size -B1 "$scratch" | tail -n 1 | tr -d ' ')
	case $source_dev in
	/dev/md*) ;;
	*)
		echo "$scratch is not an NVMe RAID 0 mount (source ${source_dev:-none})" >&2
		exit 1
		;;
	esac
	if ! grep -q "$(basename "$(readlink -f "$source_dev")") : active raid0" /proc/mdstat; then
		echo "$scratch is on $source_dev, which is not an active RAID 0 array" >&2
		exit 1
	fi
	if ((size_bytes < 4 * 1000 ** 4)); then
		echo "$scratch holds $size_bytes bytes, under 4 TB: not the striped instance store of a c6id.24xlarge" >&2
		exit 1
	fi
	log "scratch: $source_dev at $scratch ($((size_bytes / 1000 ** 3)) GB)"
fi

rm -rf "$work"
mkdir -p "$bindir" "$results"

fetch() {
	local name=$1 sha256=$2 dest=$bindir/$1
	# credentials go to curl on stdin, never on its command line
	{
		printf 'user = "%s:%s"\n' "$AWS_ACCESS_KEY_ID" "$AWS_SECRET_ACCESS_KEY"
		if [[ -n ${AWS_SESSION_TOKEN:-} ]]; then
			printf 'header = "x-amz-security-token: %s"\n' "$AWS_SESSION_TOKEN"
		fi
	} | curl --fail --silent --show-error --retry 5 --config - \
		--aws-sigv4 "aws:amz:${region}:s3" --output "$dest.part" "$bin_base/$name"
	echo "$sha256  $dest.part" | sha256sum --check --quiet
	mv "$dest.part" "$dest"
	chmod +x "$dest"
}
fetch s3-bench "$bb_sha256"
fetch spark-pm-ref "$ref_sha256"
log "binaries: s3-bench $bb_sha256, spark-pm-ref $ref_sha256"

# the reference reads its target from RELEASE_*, as `pack aws-run` does
export RELEASE_STAGE_BUCKET=$STAGE_BUCKET RELEASE_STAGE_REGION=$region \
	RELEASE_STAGE_PREFIX=${STAGE_PREFIX:-staging/} RELEASE_STAGE_RUN=$STAGE_RUN \
	RELEASE_AWS_ACCESS_KEY_ID=$AWS_ACCESS_KEY_ID RELEASE_AWS_SECRET_ACCESS_KEY=$AWS_SECRET_ACCESS_KEY \
	RELEASE_AWS_SESSION_TOKEN=${AWS_SESSION_TOKEN:-}
ulimit -n "$(ulimit -Hn)" || true

{
	echo "date: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
	if token=$(curl -sf -m 2 -X PUT http://169.254.169.254/latest/api/token \
		-H 'X-aws-ec2-metadata-token-ttl-seconds: 60'); then
		for item in instance-type placement/availability-zone ami-id; do
			echo "$item: $(curl -sf -m 2 -H "X-aws-ec2-metadata-token: $token" \
				"http://169.254.169.254/latest/meta-data/$item")"
		done
	fi
	echo "cpus: $(nproc), $(awk -F': ' '/model name/ { print $2; exit }' /proc/cpuinfo)"
	echo "memory: $(awk '/MemTotal/ { printf "%.1f GiB", $2 / 1048576 }' /proc/meminfo)"
	# shellcheck disable=SC1091 # the machine's own file
	echo "kernel: $(uname -r), $(. /etc/os-release && echo "$PRETTY_NAME")"
	echo "scratch: $(findmnt -no SOURCE,FSTYPE --target "$scratch")"
} | tee "$results/machine.txt"

drop_cache() {
	bg sync
	bg "$bb" drop-cache "$tree"
	if [[ $EUID -eq 0 ]]; then
		echo 3 >/proc/sys/vm/drop_caches
	fi
}

log "gen: writing the tree"
gen_args=(--root "$tree" --manifest "$work/manifest.json" --split-bytes "$split_bytes")
[[ -n ${BENCH_SCALE:-} ]] && gen_args+=(--scale "$BENCH_SCALE")
[[ -n ${BENCH_SMALL_FILES:-} ]] && gen_args+=(--small-files "$BENCH_SMALL_FILES")
start=$(date +%s)
bg "$bb" gen "${gen_args[@]}" >"$results/gen.json"
cat "$results/gen.json"
bg sync
log "gen: done and synced in $(($(date +%s) - start))s"

# a cold-cache read of the split files, all at once, as the disk's own ceiling
drop_cache
start=$(date +%s%N)
read_bytes=0
pids=()
while IFS= read -r file; do
	dd if="$file" of=/dev/null bs=16M count=256 iflag=direct status=none &
	pids+=($!)
	size=$(stat -c %s "$file")
	read_bytes=$((read_bytes + (size < 4294967296 ? size : 4294967296)))
done < <(find "$tree" -type f -size +1G)
wait "${pids[@]}"
elapsed_ns=$(($(date +%s%N) - start))
echo "{\"files\":${#pids[@]},\"bytes\":$read_bytes,\"secs\":$(awk "BEGIN { print $elapsed_ns / 1e9 }")}" |
	tee "$results/disk-read.json"

failed=()
for label in $runs; do
	remaining=$((budget - SECONDS))
	if ((remaining < 300)); then
		log "run $label: SKIPPED, ${remaining}s of the time budget left"
		failed+=("$label")
		continue
	fi
	# a fresh run root is empty; this makes sure no earlier object counts as uploaded
	bg "$bb" delete --prefix "${root}$label/" >"$results/$label.pre-delete.json"
	drop_cache
	log "run $label: start"
	case $label in
	ref)
		cmd=("$ref" --dir "$tree" --name ref --part-bytes "$split_bytes" "${ref_endpoint[@]}")
		;;
	bb-c*-p*)
		conns=${label#bb-c}
		conns=${conns%%-*}
		part=${label##*-p}
		cmd=("$bb" upload --dir "$tree" --prefix "${root}$label/" --label "$label"
			--connections "$conns" --part-size "${part}MiB" --memory "$((2 * conns * part))MiB"
			--split-bytes "$split_bytes" --state-dir "$work/state-$label"
			--out "$results/$label.upload.json")
		;;
	*)
		echo "unknown run $label" >&2
		exit 2
		;;
	esac
	if bg "$bb" netsample --label "$label" --port "$port" --out "$results/$label.net.json" \
		--log "$results/$label.log" -- timeout --foreground -s TERM "$((remaining - 120))" "${cmd[@]}"; then
		log "run $label: uploaded"
		if bg "$bb" verify --manifest "$work/manifest.json" --prefix "${root}$label/" \
			--out "$results/$label.verify.json" >/dev/null; then
			log "run $label: verified $(head -c 400 "$results/$label.verify.json")"
		else
			log "run $label: VERIFY FAILED $(head -c 2000 "$results/$label.verify.json" 2>/dev/null)"
			failed+=("$label")
		fi
	else
		log "run $label: UPLOAD FAILED; last log lines:"
		tail -n 40 "$results/$label.log" || true
		failed+=("$label")
	fi
	bg "$bb" delete --prefix "${root}$label/" >"$results/$label.delete.json"
	log "run $label: $(cat "$results/$label.delete.json")"
done

# the reference prints its own JSON among the per-file lines; keep it next to the rest
grep -h '"tool":"spark-pm put_tree"' "$results/ref.log" >"$results/ref.upload.json" 2>/dev/null || true
# throughput is the manifest's bytes over the uploader's wall time; netsample's TCP byte
# counts are for the network analysis only
total_bytes=$(grep -o '"total_bytes":[0-9]*' "$results/gen.json" | cut -d: -f2)
for label in $runs; do
	wall=$(grep -o '"wall_secs":[0-9.]*' "$results/$label.net.json" 2>/dev/null | cut -d: -f2 || true)
	if [[ -n $wall ]]; then
		log "summary $label: ${wall}s, $(awk "BEGIN { printf \"%.3f GiB/s\", $total_bytes / 1073741824 / $wall }")"
	fi
done
echo "P4 RESULTS BEGIN"
tar -C "$results" -czf - . | base64 -w 0
echo
echo "P4 RESULTS END"
if ((${#failed[@]} > 0)); then
	log "failed runs: ${failed[*]}"
	exit 1
fi
