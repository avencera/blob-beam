#!/usr/bin/env bash
# P4 benchmark job for one Spot machine with an NVMe instance store (a homebased pool job of an
# aws-nvme-* class; bench/README.md): mounts the instance store at /scratch (RAID 0 over
# several disks), pulls the pinned s3-bench from the run's bin/, writes the release-shaped tree
# once, then uploads it with blob-beam at several settings, each to its own prefix under the
# run, each from a cold page cache, verifying and deleting each run's objects before the next.
# Everything under the run is deleted again on any exit. The results are printed at the end as
# a base64 tar between `P4 RESULTS BEGIN` and `P4 RESULTS END`.
#
#   bench/p4-job.sh <s3-bench sha256>
#
# Environment (the pool's --env-file, from cloudlease infra/aws-staging/mint.sh):
#   STAGE_BUCKET STAGE_REGION STAGE_PREFIX STAGE_RUN
#   AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN
# Optional:
#   BENCH_RUNS         runs in order (default: bb-c48-p64 bb-nob3-c48-p64 bb-c96-p64
#                      bb-c128-p64 bb-c96-p128); bb-cN-pM is blob-beam with BLAKE3 metadata,
#                      N connections, M MiB parts and 2*N*M MiB of buffers (at most half the
#                      machine's memory); bb-nob3-cN-pM the same without BLAKE3; a -hG suffix
#                      sets the BLAKE3 hash-ahead budget to G GiB (default 4)
#   BENCH_SCALE BENCH_SMALL_FILES BENCH_SPLIT_BYTES  a smaller tree (dry runs)
#   BENCH_DRY_RUN=1    any directory as SCRATCH and BENCH_S3_ENDPOINT (a local MinIO) allowed
#   BENCH_S3_ENDPOINT  path-style endpoint, dry runs only
#   SCRATCH            default /scratch
#
# The pool, from `code` (see bench/README.md for the minting and binary upload):
#   homebased pool create blob-beam-bench --machine-class aws-nvme-NN --max 1 --slots 1 \
#     --deadline 60m --spend-cap 4 --job-retries 0 --idle-limit 2m --stall-after 15m \
#     --env-file ~/.config/cloudlease/stage-blob-beam-bench-1.env
set -euo pipefail

bb_sha256=${1:?usage: p4-job.sh <s3-bench sha256>}
scratch=${SCRATCH:-/scratch}
dry=${BENCH_DRY_RUN:-0}
runs=${BENCH_RUNS:-bb-c48-p64 bb-nob3-c48-p64 bb-c96-p64 bb-c128-p64 bb-c96-p128}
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
	# the endpoint's port, or its scheme's default
	if [[ $BENCH_S3_ENDPOINT =~ ^https?://[^/:]+:([0-9]+) ]]; then
		port=${BASH_REMATCH[1]}
	elif [[ $BENCH_S3_ENDPOINT == https://* ]]; then
		port=443
	else
		port=80
	fi
	bin_base="$BENCH_S3_ENDPOINT/$STAGE_BUCKET/${root}bin"
else
	unset BENCH_S3_ENDPOINT
	port=443
	bin_base="https://$STAGE_BUCKET.s3.$region.amazonaws.com/${root}bin"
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

# whatever happens, nothing of this run stays in the bucket: stop the uploaders, then delete
# the whole run root (bin/ included). Installed before anything else, so a failed mount or
# fetch also ends here; with no s3-bench yet there is nothing it can delete, and the submitter
# sweeps the run from outside afterwards (bench/README.md), which also aborts multipart
# uploads a killed uploader left open (the run's credentials cannot list those)
cleanup() {
	local status=$?
	trap - EXIT INT TERM
	if [[ -n ${sampler:-} ]]; then kill "$sampler" 2>/dev/null || true; fi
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
	# the benchmark reads from disk: refuse anything but the instance store, one NVMe disk or a
	# RAID 0 of all of them, with room for the 166 GB tree
	source_dev=$(findmnt -no SOURCE --mountpoint "$scratch" || true)
	size_bytes=$(df --output=size -B1 "$scratch" | tail -n 1 | tr -d ' ')
	case $source_dev in
	/dev/md*)
		if ! grep -q "$(basename "$(readlink -f "$source_dev")") : active raid0" /proc/mdstat; then
			echo "$scratch is on $source_dev, which is not an active RAID 0 array" >&2
			exit 1
		fi
		;;
	/dev/nvme*)
		if ! lsblk -dno MODEL "$source_dev" | grep -q 'Amazon EC2 NVMe Instance Storage'; then
			echo "$scratch is on $source_dev, which is not instance storage" >&2
			exit 1
		fi
		;;
	*)
		echo "$scratch is not on the NVMe instance store (source ${source_dev:-none})" >&2
		exit 1
		;;
	esac
	if ((size_bytes < 230 * 1000 ** 3)); then
		echo "$scratch holds $size_bytes bytes, under 230 GB: too small for the tree" >&2
		exit 1
	fi
	log "scratch: $source_dev at $scratch ($((size_bytes / 1000 ** 3)) GB)"
fi

rm -rf "$work"
mkdir -p "$bindir" "$results"

# CPU and disk once a second for the whole job, so each run's limit can be read off its window
# in runs.txt: epoch ms, the `cpu` line of /proc/stat, then name and sectors read of every md
# and NVMe disk from /proc/diskstats
(
	while :; do
		echo "$(date +%s%3N) $(head -n 1 /proc/stat)" \
			"$(awk '$3 ~ /^(md|nvme[0-9]+n[0-9]+$)/ { printf "%s %s ", $3, $6 }' /proc/diskstats)"
		sleep 1
	done
) >"$results/sys.txt" 2>/dev/null &
sampler=$!

fetch() {
	local name=$1 sha256=$2 dest=$bindir/$1
	# credentials go to curl on stdin, never on its command line; no tracing past here
	{ set +x; } 2>/dev/null
	{
		printf 'user = "%s:%s"\n' "$AWS_ACCESS_KEY_ID" "$AWS_SECRET_ACCESS_KEY"
		if [[ -n ${AWS_SESSION_TOKEN:-} ]]; then
			printf 'header = "x-amz-security-token: %s"\n' "$AWS_SESSION_TOKEN"
		fi
	} | curl -q --fail --silent --show-error --retry 5 --config - \
		--aws-sigv4 "aws:amz:${region}:s3" --output "$dest.part" "$bin_base/$name"
	echo "$sha256  $dest.part" | sha256sum --check --quiet
	mv "$dest.part" "$dest"
	chmod +x "$dest"
}
fetch s3-bench "$bb_sha256"
log "binaries: s3-bench $bb_sha256"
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
	echo "scratch: $(findmnt -no SOURCE,FSTYPE,SIZE --target "$scratch")"
	echo "instance store disks:"
	lsblk -dno NAME,SIZE,MODEL | grep 'Instance Storage' | sed 's/^/  /' || true
	# the NIC's baseline bandwidth is the instance type's (describe-instance-types)
	nic=$(ip -o route get 1.1.1.1 2>/dev/null | sed -n 's/.* dev \([^ ]*\).*/\1/p')
	echo "nic: ${nic:-unknown}, driver $(basename "$(readlink -f "/sys/class/net/$nic/device/driver")")"
} | tee "$results/machine.txt"
mem_mib=$(awk '/MemTotal/ { print int($2 / 1024) }' /proc/meminfo)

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
# each reader's own status (a bare `wait` would also wait for the sampler)
for pid in "${pids[@]}"; do
	wait "$pid" || { echo "disk probe: a reader failed" >&2; read_bytes=0; }
done
elapsed_ns=$(($(date +%s%N) - start))
echo "{\"files\":${#pids[@]},\"bytes\":$read_bytes,\"secs\":$(awk "BEGIN { print $elapsed_ns / 1e9 }")}" |
	tee "$results/disk-read.json"

failed=()
verified=()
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
	echo "$label start $(date +%s%3N)" >>"$results/runs.txt"
	if [[ ! $label =~ ^bb-(nob3-)?c([0-9]+)-p([0-9]+)(-h([0-9]+))?$ ]]; then
		echo "unknown run $label" >&2
		exit 2
	fi
	digests=blake3
	[[ -n ${BASH_REMATCH[1]} ]] && digests=none
	conns=${BASH_REMATCH[2]}
	part=${BASH_REMATCH[3]}
	hash_ahead=${BASH_REMATCH[5]:-4}
	# buffers of two parts per connection, but never more than half the machine's memory
	memory=$((2 * conns * part))
	((memory > mem_mib / 2)) && memory=$((mem_mib / 2))
	cmd=("$bb" upload --dir "$tree" --prefix "${root}$label/" --label "$label"
		--connections "$conns" --part-size "${part}MiB" --memory "${memory}MiB"
		--digests "$digests" --hash-ahead "${hash_ahead}GiB" --split-bytes "$split_bytes" --state-dir "$work/state-$label"
		--out "$results/$label.upload.json")
	if bg "$bb" netsample --label "$label" --port "$port" --out "$results/$label.net.json" \
		--log "$results/$label.log" -- timeout --foreground -s TERM "$((remaining - 120))" "${cmd[@]}"; then
		echo "$label end $(date +%s%3N)" >>"$results/runs.txt"
		log "run $label: uploaded"
		# every object, so each one's CRC-64/NVME is checked against the bytes written
		if bg "$bb" verify --manifest "$work/manifest.json" --prefix "${root}$label/" \
			--sample-every 1 --digests "$digests" --out "$results/$label.verify.json" >/dev/null; then
			verified+=("$label")
			log "run $label: verified $(head -c 400 "$results/$label.verify.json")"
		else
			log "run $label: VERIFY FAILED $(head -c 2000 "$results/$label.verify.json" 2>/dev/null)"
			failed+=("$label")
		fi
	else
		echo "$label end $(date +%s%3N)" >>"$results/runs.txt"
		log "run $label: UPLOAD FAILED; last log lines:"
		tail -n 40 "$results/$label.log" || true
		failed+=("$label")
	fi
	bg "$bb" delete --prefix "${root}$label/" >"$results/$label.delete.json"
	log "run $label: $(cat "$results/$label.delete.json")"
done

# throughput is the manifest's bytes over the uploader's wall time; netsample's TCP byte
# counts are for the network analysis only
total_bytes=$(grep -o '"total_bytes":[0-9]*' "$results/gen.json" | cut -d: -f2)
# only runs that uploaded and verified get a throughput
for label in "${verified[@]}"; do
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
