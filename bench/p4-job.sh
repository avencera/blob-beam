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
#                      N connections, M MiB parts and 8*N*M MiB of buffers (at most half the
#                      machine's memory), so buffers never limit a run; bb-nob3-cN-pM the same
#                      without BLAKE3; a -hG suffix sets the BLAKE3 hash-ahead budget to G GiB
#                      (default 4); a -keep suffix leaves buffered reads in the page cache
#                      instead of dropping them once each object is uploaded; a -buffered
#                      suffix reads parts through the page cache instead of around it (blob-beam
#                      reads parts directly by default); a -perf suffix also records a
#                      system-wide `perf` profile of the run's middle (installed with apt when
#                      missing)
#   BENCH_SWEEP        connection counts to climb instead of BENCH_RUNS, without BLAKE3 and with
#                      BENCH_SWEEP_PART MiB parts (default 64): the climb stops at the first
#                      count that gains under 5% on the one before; then the best count runs
#                      with each of BENCH_SWEEP_PARTS MiB parts, and with BENCH_SWEEP_PROFILE=1
#                      once more as a -perf run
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
: "${STAGE_BUCKET:?STAGE_BUCKET is required}"
# checked without expanding the values, so a traced run (bash -x) never prints them
if [[ ${AWS_ACCESS_KEY_ID:+x}${AWS_SECRET_ACCESS_KEY:+x} != xx ]]; then
	echo "AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY are required" >&2
	exit 2
fi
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

# CPU, disk and kernel counters once a second for the whole job, so each run's limit can be read
# off its window in runs.txt: epoch ms, the `cpu` line of /proc/stat, the name and sectors read
# of every md and NVMe disk from /proc/diskstats, then after `vm` the page-fault and page-free
# counters of /proc/vmstat, TLB shootdown interrupts summed over CPUs and TCP retransmits
(
	while :; do
		echo "$(date +%s%3N) $(head -n 1 /proc/stat)" \
			"$(awk '$3 ~ /^(md|nvme[0-9]+n[0-9]+$)/ { printf "%s %s ", $3, $6 }' /proc/diskstats)" \
			"vm $(awk '$1 ~ /^(pgfault|pgmajfault|pgfree|thp_fault_alloc)$/ { printf "%s %s ", $1, $2 }' /proc/vmstat)" \
			"$(awk '$1 == "TLB:" { for (i = 2; i <= NF && $i ~ /^[0-9]+$/; i++) n += $i; printf "tlb %d ", n }' /proc/interrupts)" \
			"$(awk '$1 == "Tcp:" && $2 ~ /^[0-9-]+$/ { print "retrans", $13 }' /proc/net/snmp)"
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

as_root() {
	if [[ $EUID -eq 0 ]]; then "$@"; else sudo -n "$@"; fi
}

# perf for the running kernel, when a run is profiled
perf_ready() {
	as_root perf --version >/dev/null 2>&1 && return 0
	as_root apt-get update -q >/dev/null &&
		DEBIAN_FRONTEND=noninteractive as_root apt-get install -y -q \
			"linux-tools-$(uname -r)" linux-tools-common >/dev/null &&
		as_root perf --version >/dev/null 2>&1
}

# Samples every CPU for 12 s from the run's 4th second, then writes flat, per-binary and
# call-graph reports next to the run's results; the raw profile is too big to keep. cpu-clock is
# a timer, so it works where the instance hides the hardware counters
profile() {
	local label=$1 data=$work/$1.perf.data
	sleep 4
	if ! as_root perf record -e cpu-clock -a -g -F 99 -o "$data" -- sleep 12 \
		>/dev/null 2>"$results/$label.perf-record.txt"; then
		log "run $label: perf record failed: $(tail -n 3 "$results/$label.perf-record.txt" | tr '\n' ' ')"
		return 0
	fi
	# each report's errors are kept next to it, and a report without samples is logged
	as_root perf report -i "$data" --no-children --sort sym --stdio --percent-limit 0.3 \
		-g none >"$results/$label.perf-flat.txt" 2>"$results/$label.perf-flat.err" || true
	as_root perf report -i "$data" --no-children --sort comm,dso --stdio -g none \
		>"$results/$label.perf-dso.txt" 2>"$results/$label.perf-dso.err" || true
	as_root perf report -i "$data" --no-children --sort sym --stdio --percent-limit 0.5 \
		-g caller,0.5,callee,function,percent --max-stack 24 2>"$results/$label.perf-graph.err" |
		head -n 6000 >"$results/$label.perf-graph.txt" || true
	for report in flat dso graph; do
		if ! grep -q '%' "$results/$label.perf-$report.txt"; then
			log "run $label: perf $report report has no samples: $(tail -n 3 "$results/$label.perf-$report.err" | tr '\n' ' ')"
		fi
	done
	as_root rm -f "$data"
}

# GiB/s of a run that uploaded and verified, else nothing: the manifest's bytes over the
# uploader's wall time
total_bytes=$(grep -o '"total_bytes":[0-9]*' "$results/gen.json" | cut -d: -f2)
gib_per_sec() {
	local wall
	[[ " ${verified[*]} " == *" $1 "* ]] || return 0
	wall=$(grep -o '"wall_secs":[0-9.]*' "$results/$1.net.json" 2>/dev/null | cut -d: -f2 || true)
	[[ -n $wall ]] && awk "BEGIN { printf \"%.3f\", $total_bytes / 1073741824 / $wall }"
}

failed=()
verified=()
started=()
run_one() {
	local label=$1 remaining digests conns part hash_ahead memory cmd verify_secs profiler=''
	remaining=$((budget - SECONDS))
	if ((remaining < 300)); then
		log "run $label: SKIPPED, ${remaining}s of the time budget left"
		failed+=("$label")
		return 0
	fi
	# a repeated label would overwrite the first run's results and keep its verified status
	if [[ " ${started[*]} " == *" $label "* ]]; then
		echo "run $label is listed twice" >&2
		exit 2
	fi
	started+=("$label")
	if [[ ! $label =~ ^bb-(nob3-)?c([0-9]+)-p([0-9]+)(-h([0-9]+))?(-keep)?(-buffered)?(-perf)?$ ]]; then
		echo "unknown run $label" >&2
		exit 2
	fi
	digests=blake3
	[[ -n ${BASH_REMATCH[1]} ]] && digests=none
	conns=${BASH_REMATCH[2]}
	part=${BASH_REMATCH[3]}
	hash_ahead=${BASH_REMATCH[5]:-4}
	local keep=${BASH_REMATCH[6]} buffered=${BASH_REMATCH[7]} profiled=${BASH_REMATCH[8]}
	if [[ -n $profiled ]] && ! perf_ready; then
		log "run $label: no perf on this machine, running without a profile"
		profiled=''
	fi
	# a fresh run root is empty; this makes sure no earlier object counts as uploaded
	bg "$bb" delete --prefix "${root}$label/" >"$results/$label.pre-delete.json"
	drop_cache
	# installing perf, the delete and the cache drop take time, so the upload's limit comes
	# from what is left now; 120 s stay for verify, delete and the job's cleanup
	remaining=$((budget - SECONDS))
	if ((remaining < 240)); then
		log "run $label: SKIPPED, ${remaining}s of the time budget left"
		failed+=("$label")
		return 0
	fi
	log "run $label: start"
	echo "$label start $(date +%s%3N)" >>"$results/runs.txt"
	# buffers of eight parts per connection, so reads never wait on the budget, but never more
	# than half the machine's memory
	memory=$((8 * conns * part))
	((memory > mem_mib / 2)) && memory=$((mem_mib / 2))
	cmd=("$bb" upload --dir "$tree" --prefix "${root}$label/" --label "$label"
		--connections "$conns" --part-size "${part}MiB" --memory "${memory}MiB"
		--digests "$digests" --hash-ahead "${hash_ahead}GiB" --split-bytes "$split_bytes" --state-dir "$work/state-$label"
		--out "$results/$label.upload.json")
	[[ -n $keep ]] && cmd+=(--keep-page-cache)
	[[ -n $buffered ]] && cmd+=(--read-mode buffered)
	if [[ -n $profiled ]]; then
		profile "$label" &
		profiler=$!
	fi
	if bg "$bb" netsample --label "$label" --port "$port" --out "$results/$label.net.json" \
		--log "$results/$label.log" -- timeout --foreground -s TERM "$((remaining - 120))" "${cmd[@]}"; then
		echo "$label end $(date +%s%3N)" >>"$results/runs.txt"
		log "run $label: uploaded"
		# every object, so each one's CRC-64/NVME is checked against the bytes written; limited
		# to what is left before the final delete needs its minute
		verify_secs=$((budget - SECONDS - 60))
		((verify_secs > 600)) && verify_secs=600
		((verify_secs < 30)) && verify_secs=30
		if bg timeout --foreground -s TERM "$verify_secs" "$bb" verify --manifest "$work/manifest.json" --prefix "${root}$label/" \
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
	if [[ -n $profiler ]]; then
		wait "$profiler" || true
	fi
	bg "$bb" delete --prefix "${root}$label/" >"$results/$label.delete.json"
	log "run $label: $(cat "$results/$label.delete.json")"
	log "run $label: $(gib_per_sec "$label") GiB/s"
}

if [[ -n ${BENCH_SWEEP:-} ]]; then
	sweep_part=${BENCH_SWEEP_PART:-64}
	best='' best_rate=0 prev_rate=0
	for conns in $BENCH_SWEEP; do
		label=bb-nob3-c$conns-p$sweep_part
		run_one "$label"
		rate=$(gib_per_sec "$label")
		[[ -n $rate ]] || rate=0
		if awk "BEGIN { exit !($rate > $best_rate) }"; then
			best=$conns best_rate=$rate
		fi
		# a failed run is no gain, so the climb stops there too
		if awk "BEGIN { exit !($rate < 1.05 * $prev_rate || $rate == 0) }"; then
			log "sweep: $conns connections gained under 5% ($rate after $prev_rate GiB/s), stopping"
			break
		fi
		prev_rate=$rate
	done
	if [[ -n $best ]]; then
		log "sweep: best $best connections at $best_rate GiB/s"
		for part in ${BENCH_SWEEP_PARTS-32 128}; do
			# the sweep's own part size already ran at this count
			[[ $part == "$sweep_part" ]] && continue
			run_one "bb-nob3-c$best-p$part"
		done
		if [[ ${BENCH_SWEEP_PROFILE:-0} == 1 ]]; then
			run_one "bb-nob3-c$best-p$sweep_part-perf"
		fi
	fi
else
	for label in $runs; do
		run_one "$label"
	done
fi

# only runs that uploaded and verified get a throughput; netsample's TCP byte counts are for
# the network analysis only
for label in "${verified[@]}"; do
	log "summary $label: $(gib_per_sec "$label") GiB/s"
done
echo "P4 RESULTS BEGIN"
tar -C "$results" -czf - . | base64 -w 0
echo
echo "P4 RESULTS END"
if ((${#failed[@]} > 0)); then
	log "failed runs: ${failed[*]}"
	exit 1
fi
