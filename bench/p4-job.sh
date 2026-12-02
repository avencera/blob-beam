#!/usr/bin/env bash
# P4 benchmark job for one Spot machine with an NVMe instance store (a homebased pool job;
# bench/README.md): mounts the instance store at /scratch (RAID 0 over several disks), pulls the
# pinned s3-bench from the run's bin/, writes the release-shaped tree once and hard-links its 16
# large files into a second directory, then uploads at several settings, each to its own prefix
# under the run, each from a cold page cache, verifying and deleting each run's objects before
# the next.
# Everything under the run is deleted again on any exit. The results are printed at the end as
# a base64 tar between `P4 RESULTS BEGIN` and `P4 RESULTS END`.
#
#   bench/p4-job.sh <s3-bench sha256>
#
# Environment (the pool's --env-file, from cloudlease infra/aws-staging/mint.sh):
#   STAGE_BUCKET STAGE_REGION STAGE_PREFIX STAGE_RUN
#   AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN
# Optional:
#   BENCH_PLAN=p4b     the P4b plan instead of BENCH_RUNS or BENCH_SWEEP: large files only, no
#                      BLAKE3 and 64 MiB parts at each of P4B_CONNS connections (default
#                      96 192 256), stopping at the first count that gains under 5%; the best
#                      count with 128 MiB parts; then the gate (`s3-bench steady` on the best
#                      run: at least 85% of BENCH_NIC_GBPS over its steady phase, or at least
#                      90% of its connections busy at the phase's 10th percentile); then the
#                      whole tree at the best setting without BLAKE3, then with report
#                      BLAKE3 (hashed in the upload's own pass, no extra reads); then, only
#                      if the gate passed and BENCH_TOOLS is not 0,
#                      the AWS CLI with its CRT client and s5cmd on the large files
#   BENCH_RUNS         runs in order (default: bb-c48-p64 bb-nob3-c48-p64 bb-c96-p64
#                      bb-c128-p64 bb-c96-p128); bb-cN-pM is blob-beam with BLAKE3 metadata,
#                      N connections, M MiB parts and 8*N*M MiB of buffers (at most half the
#                      machine's memory), so buffers never limit a run; bb-nob3-cN-pM the same
#                      without BLAKE3; bb-rb3-cN-pM with report BLAKE3 (hashed from the part
#                      buffers, checked locally against the manifest); a -hG suffix sets the
#                      BLAKE3 hash-ahead budget to G GiB (default 4); a -large suffix uploads
#                      only the 16 large files; a -keep suffix leaves buffered reads in the
#                      page cache instead of dropping them once each object is uploaded; a
#                      -buffered suffix reads parts through the page cache instead of around
#                      it (blob-beam reads parts directly by default); a -perf suffix also
#                      records a system-wide `perf` profile of the run's middle (installed
#                      with apt when missing); the aws-crt and s5cmd comparisons run only
#                      from BENCH_PLAN=p4b, behind its gate
#   BENCH_SWEEP        connection counts to climb instead of BENCH_RUNS, without BLAKE3 and with
#                      BENCH_SWEEP_PART MiB parts (default 64): the climb stops at the first
#                      count that gains under 5% on the one before; then the best count runs
#                      with each of BENCH_SWEEP_PARTS MiB parts, and with BENCH_SWEEP_PROFILE=1
#                      once more as a -perf run
#   BENCH_NIC_GBPS     the machine's baseline network bandwidth in whole Gbps (default 100), for
#                      the gate, the CRT client's target and the results
#   BENCH_PRICE_PER_HOUR  the machine's most per hour in USD (default 3.21), for the tools'
#                      cost estimates
#   BENCH_TOOL_SECS    the most one tool may upload for (default 480); a tool run whose
#                      estimate (these seconds plus 400 s of machine for its pre-delete,
#                      verify, delete and cache drop, plus its PUT requests) reaches
#                      BENCH_TOOL_CAP_USD (default 1) does not start
#   BENCH_SCALE BENCH_SMALL_FILES BENCH_SPLIT_BYTES  a smaller tree (dry runs)
#   BENCH_DRY_RUN=1    any directory as SCRATCH and BENCH_S3_ENDPOINT (a local MinIO) allowed
#   BENCH_S3_ENDPOINT  path-style endpoint, dry runs only
#   SCRATCH            default /scratch
#
# The pool, from `code` (see bench/README.md for the class, the minting and binary upload):
#   homebased pool create blob-beam-bench --machine-class <class> --max 1 --slots 1 \
#     --deadline 50m --spend-cap 2.75 --job-retries 0 --idle-limit 2m --stall-after 15m \
#     --env-file ~/.config/cloudlease/stage-blob-beam-bench-N.env
set -euo pipefail

bb_sha256=${1:?usage: p4-job.sh <s3-bench sha256>}
scratch=${SCRATCH:-/scratch}
dry=${BENCH_DRY_RUN:-0}
runs=${BENCH_RUNS:-bb-c48-p64 bb-nob3-c48-p64 bb-c96-p64 bb-c128-p64 bb-c96-p128}
nic_gbps=${BENCH_NIC_GBPS:-100}
price_per_hour=${BENCH_PRICE_PER_HOUR:-3.21}
tool_secs=${BENCH_TOOL_SECS:-480}
tool_cap=${BENCH_TOOL_CAP_USD:-1}
if [[ -n ${BENCH_PLAN:-} && $BENCH_PLAN != p4b ]]; then
	echo "unknown BENCH_PLAN $BENCH_PLAN" >&2
	exit 2
fi
if [[ ! $nic_gbps =~ ^[1-9][0-9]*$ ]]; then
	echo "BENCH_NIC_GBPS must be a whole number of Gbps" >&2
	exit 2
fi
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
large=$work/large
results=$work/results
bb=$bindir/s3-bench

# whatever happens, nothing of this run but its results stays in the bucket: stop the
# uploaders, delete the whole run root (bin/ included), then put the results tar and the job
# log under `results/` in the run root and print the results. A pool machine serves no job log
# once its job ends and its idle limit releases it within minutes, so the copy in the bucket
# is the one the submitter can count on; their sweep deletes it. Installed before anything else,
# so a failed mount or fetch also ends here; with no s3-bench yet there is nothing it can
# delete, and the submitter sweeps the run from outside afterwards (bench/README.md), which
# also aborts multipart uploads a killed uploader left open (the run's credentials cannot list
# those). The delete has its own time limit, so the results are always printed inside the CI
# job's --kill-after
# the results tar and the job log so far, under results/ in the run root; a failure only
# logs, since the printed results are the fallback
hand_results() {
	local out=$work/handoff
	rm -rf "$out" "$work/handoff-state"
	mkdir -p "$out"
	tar -C "$results" -czf "$out/results.tgz" . || return 0
	if [[ -f $work/job.log ]]; then cp "$work/job.log" "$out/job.log"; fi
	if timeout -k 10 90 "$bb" upload --dir "$out" --prefix "${root}results/" --label results \
		--connections 4 --digests none --keep-page-cache --state-dir "$work/handoff-state" \
		--out "$work/handoff.json" >/dev/null 2>&1; then
		log "cleanup: results at ${root}results/ ($(du -sh "$out" | cut -f1))"
	else
		log "cleanup: RESULTS UPLOAD FAILED; only the printed results remain"
	fi
}

cleanup() {
	local status=$? waited=0
	trap - EXIT INT TERM
	if [[ -n ${sampler:-} ]]; then kill "$sampler" 2>/dev/null || true; fi
	pkill -TERM -f "^$bindir/" 2>/dev/null || true
	sleep 0.5
	pkill -KILL -f "^$bindir/" 2>/dev/null || true
	# no delete while an uploader might still write
	while pgrep -f "^$bindir/" >/dev/null 2>&1 && ((waited < 20)); do
		sleep 0.5
		waited=$((waited + 1))
	done
	if [[ -x $bb ]]; then
		mkdir -p "$results"
		log "cleanup: deleting everything under $root"
		if timeout -k 10 150 "$bb" delete --prefix "$root" >"$results/final-delete.json"; then
			log "cleanup: $(cat "$results/final-delete.json")"
		else
			log "cleanup: DELETE FAILED; the submitter's sweep (bench/README.md) and the bucket's 7-day expiry are the backstops"
			status=1
		fi
	fi
	if [[ -x $bb && -d $results ]]; then
		hand_results
	fi
	if [[ -d $results ]]; then
		echo "P4 RESULTS BEGIN"
		tar -C "$results" -czf - . | base64 -w 0
		echo
		echo "P4 RESULTS END"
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
# a copy of everything the job prints, for hand_results
exec > >(tee -a "$work/job.log") 2>&1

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
			# the token goes on stdin, never on curl's command line
			echo "$item: $(printf 'header = "X-aws-ec2-metadata-token: %s"\n' "$token" |
				curl -q -sf -m 2 --config - "http://169.254.169.254/latest/meta-data/$item")"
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
	echo "nic: ${nic:-unknown}, driver $(basename "$(readlink -f "/sys/class/net/$nic/device/driver")"), baseline taken as $nic_gbps Gbps"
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
# the large files again under their own root, for runs that upload only them
bg "$bb" link --manifest "$work/manifest.json" --root "$tree" --files large --out "$large" \
	>"$results/large.json"
large_bytes=$(grep -o '"bytes":[0-9]*' "$results/large.json" | cut -d: -f2)
large_count=$(grep -o '"count":[0-9]*' "$results/large.json" | cut -d: -f2)
log "large files: $(cat "$results/large.json")"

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

# GiB/s of a run that uploaded and verified, else nothing: the bytes it uploaded (the whole
# tree's or the large files') over the uploader's wall time as netsample measured it
declare -A run_bytes=()
gib_per_sec() {
	local wall
	[[ " ${verified[*]} " == *" $1 "* ]] || return 0
	wall=$(grep -o '"wall_secs":[0-9.]*' "$results/$1.net.json" 2>/dev/null | cut -d: -f2 || true)
	[[ -n $wall ]] && awk "BEGIN { printf \"%.3f\", ${run_bytes[$1]} / 1073741824 / $wall }"
}

# the steady phase of a verified blob-beam run, against the NIC's baseline
steady() {
	"$bb" steady --upload "$results/$1.upload.json" --nic-gbps "$nic_gbps" \
		>"$results/$1.steady.json" 2>"$results/$1.steady.err" &&
		log "run $1: steady $(head -c 600 "$results/$1.steady.json")"
}

# One LIST of the run's prefix against the manifest, then a HEAD of every split part, every
# object over 64 MiB and every 40th other object; limited to $2 seconds and to what is left
# before the final delete needs its minute
verify_run() {
	local label=$1 verify_secs
	verify_secs=$((budget - SECONDS - 60))
	(($2 < verify_secs)) && verify_secs=$2
	shift 2
	((verify_secs < 30)) && verify_secs=30
	if bg timeout --foreground -s TERM "$verify_secs" "$bb" verify --manifest "$work/manifest.json" \
		--prefix "${root}$label/" "$@" --out "$results/$label.verify.json" >/dev/null; then
		log "run $label: verified $(head -c 600 "$results/$label.verify.json")"
	else
		log "run $label: VERIFY FAILED $(head -c 2000 "$results/$label.verify.json" 2>/dev/null)"
		return 1
	fi
}

# Empties a run's prefix, limited to 2 minutes; a failure is logged and left to the final
# delete
delete_run() {
	local label=$1 kind=$2
	if bg timeout -k 10 120 "$bb" delete --prefix "${root}$label/" >"$results/$label.$kind.json"; then
		log "run $label: $kind $(cat "$results/$label.$kind.json")"
	else
		log "run $label: $kind FAILED"
		return 1
	fi
}

failed=()
verified=()
started=()
run_one() {
	local label=$1 remaining digests conns part hash_ahead memory cmd profiler='' dir files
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
	if [[ ! $label =~ ^bb-(nob3-|rb3-)?c([0-9]+)-p([0-9]+)(-h([0-9]+))?(-large)?(-keep)?(-buffered)?(-perf)?$ ]]; then
		echo "unknown run $label" >&2
		exit 2
	fi
	case ${BASH_REMATCH[1]} in
	nob3-) digests=none ;;
	rb3-) digests=report ;;
	*) digests=blake3 ;;
	esac
	conns=${BASH_REMATCH[2]}
	part=${BASH_REMATCH[3]}
	hash_ahead=${BASH_REMATCH[5]:-4}
	dir=$tree files=all
	[[ -n ${BASH_REMATCH[6]} ]] && dir=$large files=large
	local keep=${BASH_REMATCH[7]} buffered=${BASH_REMATCH[8]} profiled=${BASH_REMATCH[9]}
	if [[ -n $profiled ]] && ! perf_ready; then
		log "run $label: no perf on this machine, running without a profile"
		profiled=''
	fi
	# a fresh run root is empty; this makes sure no earlier object counts as uploaded
	# a prefix that could not be emptied might hold an earlier attempt's objects
	if ! delete_run "$label" pre-delete; then
		failed+=("$label")
		return 0
	fi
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
	cmd=("$bb" upload --dir "$dir" --prefix "${root}$label/" --label "$label"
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
		--log "$results/$label.log" -- timeout --foreground -s TERM -k 30 "$((remaining - 120))" "${cmd[@]}"; then
		echo "$label end $(date +%s%3N)" >>"$results/runs.txt"
		log "run $label: uploaded"
		run_bytes[$label]=$(grep -o '"total_bytes":[0-9]*' "$results/$label.upload.json" | cut -d: -f2)
		local reported=()
		[[ $digests == report ]] && reported=(--upload "$results/$label.upload.json")
		if verify_run "$label" 600 --files "$files" --layout staged --digests "$digests" "${reported[@]}"; then
			verified+=("$label")
			steady "$label" || true
		else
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
	delete_run "$label" delete || true
	log "run $label: $(gib_per_sec "$label") GiB/s"
}

# The comparison tools, pinned by version and digest and fetched from their publishers only
# when the gate passes (the AWS CLI zip's GPG signature was checked when it was pinned)
awscli_version=2.40.4
awscli_sha256=81f573c2a0ace70cfb97aa4d014c17cbd605cb04cbad09adbc7aaf9c0979ae8e
s5cmd_version=2.3.0
s5cmd_sha256=de0fdbfa3aceae55e069ba81a0fc17b2026567637603734a387b2fca06c299b4
aws=$bindir/aws-bin/aws
s5cmd=$bindir/s5cmd

install_tools() {
	local dl=$work/dl
	if [[ $(uname -m) != x86_64 ]]; then
		log "tools: pinned for x86_64, not $(uname -m)"
		return 1
	fi
	mkdir -p "$dl"
	curl -q --fail --silent --show-error --retry 5 --output "$dl/awscli.zip" \
		"https://awscli.amazonaws.com/awscli-exe-linux-x86_64-$awscli_version.zip" &&
		echo "$awscli_sha256  $dl/awscli.zip" | sha256sum --check --quiet || return 1
	if ! command -v unzip >/dev/null 2>&1; then
		{ as_root apt-get update -q >/dev/null &&
			as_root env DEBIAN_FRONTEND=noninteractive apt-get install -y -q unzip >/dev/null; } ||
			return 1
	fi
	unzip -q "$dl/awscli.zip" -d "$dl" &&
		"$dl/aws/install" --install-dir "$bindir/aws-cli" --bin-dir "$bindir/aws-bin" >/dev/null ||
		return 1
	curl -q --fail --silent --show-error --retry 5 --location --output "$dl/s5cmd.tar.gz" \
		"https://github.com/peak/s5cmd/releases/download/v$s5cmd_version/s5cmd_${s5cmd_version}_Linux-64bit.tar.gz" &&
		echo "$s5cmd_sha256  $dl/s5cmd.tar.gz" | sha256sum --check --quiet &&
		tar -xzf "$dl/s5cmd.tar.gz" -C "$bindir" s5cmd || return 1
	{
		echo "aws: $("$aws" --version 2>&1)"
		echo "s5cmd: $("$s5cmd" version 2>&1)"
	} | tee "$results/tools.txt"
	# the CRT client aimed at the NIC's baseline; credentials and region come from the
	# environment, never this file
	{
		echo "[default]"
		echo "region = $region"
		echo "s3 ="
		echo "  preferred_transfer_client = crt"
		# in bytes a second: the CLI reads "100Gb/s" with a binary multiplier (107 Gbps)
		echo "  target_bandwidth = $((nic_gbps * 125000000))"
		if [[ $dry == 1 ]]; then echo "  addressing_style = path"; fi
	} >"$work/aws-config"
	cp "$work/aws-config" "$results/aws-config.txt"
}

# Uploads the large files with a comparison tool to its own prefix, then verifies (one LIST
# for sizes, a HEAD of every object for its CRC-64/NVME where the tool stored one) and deletes
# them. It starts only when its estimate, the machine for its whole run at its limits plus its
# PUT requests, is under BENCH_TOOL_CAP_USD
run_tool() {
	local label=$1 conns=$2 part=$3 remaining secs part_mib parts estimate cmd
	if [[ " ${started[*]} " == *" $label "* ]]; then
		echo "run $label is listed twice" >&2
		exit 2
	fi
	started+=("$label")
	case $label in
	aws-crt)
		# the CLI's default multipart_chunksize, which it gives the CRT client as its part size
		part_mib=8
		cmd=(env "AWS_CONFIG_FILE=$work/aws-config" AWS_SHARED_CREDENTIALS_FILE=/dev/null
			"$aws" s3 cp --recursive --only-show-errors)
		if [[ $dry == 1 ]]; then cmd+=(--endpoint-url "$BENCH_S3_ENDPOINT"); fi
		cmd+=("$large/" "s3://$STAGE_BUCKET/${root}$label/")
		;;
	s5cmd)
		# s5cmd's advice for a few large files: every file at once, and more parts in flight
		# per file; here as many as blob-beam's best connection count, at its part size
		part_mib=$part
		cmd=(env "AWS_REGION=$region" "$s5cmd" --log error --numworkers "$large_count")
		if [[ $dry == 1 ]]; then cmd+=(--endpoint-url "$BENCH_S3_ENDPOINT"); fi
		cmd+=(cp --concurrency "$conns" --part-size "$part_mib" "$large/*" "s3://$STAGE_BUCKET/${root}$label/")
		;;
	*)
		echo "unknown tool run $label" >&2
		exit 2
		;;
	esac
	# a prefix that could not be emptied might hold an earlier attempt's objects
	if ! delete_run "$label" pre-delete; then
		failed+=("$label")
		return 0
	fi
	drop_cache
	remaining=$((budget - SECONDS))
	secs=$tool_secs
	((secs > remaining - 120)) && secs=$((remaining - 120))
	# every part, a start and a completion per file, and a tenth more for retries
	parts=$(((large_bytes / (part_mib << 20) + 3 * large_count) * 11 / 10))
	# the whole run at its limits: upload, verify (120 s), delete (130 s) and the cache drop,
	# plus 2 minutes already spent on the pre-delete
	estimate=$(awk "BEGIN { printf \"%.2f\", ($secs + 400) * $price_per_hour / 3600 + $parts * 0.005 / 1000 }")
	if ((secs < 60)) || awk "BEGIN { exit !($estimate >= $tool_cap) }"; then
		log "run $label: SKIPPED, ${secs}s left to upload and an estimate of \$$estimate (cap \$$tool_cap)"
		failed+=("$label")
		return 0
	fi
	log "run $label: start, at most ${secs}s, estimate \$$estimate for the machine and about $parts PUTs"
	printf '%q ' "${cmd[@]}" >"$results/$label.cmd.txt"
	echo "$label start $(date +%s%3N)" >>"$results/runs.txt"
	if bg "$bb" netsample --label "$label" --port "$port" --out "$results/$label.net.json" \
		--log "$results/$label.log" -- timeout --foreground -s TERM -k 30 "$secs" "${cmd[@]}"; then
		echo "$label end $(date +%s%3N)" >>"$results/runs.txt"
		log "run $label: uploaded"
		run_bytes[$label]=$large_bytes
		if verify_run "$label" 120 --files large --layout whole --digests none; then
			verified+=("$label")
		else
			failed+=("$label")
		fi
	else
		echo "$label end $(date +%s%3N)" >>"$results/runs.txt"
		log "run $label: UPLOAD FAILED; last log lines:"
		tail -n 40 "$results/$label.log" || true
		failed+=("$label")
	fi
	delete_run "$label" delete || true
	log "run $label: $(gib_per_sec "$label") GiB/s"
}

# a field of a steady phase's JSON
steady_field() {
	grep -o "\"$2\":[^,}]*" "$results/$1.steady.json" 2>/dev/null | cut -d: -f2
}

# P4b (see the header): the large-file sweep, the gate, the whole tree, then the tools
p4b_plan() {
	local conns label rate prev_rate=0 best_rate=0 best_label='' best_conns='' best_part='' gate=closed
	for conns in ${P4B_CONNS:-96 192 256}; do
		label=bb-nob3-c$conns-p64-large
		run_one "$label"
		rate=$(gib_per_sec "$label")
		[[ -n $rate ]] || rate=0
		if awk "BEGIN { exit !($rate > $best_rate) }"; then
			best_label=$label best_conns=$conns best_part=64 best_rate=$rate
		fi
		# a failed run is no gain, so the climb stops there too
		if awk "BEGIN { exit !($rate < 1.05 * $prev_rate || $rate == 0) }"; then
			log "sweep: $conns connections gained under 5% ($rate after $prev_rate GiB/s), stopping"
			break
		fi
		prev_rate=$rate
	done
	if [[ -z $best_label ]]; then
		log "p4b: no sweep run verified, so no best setting; stopping"
		return 0
	fi
	label=bb-nob3-c$best_conns-p128-large
	run_one "$label"
	rate=$(gib_per_sec "$label")
	if [[ -n $rate ]] && awk "BEGIN { exit !($rate > $best_rate) }"; then
		best_label=$label best_part=128 best_rate=$rate
	fi
	log "p4b: best no-hash run $best_label at $best_rate GiB/s"
	# decided now, before the whole-tree runs, from the best no-hash run alone
	if [[ -s $results/$best_label.steady.json ]]; then
		cp "$results/$best_label.steady.json" "$results/gate.json"
		if grep -q '"saturated":true' "$results/gate.json"; then
			gate=open
		fi
		log "gate: $gate; $best_label moved $(steady_field "$best_label" nic_fraction) of" \
			"$nic_gbps Gbps over its steady phase (needs 0.85) with" \
			"$(steady_field "$best_label" streams_fraction_p10) of its connections busy at p10" \
			"(needs 0.9)"
	else
		log "gate: closed; $best_label has no steady phase ($(head -c 300 "$results/$best_label.steady.err" 2>/dev/null))"
	fi
	run_one "bb-nob3-c$best_conns-p$best_part"
	run_one "bb-rb3-c$best_conns-p$best_part"
	if [[ $gate != open ]]; then
		log "tools: skipped, the gate is closed"
	elif [[ ${BENCH_TOOLS:-1} == 0 ]]; then
		log "tools: skipped, BENCH_TOOLS=0"
	elif install_tools; then
		run_tool aws-crt "$best_conns" "$best_part"
		run_tool s5cmd "$best_conns" "$best_part"
	else
		log "tools: install FAILED"
		failed+=(aws-crt s5cmd)
	fi
}

if [[ ${BENCH_PLAN:-} == p4b ]]; then
	p4b_plan
elif [[ -n ${BENCH_SWEEP:-} ]]; then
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
	summary="$(gib_per_sec "$label") GiB/s"
	if [[ -s $results/$label.steady.json ]]; then
		summary+=", steady $(steady_field "$label" gbps) Gbps ($(steady_field "$label" nic_fraction) of the NIC),"
		summary+=" $(steady_field "$label" streams_fraction_p10) of connections busy at p10"
	fi
	log "summary $label: $summary"
done
# the exit trap deletes the run root and prints the results
if ((${#failed[@]} > 0)); then
	log "failed runs: ${failed[*]}"
	exit 1
fi
