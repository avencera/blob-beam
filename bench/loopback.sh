#!/usr/bin/env bash
# Local single-file throughput benchmark: blob-beam (and s5cmd, if installed) against the
# loopback-s3 stand-in, reading and writing files on local disk
#
# Usage: bench/loopback.sh            (run from the repo root after building, see below)
#
# Build first:
#   cargo build --release
#   (cd bench/loopback-s3 && CARGO_TARGET_DIR=../../target/loopback-s3 cargo build --release)
#
# Settings (environment):
#   SIZES       object sizes in bytes            [104857600 1073741824]
#   OPS         get and/or put                   [get put]
#   TOOLS       blob-beam and/or s5cmd           [blob-beam s5cmd]
#   REPS        runs per cell; the median is reported [3]
#   TTFB_MS     server first-byte latency per request [0]
#   CONN_MBPS   server bandwidth cap per connection, MB/s, 0 for none [0]
#   BB          blob-beam binary                 [target/release/blob-beam]
#   BB_ARGS     extra blob-beam arguments for both get and put []
#   BB_GET_ARGS / BB_PUT_ARGS  extra blob-beam arguments per operation []
#   S5_ARGS     extra s5cmd cp arguments          []
#   DATA_DIR    scratch directory on the disk under test [target/bench-data]
#   OUT         JSON lines output                 [$DATA_DIR/results.jsonl]
#   LABEL       a tag stored with every result    [local]
#   PERF        set to 1 to wrap blob-beam runs in `perf record -g` (one profile per cell)
#   STAT        set to 0 to skip counting retired instructions with `perf stat` [1 when perf
#               is installed]; instruction counts do not move when other work shares the CPU
set -euo pipefail

SIZES=${SIZES:-"104857600 1073741824"}
OPS=${OPS:-"get put"}
TOOLS=${TOOLS:-"blob-beam s5cmd"}
REPS=${REPS:-3}
TTFB_MS=${TTFB_MS:-0}
CONN_MBPS=${CONN_MBPS:-0}
BB=${BB:-target/release/blob-beam}
SERVER=${SERVER:-target/loopback-s3/release/loopback-s3}
DATA_DIR=${DATA_DIR:-target/bench-data}
OUT=${OUT:-$DATA_DIR/results.jsonl}
LABEL=${LABEL:-local}
PERF=${PERF:-0}
STAT=${STAT:-$(command -v perf >/dev/null && echo 1 || echo 0)}
read -r -a BB_ARGS_ARR <<<"${BB_ARGS:-}"
read -r -a BB_GET_ARR <<<"${BB_GET_ARGS:-}"
read -r -a BB_PUT_ARR <<<"${BB_PUT_ARGS:-}"
read -r -a S5_ARGS_ARR <<<"${S5_ARGS:-}"

mkdir -p "$DATA_DIR"
DATA_DIR=$(cd "$DATA_DIR" && pwd)
export AWS_ACCESS_KEY_ID=bench AWS_SECRET_ACCESS_KEY=bench AWS_REGION=us-east-1
unset AWS_SESSION_TOKEN AWS_PROFILE AWS_ENDPOINT_URL AWS_ENDPOINT_URL_S3

for tool in $TOOLS; do
    if [[ $tool == s5cmd ]] && ! command -v s5cmd >/dev/null; then
        echo "s5cmd not found; skipping it" >&2
        TOOLS=${TOOLS//s5cmd/}
    fi
done

port_file="$DATA_DIR/port"
rm -f "$port_file"
"$SERVER" serve --listen 127.0.0.1:0 --ttfb-ms "$TTFB_MS" --conn-mbps "$CONN_MBPS" \
    --port-file "$port_file" 2>"$DATA_DIR/server.log" &
server_pid=$!
trap 'kill "$server_pid" 2>/dev/null || true' EXIT
for _ in $(seq 100); do
    [[ -s $port_file ]] && break
    sleep 0.05
done
port=$(cat "$port_file")
endpoint="http://127.0.0.1:$port"

# drops a file's clean pages so the next read comes from disk
evict() {
    dd if="$1" iflag=nocache count=0 status=none 2>/dev/null || true
}

declare -A expected_b3
source_file() {
    local size=$1 path="$DATA_DIR/src-$1"
    if [[ ! -f $path || $(stat -c %s "$path") != "$size" ]]; then
        "$SERVER" gen "$size" "$path"
    fi
    if [[ -z ${expected_b3[$size]:-} ]]; then
        expected_b3[$size]=$(b3sum --no-names "$path")
    fi
    echo "$path"
}

head_crc() {
    curl -sfI -H 'x-amz-checksum-mode: ENABLED' "$endpoint/bench/$1" |
        tr -d '\r' | awk -F': ' 'tolower($1)=="x-amz-checksum-crc64nvme" {print $2}'
}

# runs "$@" under /usr/bin/time, printing "elapsed rss_kb cpu_pct user sys exit"
# (wall time from the nanosecond clock, since /usr/bin/time rounds to 10 ms)
timed() {
    local stats="$DATA_DIR/time.txt" status=0 start end
    start=$(date +%s%N)
    /usr/bin/time -f '%M %P %U %S' -o "$stats" "$@" >"$DATA_DIR/cmd.out" 2>"$DATA_DIR/cmd.err" || status=$?
    end=$(date +%s%N)
    echo "$(awk -v a="$start" -v b="$end" 'BEGIN { printf "%.4f", (b - a) / 1e9 }') $(tail -1 "$stats" | tr -d '%') $status"
}

declare -A results
# retired instructions in billions, user and kernel, from the last `perf stat` (0 without one)
instructions() {
    local kind=$1
    [[ -s $DATA_DIR/stat.txt ]] || {
        echo 0
        return
    }
    awk -F, -v kind="instructions/$kind" '$3 ~ kind && $1 ~ /^[0-9]+$/ { n += $1 } END { printf "%.3f", n / 1e9 }' "$DATA_DIR/stat.txt"
}

record() {
    local tool=$1 op=$2 size=$3 rep=$4 elapsed=$5 rss_kb=$6 cpu=$7 user=$8 sys=$9 ok=${10} sync_secs=${11}
    local mbps gbps insn_u insn_k
    insn_u=$(instructions u)
    insn_k=$(instructions k)
    mbps=$(awk -v s="$size" -v t="$elapsed" 'BEGIN { printf "%.1f", (t > 0 ? s / 1e6 / t : 0) }')
    gbps=$(awk -v s="$size" -v t="$elapsed" 'BEGIN { printf "%.2f", (t > 0 ? s * 8 / 1e9 / t : 0) }')
    printf '{"label":"%s","tool":"%s","op":"%s","size":%s,"rep":%s,"ttfb_ms":%s,"conn_mbps":%s,"elapsed_secs":%s,"mb_per_sec":%s,"gbps":%s,"peak_rss_mb":%s,"cpu_pct":%s,"user_secs":%s,"sys_secs":%s,"sync_secs":%s,"insn_user_g":%s,"insn_kernel_g":%s,"ok":%s}\n' \
        "$LABEL" "$tool" "$op" "$size" "$rep" "$TTFB_MS" "$CONN_MBPS" "$elapsed" "$mbps" "$gbps" \
        "$(awk -v k="$rss_kb" 'BEGIN { printf "%.0f", k / 1024 }')" "${cpu:-0}" "$user" "$sys" "$sync_secs" \
        "$insn_u" "$insn_k" "$ok" >>"$OUT"
    results["$tool|$op|$size"]+="$elapsed:$mbps:$cpu:$(awk -v k="$rss_kb" 'BEGIN { printf "%.0f", k / 1024 }'):$ok "
}

run_one() {
    local tool=$1 op=$2 size=$3 rep=$4 src dest key elapsed rss cpu user sys status ok=true sync_secs=0
    src=$(source_file "$size")
    local perf=()
    rm -f "$DATA_DIR/stat.txt"
    if [[ $PERF == 1 && $tool == blob-beam && $rep == 1 ]]; then
        perf=(perf record -g -o "$DATA_DIR/perf-$op-$size.data" --)
    elif [[ $STAT == 1 ]]; then
        perf=(perf stat "-x," -e "instructions:u,instructions:k" -o "$DATA_DIR/stat.txt" --)
    fi
    if [[ $op == get ]]; then
        dest="$DATA_DIR/dl-$tool-$size"
        rm -f "$dest" "$dest".blob-beam.*
        sync
        case $tool in
            blob-beam)
                read -r elapsed rss cpu user sys status < <(timed "${perf[@]}" "$BB" get "s3://bench/synth-$size" "$dest" \
                    --endpoint-url "$endpoint" --quiet "${BB_ARGS_ARR[@]}" "${BB_GET_ARR[@]}") ;;
            s5cmd)
                read -r elapsed rss cpu user sys status < <(timed "${perf[@]}" s5cmd --endpoint-url "$endpoint" \
                    cp "${S5_ARGS_ARR[@]}" "s3://bench/synth-$size" "$dest") ;;
        esac
        sync_secs=$( { /usr/bin/time -f '%e' sync -f "$dest" ; } 2>&1 | tail -1)
        if [[ $status != 0 || $(b3sum --no-names "$dest" 2>/dev/null) != "${expected_b3[$size]}" ]]; then
            ok=false
            echo "FAILED $tool get $size (exit $status): $(tail -3 "$DATA_DIR/cmd.err")" >&2
        fi
        rm -f "$dest"
    else
        key="up-$tool-$size-$rep"
        evict "$src"
        case $tool in
            blob-beam)
                read -r elapsed rss cpu user sys status < <(timed "${perf[@]}" "$BB" put "$src" "s3://bench/$key" \
                    --endpoint-url "$endpoint" --provider aws --quiet --state-dir "$DATA_DIR/state" \
                    "${BB_ARGS_ARR[@]}" "${BB_PUT_ARR[@]}") ;;
            s5cmd)
                read -r elapsed rss cpu user sys status < <(timed "${perf[@]}" s5cmd --endpoint-url "$endpoint" \
                    cp "${S5_ARGS_ARR[@]}" "$src" "s3://bench/$key") ;;
        esac
        local crc
        crc=$(head_crc "$key")
        if [[ -z ${expected_crc[$size]:-} && -n $crc ]]; then
            expected_crc[$size]=$crc
        fi
        if [[ $status != 0 || -z $crc || $crc != "${expected_crc[$size]}" ]]; then
            ok=false
            echo "FAILED $tool put $size (exit $status, crc '$crc' vs '${expected_crc[$size]:-}'): $(tail -3 "$DATA_DIR/cmd.err")" >&2
        fi
        curl -sf -X DELETE "$endpoint/bench/$key" >/dev/null || true
    fi
    record "$tool" "$op" "$size" "$rep" "$elapsed" "$rss" "$cpu" "$user" "$sys" "$ok" "$sync_secs"
}

declare -A expected_crc
for size in $SIZES; do
    source_file "$size" >/dev/null
    for op in $OPS; do
        for rep in $(seq "$REPS"); do
            for tool in $TOOLS; do
                run_one "$tool" "$op" "$size" "$rep"
            done
        done
    done
done

median() {
    tr ' ' '\n' | grep -v '^$' | sort -g | awk '{ v[NR] = $1 } END { if (NR == 0) print "-"; else if (NR % 2) print v[(NR + 1) / 2]; else printf "%.3f\n", (v[NR / 2] + v[NR / 2 + 1]) / 2 }'
}

echo
echo "label=$LABEL ttfb_ms=$TTFB_MS conn_mbps=$CONN_MBPS reps=$REPS (medians)"
echo
echo "| tool | op | size | secs | MB/s | Gbit/s | CPU % | peak RSS MB | ok |"
echo "|---|---|---|---|---|---|---|---|---|"
for size in $SIZES; do
    for op in $OPS; do
        for tool in $TOOLS; do
            cell=${results["$tool|$op|$size"]:-}
            [[ -z $cell ]] && continue
            secs=$(tr ' ' '\n' <<<"$cell" | cut -d: -f1 | tr '\n' ' ' | median)
            mbps=$(tr ' ' '\n' <<<"$cell" | cut -d: -f2 | tr '\n' ' ' | median)
            cpu=$(tr ' ' '\n' <<<"$cell" | cut -d: -f3 | tr '\n' ' ' | median)
            rss=$(tr ' ' '\n' <<<"$cell" | cut -d: -f4 | tr '\n' ' ' | median)
            ok=$(grep -q false <<<"$cell" && echo no || echo yes)
            gbps=$(awk -v m="$mbps" 'BEGIN { printf "%.2f", m * 8 / 1000 }')
            echo "| $tool | $op | $((size / 1048576)) MiB | $secs | $mbps | $gbps | $cpu | $rss | $ok |"
        done
    done
done
