#!/usr/bin/env bash
# Linux equivalent of collect-results.ps1.
#
# Usage:
#   ./collect-results.sh <run-directory> [ca-bundle]
set -euo pipefail

usage() {
    echo "Usage: $0 <run-directory> [ca-bundle]" >&2
    exit 2
}

RUN_DIR="${1:-}"
CA_BUNDLE="${2:-}"
if [[ -z "$RUN_DIR" ]]; then
    usage
fi
if [[ ! -d "$RUN_DIR" ]]; then
    echo "Run directory not found: $RUN_DIR" >&2
    exit 1
fi

RES="$RUN_DIR/resources.json"
if [[ ! -f "$RES" ]]; then
    echo "resources.json not found: $RES" >&2
    exit 1
fi

PROFILE="$(jq -r '.Profile' "$RES")"
REGION="$(jq -r '.Region' "$RES")"
export AWS_REGION="$REGION"
export AWS_PROFILE="$PROFILE"
export AWS_PAGER=''
if [[ -n "$CA_BUNDLE" ]]; then
    if command -v realpath >/dev/null 2>&1; then
        export AWS_CA_BUNDLE="$(realpath "$CA_BUNDLE")"
    else
        export AWS_CA_BUNDLE="$CA_BUNDLE"
    fi
fi

aws_json() {
    local reply
    if ! reply="$(aws "$@" --profile "$PROFILE" --region "$REGION" --output json)"; then
        echo "AWS command failed: ${1:-} ${2:-}" >&2
        exit 1
    fi
    printf '%s' "$reply"
}

tmp="$(mktemp)"
trap 'rm -f "$tmp"' EXIT
: > "$tmp"

for kind in small large; do
    baseline=''
    for engine in v3 duckdb; do
        label="${kind}-${engine}"
        id="$(cat "$RUN_DIR/$label-id.txt")"

        raw="$(aws_json athena get-query-execution --query-execution-id "$id")"
        printf '%s\n' "$raw" | jq '.QueryExecution' > "$RUN_DIR/$label-execution.json"

        state="$(jq -r '.QueryExecution.Status.State' <<<"$raw")"
        if [[ "$state" != 'SUCCEEDED' ]]; then
            echo "Query state is $state" >&2
            exit 1
        fi

        if [[ "$(jq -r '.QueryExecution.Statistics.ResultReuseInformation.ReusedPreviousResult // false' <<<"$raw")" == 'true' ]]; then
            echo 'Result reuse invalidates this timing' >&2
            exit 1
        fi

        # Normalize the ordered result rows exactly like the PowerShell script:
        # warehouse is a string (or "<null>"), the other cells become numbers.
        canonical="$(jq -c '
            (.ResultSet.Rows // []) | .[1:] | map({
                Warehouse: (.Data[0].VarCharValue // "<null>"),
                Rows: ((.Data[1].VarCharValue // "0") | tonumber),
                Units: ((.Data[2].VarCharValue) as $v | if $v == null then null else ($v | tonumber) end),
                Profit: ((.Data[3].VarCharValue) as $v | if $v == null then null else ($v | tonumber) end)
            })' "$RUN_DIR/$label-results.json")"

        if [[ -z "$baseline" ]]; then
            baseline="$canonical"
        elif [[ "$canonical" != "$baseline" ]]; then
            echo "Results differ for $kind" >&2
            exit 1
        fi

        count="$(jq '[.[].Rows] | add // 0' <<<"$canonical")"
        if [[ "$kind" == 'small' && "$count" -ne 250000 ]]; then
            echo 'Unexpected small dataset row count' >&2
            exit 1
        fi

        dpu="$(jq -r '.QueryExecution.Statistics.DpuCount // empty' <<<"$raw")"
        large_mode="$(jq -r '.LargeAthenaMode // empty' "$RES")"
        if [[ "$kind" == 'large' && "$engine" == 'v3' && "$large_mode" == 'Provisioned16' && "$dpu" != '16' ]]; then
            echo 'Large Athena measurement is not verified at 16 DPUs; no comparison exported.' >&2
            exit 1
        fi

        if [[ "$engine" == 'v3' ]]; then
            distributed='N/A'
        elif [[ -z "$dpu" ]]; then
            distributed='Pending metrics'
        elif (( dpu > 4 )); then
            distributed='Confirmed'
        else
            distributed='Unconfirmed'
        fi

        eff="$(jq -r '.QueryExecution.EngineVersion.EffectiveEngineVersion // empty' <<<"$raw")"
        total_ms="$(jq -r '.QueryExecution.Statistics.TotalExecutionTimeInMillis // empty' <<<"$raw")"
        engine_ms="$(jq -r '.QueryExecution.Statistics.EngineExecutionTimeInMillis // empty' <<<"$raw")"
        queue_ms="$(jq -r '.QueryExecution.Statistics.QueryQueueTimeInMillis // empty' <<<"$raw")"
        scanned="$(jq -r '.QueryExecution.Statistics.DataScannedInBytes // empty' <<<"$raw")"
        dpu_ms="$(jq -r '.QueryExecution.Statistics.DpuConsumedInMillis // empty' <<<"$raw")"

        jq -cn \
            --arg Dataset "$kind" \
            --arg Engine "$eff" \
            --arg QueryId "$id" \
            --argjson Rows "$count" \
            --argjson TotalMs "${total_ms:-null}" \
            --argjson EngineMs "${engine_ms:-null}" \
            --argjson QueueMs "${queue_ms:-null}" \
            --argjson ScannedBytes "${scanned:-null}" \
            --argjson PeakDPUs "${dpu:-null}" \
            --argjson DpuMillis "${dpu_ms:-null}" \
            --arg Distributed "$distributed" \
            '{
                Dataset: $Dataset, Engine: $Engine, QueryId: $QueryId, Rows: $Rows,
                TotalMs: $TotalMs, EngineMs: $EngineMs, QueueMs: $QueueMs,
                ScannedBytes: $ScannedBytes, PeakDPUs: $PeakDPUs, DpuMillis: $DpuMillis,
                Distributed: $Distributed
            }' >> "$tmp"
    done
done

MEASUREMENTS="$RUN_DIR/measurements.csv"
jq -rs '
    (["Dataset","Engine","QueryId","Rows","TotalMs","EngineMs","QueueMs","ScannedBytes","PeakDPUs","DpuMillis","Distributed"] | @csv),
    (.[] | [.Dataset,.Engine,.QueryId,.Rows,.TotalMs,.EngineMs,.QueueMs,.ScannedBytes,.PeakDPUs,.DpuMillis,.Distributed] | @csv)
' "$tmp" > "$MEASUREMENTS"

echo
if command -v column >/dev/null 2>&1; then
    jq -rs '
        (["Dataset","Engine","Rows","TotalMs","PeakDPUs","Distributed"] | join("\t")),
        (.[] | [.Dataset,.Engine,(.Rows|tostring),((.TotalMs // "")|tostring),((.PeakDPUs // "")|tostring),.Distributed] | join("\t"))
    ' "$tmp" | column -t -s $'\t'
else
    jq -rs '
        (["Dataset","Engine","Rows","TotalMs","PeakDPUs","Distributed"] | join("\t")),
        (.[] | [.Dataset,.Engine,(.Rows|tostring),((.TotalMs // "")|tostring),((.PeakDPUs // "")|tostring),.Distributed] | join("\t"))
    ' "$tmp"
fi
