#!/usr/bin/env bash
# Linux equivalent of tests/test-provisioned-workflow.ps1.
# Offline workflow regression checks. No AWS requests are sent.
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd -- "$SCRIPT_DIR/.." && pwd)"

testdir="$(mktemp -d "${TMPDIR:-/tmp}/scales-workflow-XXXXXXXXXX")"
trap 'rm -rf "$testdir"' EXIT
mockbin="$testdir/bin"
mkdir -p "$mockbin"

for f in run-two-tests.sh sales-small.parquet small-manifest.json table-template.json small.sql large.sql; do
    cp "$ROOT/$f" "$testdir/"
done

cat > "$mockbin/aws" <<'MOCK_AWS'
#!/usr/bin/env bash
state="$MOCK_STATE_DIR"
args=("$@")
service="${args[0]:-}"
op="${args[1]:-}"

get_arg() {
    local key="$1" i
    for (( i = 0; i < ${#args[@]}; i++ )); do
        if [[ "${args[i]}" == "$key" ]]; then
            printf '%s' "${args[i+1]}"
            return 0
        fi
    done
    return 1
}
has_arg() {
    local key="$1" a
    for a in "${args[@]}"; do
        [[ "$a" == "$key" ]] && return 0
    done
    return 1
}

case "$op" in
    get-caller-identity)
        printf '{"Account":"123456789012","Arn":"arn:aws:iam::123456789012:user/test"}\n'
        ;;
    list-engine-versions)
        printf '{"EngineVersions":[{"SelectedEngineVersion":"DuckDB"}]}\n'
        ;;
    create-work-group)
        if has_arg --generate-cli-skeleton; then
            printf '{"Configuration":{"EngineConfiguration":{}}}\n'
        else
            name="$(get_arg --name)"
            file="$(get_arg --configuration)"
            file="${file#file://}"
            cp "$file" "$state/config-$name.json"
            printf '{}\n'
        fi
        ;;
    get-work-group)
        name="$(get_arg --work-group)"
        if [[ -f "$state/config-$name.json" ]]; then
            jq -cn --slurpfile cfg "$state/config-$name.json" '{WorkGroup:{Configuration:$cfg[0]}}'
        else
            printf '{"WorkGroup":{"Configuration":{}}}\n'
        fi
        ;;
    list-objects-v2)
        printf '{"Contents":[{"Key":"blog/BLOG_TPCDS-TEST-3T-partitioned/catalog_sales/cs_sold_date_sk=1/x.parquet","Size":1}]}\n'
        ;;
    get-partitions)
        printf '{"Partitions":[{"Values":["1"]}]}\n'
        ;;
    start-query-execution)
        n=$(( $(wc -l < "$state/submits.jsonl") + 1 ))
        id="query-$n"
        group="$(get_arg --work-group)"
        sql="$(get_arg --query-string)"
        reuse=false
        if has_arg --result-reuse-configuration; then reuse=true; fi
        jq -cn --arg Id "$id" --arg Group "$group" --arg Sql "$sql" --argjson Reuse "$reuse" \
            '{Id:$Id,Group:$Group,Sql:$Sql,Reuse:$Reuse}' >> "$state/submits.jsonl"
        printf '{"QueryExecutionId":"%s"}\n' "$id"
        ;;
    get-query-execution)
        id="$(get_arg --query-execution-id)"
        item="$(jq -c --arg id "$id" 'select(.Id == $id)' "$state/submits.jsonl")"
        group="$(jq -r '.Group' <<<"$item")"
        reported="$(cat "$state/reported_dpus" 2>/dev/null || true)"
        if [[ "$group" == *-reserved16 ]]; then
            if [[ -n "$reported" ]]; then dpu="$reported"; else dpu='null'; fi
            stats="$(jq -cn --argjson dpu "$dpu" \
                '{TotalExecutionTimeInMillis:100,ResultReuseInformation:{ReusedPreviousResult:false},DpuCount:$dpu}')"
        else
            stats='{"TotalExecutionTimeInMillis":100,"ResultReuseInformation":{"ReusedPreviousResult":false}}'
        fi
        jq -cn --argjson stats "$stats" '{QueryExecution:{Status:{State:"SUCCEEDED"},Statistics:$stats}}'
        ;;
    get-query-results)
        printf '{"ResultSet":{"Rows":[]}}\n'
        ;;
    get-capacity-reservation)
        if [[ "$(cat "$state/cancelled" 2>/dev/null || echo 0)" == '1' ]]; then
            printf '{"CapacityReservation":{"Status":"CANCELLED","AllocatedDpus":0}}\n'
        else
            printf '{"CapacityReservation":{"Status":"ACTIVE","AllocatedDpus":16}}\n'
        fi
        ;;
    put-capacity-assignment-configuration)
        file="$(get_arg --capacity-assignments)"
        file="${file#file://}"
        if [[ "$(jq -r 'if type == "array" then "array" else "no" end' "$file")" != 'array' ]]; then
            echo 'Assignment must serialize as a JSON array' >&2
            exit 1
        fi
        jq -r '.[0].WorkGroupNames[0]' "$file" > "$state/assigned"
        printf '{}\n'
        ;;
    cancel-capacity-reservation)
        printf '1' > "$state/cancelled"
        printf '{}\n'
        ;;
    *)
        printf '{}\n'
        ;;
esac
MOCK_AWS
chmod +x "$mockbin/aws"

cat > "$mockbin/sleep" <<'MOCK_SLEEP'
#!/usr/bin/env bash
exit 0
MOCK_SLEEP
chmod +x "$mockbin/sleep"

for expected in 16 8 null; do
    rm -f "$testdir"/config-*.json
    : > "$testdir/submits.jsonl"
    : > "$testdir/cancelled"
    rm -f "$testdir/assigned"
    if [[ "$expected" == 'null' ]]; then
        : > "$testdir/reported_dpus"
    else
        printf '%s' "$expected" > "$testdir/reported_dpus"
    fi

    set +e
    output="$(cd "$testdir" && MOCK_STATE_DIR="$testdir" PATH="$mockbin:$PATH" \
        bash "$testdir/run-two-tests.sh" -Profile test -CapacityProfile capacity -Execute 2>&1)"
    rc=$?
    set -e

    failed=false
    if [[ "$rc" -ne 0 ]]; then failed=true; fi

    submits="$(wc -l < "$testdir/submits.jsonl")"
    if [[ "$submits" -ne 4 ]]; then
        echo 'Expected four submissions' >&2
        echo "$output" >&2
        exit 1
    fi

    large_count="$(jq -sr '[.[] | select(.Sql | test("\\.catalog_sales"))] | length' "$testdir/submits.jsonl")"
    if [[ "$large_count" -ne 2 ]]; then
        echo 'Expected two large submissions' >&2
        echo "$output" >&2
        exit 1
    fi

    large_groups=()
    while IFS= read -r g; do large_groups+=("$g"); done < <(
        jq -sr '.[] | select(.Sql | test("\\.catalog_sales")) | .Group' "$testdir/submits.jsonl"
    )
    g_duckdb="${large_groups[0]}"
    g_reserved="${large_groups[1]}"
    if [[ "$g_duckdb" != *-duckdb ]]; then
        echo 'Large query routed to wrong engine/workgroup' >&2
        exit 1
    fi
    if [[ "$g_reserved" != *-reserved16 ]]; then
        echo 'Large query routed to wrong engine/workgroup' >&2
        exit 1
    fi

    reuse="$(jq -sr --arg g "$g_reserved" '[.[] | select(.Group == $g)][0].Reuse' "$testdir/submits.jsonl")"
    if [[ "$reuse" != 'true' ]]; then
        echo 'Athena result reuse not explicitly disabled' >&2
        exit 1
    fi

    s0="$(jq -sr '.[0].Group' "$testdir/submits.jsonl")"
    s1="$(jq -sr '.[1].Group' "$testdir/submits.jsonl")"
    if [[ "$s0" != *-v3 ]]; then
        echo 'Small test changed' >&2
        exit 1
    fi
    if [[ "$s1" != *-duckdb ]]; then
        echo 'Small test changed' >&2
        exit 1
    fi

    if [[ "$(cat "$testdir/cancelled")" != '1' ]]; then
        echo 'Reservation not cancelled' >&2
        exit 1
    fi

    if [[ "$(cat "$testdir/assigned")" != "$g_reserved" ]]; then
        echo 'Wrong reservation assignment' >&2
        exit 1
    fi

    minp="$(jq -r '.EngineConfiguration.Classifications[0].Properties."min-dpu-count"' "$testdir/config-$g_reserved.json")"
    maxp="$(jq -r '.EngineConfiguration.Classifications[0].Properties."max-dpu-count"' "$testdir/config-$g_reserved.json")"
    if [[ "$minp" != '16' || "$maxp" != '16' ]]; then
        echo 'Wrong capacity limits' >&2
        exit 1
    fi

    if [[ "$expected" == '16' ]]; then
        if [[ "$failed" != false ]]; then
            echo 'DPU verification failed' >&2
            echo "$output" >&2
            exit 1
        fi
    else
        if [[ "$failed" != true ]]; then
            echo 'DPU verification failed' >&2
            echo "$output" >&2
            exit 1
        fi
        if ! grep -q 'did not report 16 DPUs' <<<"$output"; then
            echo 'Unexpected failure message' >&2
            echo "$output" >&2
            exit 1
        fi
    fi

    echo "PASS: reported DPUs=$expected; routing, reuse, capacity limits and release verified"
done
