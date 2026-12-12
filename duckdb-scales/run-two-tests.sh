#!/usr/bin/env bash
# Linux equivalent of run-two-tests.ps1.
#
# Usage:
#   ./run-two-tests.sh -Profile scales-demo -CapacityProfile admin            # preflight only
#   ./run-two-tests.sh -Profile scales-demo -CapacityProfile admin -Execute   # create resources, run four queries
#
# Flags mirror the PowerShell parameter names. -CaBundle points at a custom
# trusted CA PEM file.
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"

PROFILE='scales-demo'
CA_BUNDLE=''
CAPACITY_PROFILE=''
EXECUTE=false

while [[ $# -gt 0 ]]; do
    case "$1" in
        -Profile|--profile) PROFILE="${2:?missing value}"; shift 2 ;;
        -CapacityProfile|--capacity-profile) CAPACITY_PROFILE="${2:?missing value}"; shift 2 ;;
        -CaBundle|--ca-bundle) CA_BUNDLE="${2:?missing value}"; shift 2 ;;
        -Execute|--execute) EXECUTE=true; shift ;;
        *) echo "Unknown argument: $1" >&2; exit 2 ;;
    esac
done

export AWS_REGION='us-east-1'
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
    if ! reply="$(aws "$@" --profile "$PROFILE" --region us-east-1 --output json)"; then
        echo "AWS command failed: ${1:-} ${2:-}" >&2
        exit 1
    fi
    printf '%s' "$reply"
}

capacity_aws() {
    local reply
    if ! reply="$(aws "$@" --profile "$CAPACITY_PROFILE" --region us-east-1 --output json)"; then
        echo "Capacity command failed: ${1:-} ${2:-}" >&2
        exit 1
    fi
    printf '%s' "$reply"
}

sha256_of() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$1" | awk '{print $1}'
    else
        shasum -a 256 "$1" | awk '{print $1}'
    fi
}

# 1. Check access and the local CLI model.
if [[ -z "$CAPACITY_PROFILE" ]]; then
    echo 'Set -CapacityProfile to an IAM profile permitted to manage Athena reservations.' >&2
    exit 1
fi

identity="$(aws_json sts get-caller-identity)"
account="$(jq -r '.Account' <<<"$identity")"

capacity_identity="$(capacity_aws sts get-caller-identity)"
capacity_account="$(jq -r '.Account' <<<"$capacity_identity")"
if [[ "$capacity_account" != "$account" ]]; then
    echo 'Query and capacity profiles must use the same AWS account.' >&2
    exit 1
fi

engines="$(aws_json athena list-engine-versions)"
if ! jq -e '.EngineVersions | map(.SelectedEngineVersion) | index("DuckDB")' <<<"$engines" >/dev/null; then
    echo 'DuckDB is unavailable here.' >&2
    exit 1
fi

model="$(aws_json athena create-work-group --generate-cli-skeleton input)"
if ! jq -e '.Configuration | has("EngineConfiguration")' <<<"$model" >/dev/null; then
    echo 'Update AWS CLI v2.' >&2
    exit 1
fi

small_file="$SCRIPT_DIR/sales-small.parquet"
manifest_path="$SCRIPT_DIR/small-manifest.json"
if [[ ! -f "$small_file" || ! -f "$manifest_path" ]]; then
    echo 'Missing sales-small.parquet or small-manifest.json.' >&2
    exit 1
fi
expected_hash="$(jq -r '.sha256' "$manifest_path")"
actual_hash="$(sha256_of "$small_file")"
if [[ "$actual_hash" != "$expected_hash" ]]; then
    echo 'Small file checksum differs.' >&2
    exit 1
fi

printf '%s\n' "$identity" | jq '.'
if [[ "$EXECUTE" != true ]]; then
    echo 'Preflight passed. Use -Execute to create resources and run four queries.'
    exit 0
fi

# 2. Save names before creating resources.
suffix="$(head -c 5 /dev/urandom | od -An -tx1 | tr -d ' \n')"
tag="scales-two-$suffix"
db="scales_two_$suffix"
bucket="scales-two-$account-$suffix"
groups=("$tag-v3" "$tag-duckdb" "$tag-v3-reserved16")
reservation="$tag-capacity16"
pass_dir="$SCRIPT_DIR/$tag"

mkdir -p "$pass_dir"
jq -n \
    --arg Account "$account" \
    --arg Profile "$PROFILE" \
    --arg Database "$db" \
    --arg Bucket "$bucket" \
    --arg G0 "${groups[0]}" \
    --arg G1 "${groups[1]}" \
    --arg G2 "${groups[2]}" \
    --arg CapacityReservation "$reservation" \
    --arg CapacityProfile "$CAPACITY_PROFILE" \
    '{
        Account: $Account, Region: "us-east-1", Profile: $Profile,
        Database: $Database, Bucket: $Bucket,
        Workgroups: [$G0, $G1, $G2],
        CapacityReservation: $CapacityReservation,
        CapacityProfile: $CapacityProfile,
        LargeAthenaMode: "Provisioned16"
    }' > "$pass_dir/resources.json"

workgroup_config() {
    local name="$1"
    if [[ "$name" == "${groups[1]}" ]]; then
        jq -n '{
            EnforceWorkGroupConfiguration: true,
            PublishCloudWatchMetricsEnabled: false,
            ManagedQueryResultsConfiguration: { Enabled: true },
            EngineVersion: { SelectedEngineVersion: "DuckDB" },
            EngineConfiguration: {
                Classifications: [{
                    Name: "athena-execution-properties",
                    Properties: { "min-dpu-count": "0.25", "max-dpu-count": "16" }
                }]
            }
        }'
    elif [[ "$name" == "${groups[2]}" ]]; then
        jq -n '{
            EnforceWorkGroupConfiguration: true,
            PublishCloudWatchMetricsEnabled: false,
            ManagedQueryResultsConfiguration: { Enabled: true },
            EngineVersion: { SelectedEngineVersion: "Athena engine version 3" },
            EngineConfiguration: {
                Classifications: [{
                    Name: "athena-query-engine-properties",
                    Properties: { "min-dpu-count": "16", "max-dpu-count": "16" }
                }]
            }
        }'
    else
        jq -n '{
            EnforceWorkGroupConfiguration: true,
            PublishCloudWatchMetricsEnabled: false,
            ManagedQueryResultsConfiguration: { Enabled: true },
            EngineVersion: { SelectedEngineVersion: "Athena engine version 3" }
        }'
    fi
}

# 3. Create three workgroups with managed query results.
for name in "${groups[@]}"; do
    cfg_path="$pass_dir/$name-config.json"
    workgroup_config "$name" > "$cfg_path"
    aws_json athena create-work-group --name "$name" --configuration "file://$cfg_path" >/dev/null
    aws_json athena get-work-group --work-group "$name" > "$pass_dir/$name-workgroup.json"
done

# 4. Upload the small data file to a private bucket.
aws_json s3api create-bucket --bucket "$bucket" >/dev/null
block='BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true'
aws_json s3api put-public-access-block --bucket "$bucket" --public-access-block-configuration "$block" >/dev/null
aws_json s3api put-object --bucket "$bucket" --key 'small/sales.parquet' --body "$small_file" >/dev/null

# 5. Register both datasets in Glue.
database_input="$pass_dir/database.json"
jq -n --arg Name "$db" '{ Name: $Name, Description: "Two Athena engine comparisons" }' > "$database_input"
aws_json glue create-database --database-input "file://$database_input" >/dev/null

source_bucket='blogpost-sparkoneks-us-east-1'
prefix='blog/BLOG_TPCDS-TEST-3T-partitioned/catalog_sales/'
template_path="$SCRIPT_DIR/table-template.json"
for kind in small large; do
    if [[ "$kind" == 'small' ]]; then
        table="$(jq --arg loc "s3://$bucket/small/" \
            '.Name = "sales_small" | .PartitionKeys = [] | .StorageDescriptor.Location = $loc' \
            "$template_path")"
    else
        table="$(jq --arg loc "s3://$source_bucket/${prefix}" \
            '.Name = "catalog_sales" | .StorageDescriptor.Location = $loc' \
            "$template_path")"
    fi
    path="$pass_dir/$kind-table.json"
    printf '%s\n' "$table" > "$path"
    aws_json glue create-table --database-name "$db" --table-input "file://$path" >/dev/null
done

listing="$(aws_json s3api list-objects-v2 --bucket "$source_bucket" --prefix "$prefix")"
files="$(jq -c '[.Contents[]? | select(.Key | endswith(".parquet"))]' <<<"$listing")"
if [[ "$(jq 'length' <<<"$files")" -eq 0 ]]; then
    echo 'No large dataset files found.' >&2
    exit 1
fi
printf '%s\n' "$files" > "$pass_dir/large-manifest.json"

values_json="$(jq -c '[.[] | .Key | capture("/cs_sold_date_sk=(?<v>[^/]+)/")? | .v] | unique' <<<"$files")"
total="$(jq 'length' <<<"$values_json")"
large_table="$pass_dir/large-table.json"
for (( offset = 0; offset < total; offset += 100 )); do
    last=$(( offset + 99 ))
    if (( last >= total )); then
        last=$(( total - 1 ))
    fi
    entries="$(jq -cn \
        --arg bucket "$source_bucket" \
        --arg prefix "$prefix" \
        --argjson offset "$offset" \
        --argjson last "$last" \
        --argjson values "$values_json" \
        --slurpfile lt "$large_table" '
        [ $values[$offset:$last+1][] as $v |
          {
            Values: [ $v ],
            StorageDescriptor: ($lt[0].StorageDescriptor + {
              Location: ("s3://" + $bucket + "/" + $prefix + "cs_sold_date_sk=" + $v + "/")
            })
          } ]')"
    path="$pass_dir/partitions-$offset.json"
    printf '%s\n' "$entries" > "$path"
    reply="$(aws_json glue batch-create-partition \
        --database-name "$db" --table-name 'catalog_sales' \
        --partition-input-list "file://$path")"
    if [[ -n "$(jq -r '.Errors // empty' <<<"$reply")" ]]; then
        jq '.Errors' <<<"$reply" >&2
        exit 1
    fi
done

registered="$(aws_json glue get-partitions --database-name "$db" --table-name 'catalog_sales')"
actual_json="$(jq -c '[.Partitions[].Values[0]] | unique' <<<"$registered")"
if [[ "$(jq -c '.' <<<"$values_json")" != "$(jq -c '.' <<<"$actual_json")" ]]; then
    echo 'Partition registration differs from S3.' >&2
    exit 1
fi

# 6. Submit and collect the four timed queries.
ACTIVE_QUERY_ID=''
run_query() {
    local label="$1" name="$2" sql="$3"
    local id q state deadline stopping=false attempt dpu

    printf '%s\n' "$sql" > "$pass_dir/$label.sql"
    local args=(athena start-query-execution --work-group "$name" --query-string "$sql")
    if [[ "$name" != "${groups[1]}" ]]; then
        args+=(--result-reuse-configuration 'ResultReuseByAgeConfiguration={Enabled=false}')
    fi
    id="$(aws_json "${args[@]}" | jq -r '.QueryExecutionId')"
    ACTIVE_QUERY_ID="$id"
    printf '%s\n' "$id" > "$pass_dir/$label-id.txt"

    deadline=$(( $(date +%s) + 300 ))
    while true; do
        q="$(aws_json athena get-query-execution --query-execution-id "$id")"
        printf '%s\n' "$q" | jq '.QueryExecution' > "$pass_dir/$label-execution.json"
        state="$(jq -r '.QueryExecution.Status.State' <<<"$q")"
        if [[ "$state" == 'SUCCEEDED' || "$state" == 'FAILED' || "$state" == 'CANCELLED' ]]; then
            break
        fi
        if [[ "$stopping" == false && $(date +%s) -ge $deadline ]]; then
            aws_json athena stop-query-execution --query-execution-id "$id" >/dev/null
            stopping=true
        fi
        sleep 2
    done

    if [[ "$state" != 'SUCCEEDED' ]]; then
        jq '.QueryExecution.Status' <<<"$q" >&2
        exit 1
    fi
    if [[ "$(jq -r '.QueryExecution.Statistics.ResultReuseInformation.ReusedPreviousResult // false' <<<"$q")" == 'true' ]]; then
        echo 'Result reuse invalidates this timing.' >&2
        exit 1
    fi

    if [[ "$label" == 'large-v3' ]]; then
        # A configured reservation alone is insufficient evidence of its use.
        attempt=0
        while (( attempt < 6 )) && [[ -z "$(jq -r '.QueryExecution.Statistics.DpuCount // empty' <<<"$q")" ]]; do
            sleep 20
            q="$(aws_json athena get-query-execution --query-execution-id "$id")"
            printf '%s\n' "$q" | jq '.QueryExecution' > "$pass_dir/$label-execution.json"
            attempt=$(( attempt + 1 ))
        done
        dpu="$(jq -r '.QueryExecution.Statistics.DpuCount // empty' <<<"$q")"
        if [[ "$dpu" != '16' ]]; then
            echo 'Large Athena query did not report 16 DPUs. Evidence retained; do not include it as a verified comparison.' >&2
            exit 1
        fi
    fi

    aws_json athena get-query-results --query-execution-id "$id" > "$pass_dir/$label-results.json"
}

small_sql="$(cat "$SCRIPT_DIR/small.sql")"
small_sql="${small_sql//scales_demo./${db}.}"
large_sql="$(cat "$SCRIPT_DIR/large.sql")"
large_sql="${large_sql//scales_demo./${db}.}"

run_query 'small-v3' "${groups[0]}" "$small_sql"
run_query 'small-duckdb' "${groups[1]}" "$small_sql"
run_query 'large-duckdb' "${groups[1]}" "$large_sql"

# Stop an outstanding query before releasing its capacity on an error or interruption,
# then preserve data/history but release continuously billed reservation capacity.
release_reservation() {
    set +e
    if [[ -n "$ACTIVE_QUERY_ID" ]]; then
        local active_state
        active_state="$(aws athena get-query-execution \
            --query-execution-id "$ACTIVE_QUERY_ID" \
            --profile "$PROFILE" --region us-east-1 --output json 2>/dev/null \
            | jq -r '.QueryExecution.Status.State // empty')"
        if [[ "$active_state" == 'RUNNING' || "$active_state" == 'QUEUED' ]]; then
            aws athena stop-query-execution \
                --query-execution-id "$ACTIVE_QUERY_ID" \
                --profile "$PROFILE" --region us-east-1 >/dev/null 2>&1
        fi
    fi
    if ! aws athena cancel-capacity-reservation --name "$reservation" \
            --profile "$CAPACITY_PROFILE" --region us-east-1 >/dev/null 2>&1; then
        echo "Check reservation $reservation immediately using profile $CAPACITY_PROFILE. Capacity release was not confirmed." >&2
        return 0
    fi
    local release_deadline cap status allocated
    release_deadline=$(( $(date +%s) + 300 ))
    while true; do
        if cap="$(aws athena get-capacity-reservation --name "$reservation" \
                --profile "$CAPACITY_PROFILE" --region us-east-1 --output json 2>/dev/null)"; then
            printf '%s\n' "$cap" | jq '.' > "$pass_dir/reservation-final.json" 2>/dev/null
            status="$(jq -r '.CapacityReservation.Status // empty' <<<"$cap")"
            allocated="$(jq -r '.CapacityReservation.AllocatedDpus // empty' <<<"$cap")"
            if [[ "$status" == 'CANCELLED' && "$allocated" == '0' ]]; then
                break
            fi
        fi
        if [[ $(date +%s) -ge $release_deadline ]]; then
            echo "Check reservation $reservation immediately using profile $CAPACITY_PROFILE. Capacity release was not confirmed." >&2
            break
        fi
        sleep 10
    done
    return 0
}

trap 'status=$?; trap - EXIT; release_reservation; exit "$status"' EXIT

# Only the large Athena query uses reserved capacity. No on-demand large query is submitted.
capacity_aws athena create-capacity-reservation --name "$reservation" --target-dpus 16 >/dev/null
deadline=$(( $(date +%s) + 1920 ))
while true; do
    cap="$(capacity_aws athena get-capacity-reservation --name "$reservation")"
    printf '%s\n' "$cap" | jq '.' > "$pass_dir/reservation.json"
    status="$(jq -r '.CapacityReservation.Status // empty' <<<"$cap")"
    allocated="$(jq -r '.CapacityReservation.AllocatedDpus // empty' <<<"$cap")"
    if [[ "$status" == 'ACTIVE' && "$allocated" == '16' ]]; then
        break
    fi
    if [[ "$status" == 'FAILED' || "$status" == 'CANCELLED' ]] || [[ $(date +%s) -ge $deadline ]]; then
        echo '16-DPU reservation unavailable.' >&2
        exit 1
    fi
    echo 'Waiting for 16-DPU reservation allocation...'
    sleep 20
done

assignment_path="$pass_dir/capacity-assignments.json"
jq -n --arg g "${groups[2]}" '[{ WorkGroupNames: [ $g ] }]' > "$assignment_path"
capacity_aws athena put-capacity-assignment-configuration \
    --capacity-reservation-name "$reservation" \
    --capacity-assignments "file://$assignment_path" >/dev/null
capacity_aws athena get-capacity-assignment-configuration \
    --capacity-reservation-name "$reservation" > "$pass_dir/capacity-assignment-confirmed.json"

# Assignment visibility and effective query routing can differ temporarily.
for _ in 1 2; do
    echo 'Allowing capacity assignment to settle...'
    sleep 30
done
run_query 'large-v3' "${groups[2]}" "$large_sql"

release_reservation
trap - EXIT

echo "Queries finished. Evidence directory: $pass_dir"
echo 'Run collect-results.sh after a few minutes for delayed DPU usage.'
