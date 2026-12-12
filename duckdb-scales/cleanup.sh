#!/usr/bin/env bash
# Linux equivalent of cleanup.ps1.
#
# Review resources.json and confirm all four queries have stopped. Pass the full
# evidence directory as the first argument (the PowerShell script uses an
# in-file REPLACE_WITH_RUN_DIRECTORY placeholder instead):
#
#   ./cleanup.sh /path/to/scales-two-xxxxxxxxxx
#
# To keep the runner role for another experiment, comment out the two final
# `aws iam` lines. To remove the role, leave them enabled and set their
# --profile to your administrator profile.
set -euo pipefail

RUN_DIRECTORY="${1:-${RUN_DIRECTORY:-REPLACE_WITH_RUN_DIRECTORY}}"
RES="$RUN_DIRECTORY/resources.json"
if [[ ! -f "$RES" ]]; then
    echo "Cannot read $RES" >&2
    exit 1
fi

PROFILE="$(jq -r '.Profile' "$RES")"
REGION="$(jq -r '.Region' "$RES")"
export AWS_PROFILE="$PROFILE"
export AWS_REGION="$REGION"

# Only cancel reservations recorded for this experiment, never unrelated account capacity.
CAPACITY_RESERVATION="$(jq -r '.CapacityReservation // empty' "$RES")"
if [[ -n "$CAPACITY_RESERVATION" ]]; then
    capacity_profile="$(jq -r '.CapacityProfile // .Profile' "$RES")"
    deadline=$(( $(date +%s) + 300 ))
    cancel_requested=false
    while true; do
        if ! raw="$(aws athena get-capacity-reservation \
                --name "$CAPACITY_RESERVATION" \
                --profile "$capacity_profile" \
                --region "$REGION" --output json)"; then
            echo 'Cannot read reservation status; cleanup stopped.' >&2
            exit 1
        fi
        status="$(jq -r '.CapacityReservation.Status' <<<"$raw")"
        allocated="$(jq -r '.CapacityReservation.AllocatedDpus' <<<"$raw")"

        if [[ "$status" == 'CANCELLED' && "$allocated" == '0' ]]; then
            break
        fi
        if [[ "$cancel_requested" == false && "$status" != 'CANCELLING' && "$status" != 'CANCELLED' ]]; then
            if ! aws athena cancel-capacity-reservation \
                    --name "$CAPACITY_RESERVATION" \
                    --profile "$capacity_profile" \
                    --region "$REGION"; then
                echo 'Reservation cancellation failed; cleanup stopped.' >&2
                exit 1
            fi
            cancel_requested=true
        fi
        if [[ $(date +%s) -ge $deadline ]]; then
            echo 'Reservation release is still pending. Check active queries and rerun cleanup after they stop.' >&2
            exit 1
        fi
        echo "Waiting for reservation $CAPACITY_RESERVATION to release its DPUs..."
        sleep 10
    done
    echo "Reservation $CAPACITY_RESERVATION is CANCELLED with zero allocated DPUs."
fi

DATABASE="$(jq -r '.Database' "$RES")"
for table in sales_small catalog_sales; do
    if ! aws glue delete-table --database-name "$DATABASE" --name "$table" \
            --profile "$PROFILE" --region "$REGION"; then
        echo 'Table deletion failed' >&2
        exit 1
    fi
done

if ! aws glue delete-database --name "$DATABASE" --profile "$PROFILE" --region "$REGION"; then
    echo 'Database deletion failed' >&2
    exit 1
fi

mapfile -t groups < <(jq -r '.Workgroups[]' "$RES")
for group in "${groups[@]}"; do
    if ! aws athena delete-work-group --work-group "$group" --recursive-delete-option \
            --profile "$PROFILE" --region "$REGION"; then
        echo 'Workgroup deletion failed' >&2
        exit 1
    fi
done

BUCKET="$(jq -r '.Bucket' "$RES")"
if ! aws s3api delete-object --bucket "$BUCKET" --key small/sales.parquet \
        --profile "$PROFILE" --region "$REGION"; then
    echo 'Object deletion failed' >&2
    exit 1
fi
if ! aws s3api delete-bucket --bucket "$BUCKET" --profile "$PROFILE" --region "$REGION"; then
    echo 'Bucket deletion failed' >&2
    exit 1
fi

# Optional: remove the dedicated IAM role after its tests are complete.
# Failures here are non-fatal, matching the PowerShell script's unchecked calls.
aws iam delete-role-policy --role-name scales-two-runner --policy-name TwoTests --profile default \
    || echo 'Warning: could not delete the runner inline policy' >&2
aws iam delete-role --role-name scales-two-runner --profile default \
    || echo 'Warning: could not delete the runner role' >&2
