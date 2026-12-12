#!/usr/bin/env bash
# Linux equivalent of tests/test-cleanup-reservation.ps1.
# Offline checks: all AWS commands are mocked; no resources are changed.
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd -- "$SCRIPT_DIR/.." && pwd)"
CLEANUP="$ROOT/cleanup.sh"
if [[ ! -f "$CLEANUP" ]]; then
    echo "cleanup.sh not found at $CLEANUP" >&2
    exit 1
fi

work="$(mktemp -d "${TMPDIR:-/tmp}/scales-cleanup-XXXXXXXXXX")"
trap 'rm -rf "$work"' EXIT
mockbin="$work/bin"
mkdir -p "$mockbin"

cat > "$mockbin/aws" <<'MOCK_AWS'
#!/usr/bin/env bash
state="$MOCK_STATE_DIR"
args=("$@")
service="${args[0]:-}"
op="${args[1]:-}"
{ for a in "${args[@]}"; do printf '%s\t' "$a"; done; printf '\n'; } >> "$state/calls.log"

initial="$(cat "$state/initial")"
reads="$(cat "$state/reads" 2>/dev/null || echo 0)"

if [[ "$op" == 'get-capacity-reservation' ]]; then
    reads=$(( reads + 1 ))
    printf '%s' "$reads" > "$state/reads"
    if [[ "$reads" -eq 1 ]]; then
        status="$initial"
    else
        status='CANCELLED'
    fi
    if [[ "$status" == 'CANCELLED' ]]; then allocated=0; else allocated=16; fi
    printf '{"CapacityReservation":{"Status":"%s","AllocatedDpus":%d}}\n' "$status" "$allocated"
    exit 0
fi

if [[ "$op" == 'cancel-capacity-reservation' && "$(cat "$state/fail")" == '1' ]]; then
    exit 1
fi

if [[ "$op" == delete-* && "$initial" != 'NONE' ]]; then
    if [[ "$initial" != 'CANCELLED' && "$reads" -lt 2 ]]; then
        echo 'Deletion occurred before release confirmation' >&2
        exit 1
    fi
fi

printf '{}\n'
MOCK_AWS
chmod +x "$mockbin/aws"

cat > "$mockbin/sleep" <<'MOCK_SLEEP'
#!/usr/bin/env bash
exit 0
MOCK_SLEEP
chmod +x "$mockbin/sleep"

for case in ACTIVE PENDING CANCELLING CANCELLED NONE FAIL; do
    initial="$case"
    fail=0
    if [[ "$case" == 'FAIL' ]]; then
        initial='ACTIVE'
        fail=1
    fi

    printf '%s' "$initial" > "$work/initial"
    printf '%s' "$fail" > "$work/fail"
    : > "$work/reads"
    : > "$work/calls.log"

    if [[ "$case" != 'NONE' ]]; then
        jq -n '{
            Profile: "test-query", CapacityProfile: "test-capacity",
            Region: "us-east-1", Database: "test", Bucket: "test",
            Workgroups: ["test"], CapacityReservation: "scales-two-test-reservation"
        }' > "$work/resources.json"
    else
        jq -n '{
            Profile: "test-query", CapacityProfile: "test-capacity",
            Region: "us-east-1", Database: "test", Bucket: "test",
            Workgroups: ["test"]
        }' > "$work/resources.json"
    fi

    set +e
    output="$(MOCK_STATE_DIR="$work" PATH="$mockbin:$PATH" bash "$CLEANUP" "$work" 2>&1)"
    rc=$?
    set -e

    cancels="$(awk -F'\t' '$2 == "cancel-capacity-reservation" { c++ } END { print c + 0 }' "$work/calls.log")"
    deletes="$(awk -F'\t' '$2 ~ /^delete-/ { c++ } END { print c + 0 }' "$work/calls.log")"

    expected=0
    case "$case" in
        ACTIVE|PENDING|FAIL) expected=1 ;;
    esac
    if [[ "$cancels" -ne "$expected" ]]; then
        echo "Wrong cancellation count: $case (got $cancels, expected $expected)" >&2
        echo "$output" >&2
        exit 1
    fi

    if [[ "$case" == 'FAIL' ]]; then
        if [[ "$rc" -eq 0 || "$deletes" -ne 0 ]]; then
            echo 'Cancellation failure did not prevent deletion' >&2
            echo "$output" >&2
            exit 1
        fi
        if ! grep -q 'Reservation cancellation failed' <<<"$output"; then
            echo 'Unexpected failure message' >&2
            echo "$output" >&2
            exit 1
        fi
    else
        if [[ "$rc" -ne 0 || "$deletes" -eq 0 ]]; then
            echo "Successful cleanup did not finish: $case (rc=$rc)" >&2
            echo "$output" >&2
            exit 1
        fi
    fi

    bad="$(awk -F'\t' '
        $2 == "cancel-capacity-reservation" {
            p = 0; r = 0
            for (i = 1; i <= NF; i++) {
                if ($i == "test-capacity") p = 1
                if ($i == "scales-two-test-reservation") r = 1
            }
            if (!p || !r) print
        }' "$work/calls.log")"
    if [[ -n "$bad" ]]; then
        echo 'Wrong profile or reservation' >&2
        exit 1
    fi

    echo "PASS: cleanup from $case"
done
