#!/usr/bin/env bash
# Linux equivalent of configure-iam.ps1.
# Run from this directory using an administrator profile.
#
# Override the defaults with environment variables, for example:
#   ADMIN_PROFILE=admin SOURCE_PROFILE=admin \
#   TRUSTED_PRINCIPAL_ARN=arn:aws:iam::123456789012:role/MyRole \
#     ./configure-iam.sh
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"

ADMIN_PROFILE="${ADMIN_PROFILE:-default}"
SOURCE_PROFILE="${SOURCE_PROFILE:-default}"
TRUSTED_PRINCIPAL_ARN="${TRUSTED_PRINCIPAL_ARN:-REPLACE_WITH_YOUR_IAM_USER_OR_ROLE_ARN}"
ROLE_NAME='scales-two-runner'
POLICY_NAME='TwoTests'
DEMO_PROFILE='scales-demo'
REGION='us-east-1'

if ! account="$(aws sts get-caller-identity --profile "$ADMIN_PROFILE" --query Account --output text)"; then
    echo 'Administrator identity check failed' >&2
    exit 1
fi

case "$TRUSTED_PRINCIPAL_ARN" in
    REPLACE*)
        echo 'Set the trusted IAM principal ARN first' >&2
        exit 1
        ;;
esac

trust="$SCRIPT_DIR/trust.json"
policy="$SCRIPT_DIR/runner-policy.json"

jq -n --arg arn "$TRUSTED_PRINCIPAL_ARN" '{
    Version: "2012-10-17",
    Statement: [
        { Effect: "Allow", Action: "sts:AssumeRole", Principal: { AWS: $arn } }
    ]
}' > "$trust"

sed "s/ACCOUNT_ID/${account}/g" "$SCRIPT_DIR/runner-policy.template.json" > "$policy"

if ! aws iam create-role \
        --role-name "$ROLE_NAME" \
        --assume-role-policy-document "file://$trust" \
        --profile "$ADMIN_PROFILE"; then
    echo 'Role creation failed; inspect any existing role before retrying' >&2
    exit 1
fi

if ! aws iam put-role-policy \
        --role-name "$ROLE_NAME" \
        --policy-name "$POLICY_NAME" \
        --policy-document "file://$policy" \
        --profile "$ADMIN_PROFILE"; then
    echo 'Policy attachment failed' >&2
    exit 1
fi

# The source profile must authenticate the identity named in the trust policy.
aws configure set role_arn "arn:aws:iam::${account}:role/${ROLE_NAME}" --profile "$DEMO_PROFILE"
aws configure set source_profile "$SOURCE_PROFILE" --profile "$DEMO_PROFILE"
aws configure set region "$REGION" --profile "$DEMO_PROFILE"
aws sts get-caller-identity --profile "$DEMO_PROFILE"
