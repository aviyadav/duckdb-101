# Testing DuckDB Scales through Amazon Athena

Two input sizes, two Athena engines, four timed SELECT queries. The subject is DuckDB Scales distributed execution through the Amazon Athena powered by DuckDB preview. The small test compares on-demand Athena v3 with DuckDB. The large test compares DuckDB capped at 16 DPUs with Athena v3 on a dedicated 16-DPU reservation. It does not submit a large query to the on-demand Athena workgroup.

**Status:** The individual query and reservation operations have been exercised in AWS. This revised combined workflow has local syntax and mocked workflow checks; it has not yet been rerun end-to-end in AWS. Running it creates resources and incurs query and reserved-capacity charges.

The scripts are supplied in two forms: PowerShell for Windows and an equivalent bash implementation for Linux. Both drive the same AWS workflow and write the same evidence files. The table below lists each pair, and [PLAYBOOK.md](PLAYBOOK.md) contains a complete Linux runbook.

## Files and responsibilities

| PowerShell | Linux shell | What it does |
| --- | --- | --- |
| [configure-iam.ps1](configure-iam.ps1) | [configure-iam.sh](configure-iam.sh) | Creates the runner role, attaches its policy and configures the local `scales-demo` profile. |
| [runner-policy.template.json](runner-policy.template.json) | *(shared)* | Defines access to the experiment's workgroups, Glue definitions, private S3 objects and public input. |
| [run-two-tests.ps1](run-two-tests.ps1) | [run-two-tests.sh](run-two-tests.sh) | Checks prerequisites, creates resources, registers input, submits four queries and saves evidence. |
| [table-template.json](table-template.json) | *(shared)* | Describes the 33 Parquet columns and the large table's date partition key for Glue. |
| [small.sql](small.sql), [large.sql](large.sql) | *(shared)* | Run the same warehouse aggregation against the two input tables. |
| [sales-small.parquet](sales-small.parquet), [small-manifest.json](small-manifest.json) | *(shared)* | Supply the 250,000-row input and its checksum/provenance. |
| [collect-results.ps1](collect-results.ps1) | [collect-results.sh](collect-results.sh) | Compares results and exports timing and DPU statistics to `measurements.csv`. |
| [cleanup.ps1](cleanup.ps1) | [cleanup.sh](cleanup.sh) | Removes recorded experiment resources after review. |
| [tests/test-cleanup-reservation.ps1](tests/test-cleanup-reservation.ps1) | [tests/test-cleanup-reservation.sh](tests/test-cleanup-reservation.sh) | Offline reservation-cleanup state checks; no AWS calls. |
| [tests/test-provisioned-workflow.ps1](tests/test-provisioned-workflow.ps1) | [tests/test-provisioned-workflow.sh](tests/test-provisioned-workflow.sh) | Offline end-to-end workflow checks; no AWS calls. |
| — | [PLAYBOOK.md](PLAYBOOK.md) | Linux runbook covering setup, execution, collection, cleanup and the offline tests. |

The PowerShell scripts require Windows PowerShell. The Linux shell scripts require bash, AWS CLI v2, [`jq`](https://jqlang.github.io/jq/) and `sha256sum` (or `shasum`). Make them executable once:

```bash
chmod +x configure-iam.sh collect-results.sh cleanup.sh run-two-tests.sh \
  tests/test-cleanup-reservation.sh tests/test-provisioned-workflow.sh
```

The steps below show both forms. The shared JSON, SQL and Parquet files are used unchanged on both platforms.

## 1. Get the files

Install Git and current AWS CLI v2. In Windows PowerShell, choose your parent directory and enter:

```powershell
git clone https://github.com/taupirho/duckdb-scales.git
Set-Location .\duckdb-scales
Get-Location
aws --version
aws configure list-profiles
```

`Get-Location` prints the absolute directory used for subsequent commands. Keep all supplied files together. Run commands beginning `.\` in this directory. You can also download the repository ZIP, extract it and use `Set-Location` with the full extracted directory path.

On Linux, use `cd` and `pwd` for the same setup:

```bash
git clone https://github.com/taupirho/duckdb-scales.git
cd duckdb-scales
pwd
aws --version
aws configure list-profiles
```

The remaining `aws` commands are identical on both platforms.

## 2. Authenticate and choose profiles

Use an authorized IAM identity or IAM Identity Center role. The setup administrator needs `iam:CreateRole` and `iam:PutRolePolicy`. Optional IAM cleanup needs `iam:DeleteRolePolicy` and `iam:DeleteRole`. The source identity needs permission to assume the runner role where required by its policies and boundary.

For an existing profile, replace `admin` below with its real name:

```powershell
aws sts get-caller-identity --profile admin
```

If your organization provides IAM Identity Center, configure and authenticate with its start/issuer URL, SSO region and assigned account/role:

```powershell
aws configure sso --profile admin
aws sso login --profile admin
aws sts get-caller-identity --profile admin
```

Check the returned account and ARN. Open the setup script:

```powershell
notepad .\configure-iam.ps1
```

Set `AdminProfile` to the administrator profile and `SourceProfile` to the profile that will assume the new role. They can both be `admin`. Set `TrustedPrincipalArn` to the underlying IAM user or IAM role ARN of `SourceProfile`. An STS assumed-role session ARN is different from an IAM role ARN. If needed, ask the administrator for that IAM role ARN or use this command with the actual role name and a profile permitted to call `iam:GetRole`:

```powershell
aws iam get-role --role-name YOUR_ROLE_NAME --profile admin --query Role.Arn --output text
```

Save the edits, then run:

```powershell
.\configure-iam.ps1
aws sts get-caller-identity --profile scales-demo
```

On Linux, pass the same values as environment variables instead of editing the script:

```bash
ADMIN_PROFILE=admin \
SOURCE_PROFILE=admin \
TRUSTED_PRINCIPAL_ARN=arn:aws:iam::123456789012:user/your-user \
  ./configure-iam.sh
aws sts get-caller-identity --profile scales-demo
```

Expected identity: an assumed-role session for `scales-two-runner`. This script creates `trust.json` and `runner-policy.json` locally. If the final identity check fails after successful creation, retry the identity check after a short wait. Inspect an existing role before repeating role creation. Account policies and catalog controls can restrict access even with the supplied policy.

The `-CapacityProfile` identity additionally needs `athena:CreateCapacityReservation`, `athena:GetCapacityReservation`, `athena:PutCapacityAssignmentConfiguration`, `athena:GetCapacityAssignmentConfiguration` and `athena:CancelCapacityReservation` for this experiment's `scales-two-*` reservations. These permissions are not added to the query role. Ask your AWS administrator to provide an authorized capacity-management profile; no root credentials are required.

The policy permits Athena to create its shared service-linked role for `ops.athena.amazonaws.com` if needed. This is separate from the experiment's runner role.

If your machine requires a custom trusted CA bundle, set `AWS_CA_BUNDLE` to that verified PEM file's full local path in the current PowerShell or bash session before using AWS commands. The machine-specific bundle used during preparation is excluded from this repository.

## 3. Check prerequisites

```powershell
.\run-two-tests.ps1 -Profile scales-demo -CapacityProfile admin
```

On Linux:

```bash
./run-two-tests.sh -Profile scales-demo -CapacityProfile admin
```

Expected output ends with `Preflight passed`. Checks cover identity, DuckDB engine availability in `us-east-1`, local CLI support for `EngineConfiguration`, and the small-file checksum. Actual permission to create resources and query the tables is exercised during execution.

## 4. Run both tests

This command creates a private S3 bucket, three workgroups, a temporary 16-DPU Athena reservation and two Glue tables, and runs four billable queries:

```powershell
.\run-two-tests.ps1 -Profile scales-demo -CapacityProfile admin -Execute
```

On Linux:

```bash
./run-two-tests.sh -Profile scales-demo -CapacityProfile admin -Execute
```

Replace `admin` with the real reservation-management profile name. It must use the same AWS account as `scales-demo`.

The region is `us-east-1` to match the public data. The DuckDB workgroup permits 0.25–16 DPUs. The same settings apply at both data sizes. The queries run sequentially: small on-demand v3, small DuckDB, large DuckDB, large provisioned v3. Athena-managed results are used for all three workgroups.

The third workgroup uses Athena v3 with `min-dpu-count=16` and `max-dpu-count=16` under `athena-query-engine-properties`, with enforced workgroup settings. The script waits for its dedicated reservation to become ACTIVE with 16 allocated DPUs, assigns the workgroup, and allows 60 seconds for assignment to settle. It then submits the large Athena query with result reuse disabled and requires `Statistics.DpuCount=16`. A missing or different value stops the comparison rather than accepting an unverified measurement. The delay alone does not verify capacity use.

The script requests cancellation of the reservation in a `finally` block (PowerShell) or an `EXIT` trap (bash) and checks for CANCELLED with zero allocated DPUs, retaining query history and data. Capacity accrues charges while allocated, including idle time. If the terminal is forcibly closed, use the saved reservation name and capacity profile to cancel it manually as described in section 6.

Each invocation creates a directory named `scales-two-` plus ten generated characters beside the scripts. `resources.json` records its account, region, profile and cloud resource names. The runner prints the full evidence directory path when all queries finish. A fresh `-Execute` invocation creates a new run rather than resuming partial setup.

Each query has a five-minute client deadline; the runner requests cancellation then waits for a terminal state. This isn't a guaranteed billing cap. Closing the terminal can leave the AWS query running.

## 5. Collect and inspect results

After all four queries succeed, wait several minutes for usage statistics. Paste the full evidence path at the prompt without surrounding quotes:

```powershell
$RunDirectory = Read-Host 'Paste the full evidence directory path'
.\collect-results.ps1 -RunDirectory $RunDirectory
notepad (Join-Path $RunDirectory 'measurements.csv')
```

On Linux:

```bash
./collect-results.sh /full/path/to/scales-two-xxxxxxxxxx
column -s, -t < /full/path/to/scales-two-xxxxxxxxxx/measurements.csv
```

The collector compares ordered query values, verifies 250,000 small-input rows and exports four measurement rows. For this workflow it also requires the large Athena query to report 16 DPUs. `TotalMs`, `EngineMs` and `QueueMs` are milliseconds. `ScannedBytes` is the reported scan volume. `PeakDPUs` is the reported peak concurrent capacity; `DpuMillis` is cumulative compute usage. A DuckDB peak above four DPUs is treated as evidence of multiple workers under the preview's four-DPU single-worker limit. Four or below is unconfirmed; a missing metric is pending. Refresh pending metrics by repeating the collection command.

These are single observations. A fresh `-Execute` invocation repeats the setup and four queries in a new directory. Keep all observations and report sample sizes, averages and medians. The fixed order is small on-demand Athena, small DuckDB, large DuckDB, large provisioned Athena. The two data sizes do not establish an exact distribution threshold.

## 6. Inspect interrupted queries

Each submitted query has an `*-id.txt` file. Use its contents, and the profile/region in `resources.json`:

```powershell
$QueryId = Read-Host 'Paste a saved query ID'
$QueryProfile = Read-Host 'Enter the Profile from resources.json'
$QueryRegion = Read-Host 'Enter the Region from resources.json'
aws athena get-query-execution --query-execution-id $QueryId --profile $QueryProfile --region $QueryRegion --query QueryExecution.Status
```

On Linux, read the same values from `resources.json` and the saved query ID:

```bash
QID=query-id-from-file
PROFILE=scales-demo
REGION=us-east-1
aws athena get-query-execution --query-execution-id "$QID" --profile "$PROFILE" --region "$REGION" --query QueryExecution.Status
```

To request cancellation, run the following command, then repeat the status command until the state is `SUCCEEDED`, `FAILED` or `CANCELLED`:

```powershell
aws athena stop-query-execution --query-execution-id $QueryId --profile $QueryProfile --region $QueryRegion
```

On Linux:

```bash
aws athena stop-query-execution --query-execution-id "$QID" --profile "$PROFILE" --region "$REGION"
```

If execution was interrupted, release its continuously billed reservation using the saved settings:

```powershell
$RunDirectory = Read-Host 'Paste the full evidence directory path'
$r = Get-Content -Raw (Join-Path $RunDirectory 'resources.json') | ConvertFrom-Json
aws athena cancel-capacity-reservation --name $r.CapacityReservation --profile $r.CapacityProfile --region $r.Region
aws athena get-capacity-reservation --name $r.CapacityReservation --profile $r.CapacityProfile --region $r.Region
```

On Linux:

```bash
RUN_DIR=/full/path/to/scales-two-xxxxxxxxxx
RESV=$(jq -r '.CapacityReservation' "$RUN_DIR/resources.json")
CAP_PROFILE=$(jq -r '.CapacityProfile // .Profile' "$RUN_DIR/resources.json")
REGION=$(jq -r '.Region' "$RUN_DIR/resources.json")
aws athena cancel-capacity-reservation --name "$RESV" --profile "$CAP_PROFILE" --region "$REGION"
aws athena get-capacity-reservation --name "$RESV" --profile "$CAP_PROFILE" --region "$REGION"
```

Repeat the status command until it reports `CANCELLED` and `AllocatedDpus: 0`. Cancellation leaves the workgroup and query results available. Also check and stop any active query using its saved ID.

## 7. Clean up

Collect evidence and confirm every submitted query has stopped. Review the intended account and resource names in `resources.json`, then open:

```powershell
notepad .\cleanup.ps1
```

Replace `REPLACE_WITH_RUN_DIRECTORY` with that full evidence path, preserving the quotes. To keep the runner role for another experiment, put `#` at the beginning of both final `aws iam` lines. To remove the role, leave those lines enabled and set their `--profile` to your administrator profile. Save, then run:

```powershell
.\cleanup.ps1
```

On Linux, pass the evidence directory as the first argument instead of editing the placeholder:

```bash
./cleanup.sh /full/path/to/scales-two-xxxxxxxxxx
```

To keep the runner role, comment out the two final `aws iam` lines in `cleanup.sh`.

Cleanup first cancels the capacity reservation recorded in resources.json, using CapacityProfile (or Profile for older records), and waits up to five minutes for CANCELLED with zero allocated DPUs. Already-cancelled reservations are left as they are. If cancellation fails or release is not confirmed, cleanup stops before deleting other resources. It never cancels unrelated account reservations. It then deletes the small uploaded object/bucket, Glue definitions and workgroups, including workgroup query history. It retains local evidence, the public source and Athena's shared service role. Cleanup stops on checked deletion failures and needs review after partial setup or partial deletion. It isn't an automatic rollback.

## Offline checks

The test scripts exercise the reservation-cleanup state machine and the provisioned workflow without sending any AWS requests. Run the pair for your platform:

```powershell
.\tests\test-cleanup-reservation.ps1
.\tests\test-provisioned-workflow.ps1
```

```bash
bash tests/test-cleanup-reservation.sh
bash tests/test-provisioned-workflow.sh
```

The shell suites should end with `PASS: cleanup from ...` for each state and `PASS: reported DPUs=...` for the three DPU cases. See [PLAYBOOK.md](PLAYBOOK.md) for details.

## Test data

The public input is the `catalog_sales` table at:

```text
s3://blogpost-sparkoneks-us-east-1/blog/BLOG_TPCDS-TEST-3T-partitioned/catalog_sales/
```

At preparation it contained 1,837 Parquet objects totaling 315,758,267,706 bytes. The `3T` label describes the multi-table benchmark, not this single table's stored size. The runner records a fresh object manifest.

The supplied small file is 18,845,211 bytes and contains the first 250,000 physical rows from a saved source file in partition `cs_sold_date_sk=2451545`, corresponding to 1 January 2000. It preserves 33 columns with Snappy compression. This is a convenience subset, not a random sample. The SHA-256 hash is in `small-manifest.json` and is checked before setup. See [DATA-PROVENANCE.md](DATA-PROVENANCE.md).

Glue stores metadata pointing at these files. The large data stays in its publisher's bucket. The small file is uploaded to a new private bucket. The SQL uses Glue table names to exercise the distributed table-read path.

## Publishing results

Record the repository commit, input manifests, SQL, effective engine versions, workgroup settings, query IDs, correctness comparison, timing measurements and distribution status. Keep account-specific evidence private unless reviewed for publication. The repository ignores generated run directories, rendered policies and local trust bundles.
