# DuckDB Scales Linux Playbook

This playbook explains how to run and test the DuckDB Scales experiment through
Amazon Athena using the bash scripts in this repository. It mirrors the
PowerShell workflow documented in [README.md](README.md) and adds the offline
regression suites.

> **Status / cost:** Running the `-Execute` path creates AWS resources, submits
> billable queries and allocates a 16-DPU Athena capacity reservation that bills
> while it exists. The offline tests do not touch AWS, but the execute path does.
> Read the [Cost and safety](#cost-and-safety) section before starting.

---

## 1. What this experiment tests

The experiment compares the DuckDB Scales distributed engine with Amazon Athena
engine v3 across two input sizes, using one shared warehouse aggregation:

| Step | Dataset | Engine / workgroup | Notes |
| --- | --- | --- | --- |
| 1 | small | Athena v3, on-demand | 250,000-row Parquet subset uploaded to S3 |
| 2 | small | DuckDB | same row set, distributed preview |
| 3 | large | DuckDB | public TPC-DS `catalog_sales`, DPU range 0.25–16 |
| 4 | large | Athena v3, provisioned | dedicated 16-DPU capacity reservation |

The four timed `SELECT` queries (`small.sql`, `large.sql`) aggregate sales by
warehouse. The collector verifies that results match across engines, checks the
small input has exactly 250,000 rows, and (for the provisioned run) requires the
large Athena query to report `DpuCount = 16`. A missing or different DPU count
stops the comparison rather than accepting an unverified measurement.

`PeakDPUs > 4` on a DuckDB query is treated as evidence of multiple workers
under the preview's four-DPU single-worker limit. `<= 4` is unconfirmed and a
missing metric is pending.

---

## 2. Prerequisites

Install these on your Linux host (or WSL):

- `bash` 4+ (uses `mapfile`, arrays, `$'\t'`)
- **AWS CLI v2** with the `EngineConfiguration` model (`aws --version` should be
  2.x; update if `run-two-tests.sh` reports `Update AWS CLI v2.`)
- [`jq`](https://jqlang.github.io/jq/) 1.6+ — all JSON handling uses `jq`
- `sha256sum` (or `shasum`) — verifies the bundled small Parquet file
- `coreutils` (`od`, `head`, `mktemp`, `column` is optional)

Quick dependency check:

```bash
bash --version
aws --version
jq --version
sha256sum --version | head -n 1
```

Make the scripts executable once after cloning:

```bash
chmod +x configure-iam.sh collect-results.sh cleanup.sh run-two-tests.sh \
  tests/test-cleanup-reservation.sh tests/test-provisioned-workflow.sh
```

---

## 3. Files in this Linux workflow

| PowerShell original | Linux equivalent | Purpose |
| --- | --- | --- |
| `configure-iam.ps1` | `configure-iam.sh` | Create the runner role, attach its policy, configure the `scales-demo` profile |
| `runner-policy.template.json` | *(unchanged)* | Policy template with `ACCOUNT_ID` substituted |
| `run-two-tests.ps1` | `run-two-tests.sh` | Preflight, create resources, register data, run four queries, save evidence |
| `collect-results.ps1` | `collect-results.sh` | Compare results, export `measurements.csv` |
| `cleanup.ps1` | `cleanup.sh` | Cancel the recorded reservation and delete experiment resources |
| `tests/test-cleanup-reservation.ps1` | `tests/test-cleanup-reservation.sh` | Offline cleanup state-machine checks |
| `tests/test-provisioned-workflow.ps1` | `tests/test-provisioned-workflow.sh` | Offline end-to-end workflow checks |

Behavioral differences from the PowerShell versions are listed in
[Appendix A](#appendix-a-differences-from-the-powershell-scripts).

---

## 4. Authenticate and choose profiles

Use an authorized IAM identity or IAM Identity Center role. The setup
administrator needs `iam:CreateRole` and `iam:PutRolePolicy`; optional IAM
cleanup needs `iam:DeleteRolePolicy` and `iam:DeleteRole`.

For an existing profile, confirm the caller identity (replace `admin`):

```bash
aws sts get-caller-identity --profile admin
```

If your organization uses IAM Identity Center:

```bash
aws configure sso --profile admin
aws sso login --profile admin
aws sts get-caller-identity --profile admin
```

The `-CapacityProfile` identity needs
`athena:CreateCapacityReservation`, `athena:GetCapacityReservation`,
`athena:PutCapacityAssignmentConfiguration`,
`athena:GetCapacityAssignmentConfiguration` and
`athena:CancelCapacityReservation` for the `scales-two-*` reservations. These
are not added to the query role; ask your AWS administrator for an authorized
capacity-management profile. The query and capacity profiles must use the same
AWS account.

If your host needs a custom trusted CA bundle, point `-CaBundle` at the verified
PEM file for both `run-two-tests.sh` and `collect-results.sh`.

---

## 5. Configure IAM (one-time)

The bash script takes configuration from environment variables instead of
editing a file:

| Variable | Meaning | Default |
| --- | --- | --- |
| `ADMIN_PROFILE` | profile with IAM create permissions | `default` |
| `SOURCE_PROFILE` | profile that assumes the runner role | `default` |
| `TRUSTED_PRINCIPAL_ARN` | underlying IAM user/role ARN of `SOURCE_PROFILE` | `REPLACE...` |

`TRUSTED_PRINCIPAL_ARN` must be the **IAM role or user ARN**, not an STS
assumed-role session ARN. If needed, fetch it with a permitted profile:

```bash
aws iam get-role --role-name YOUR_ROLE_NAME --profile admin \
  --query Role.Arn --output text
```

Run the setup:

```bash
ADMIN_PROFILE=admin \
SOURCE_PROFILE=admin \
TRUSTED_PRINCIPAL_ARN=arn:aws:iam::123456789012:user/your-user \
  ./configure-iam.sh
```

Then verify the assumed-role identity:

```bash
aws sts get-caller-identity --profile scales-demo
```

Expected: an assumed-role session for `scales-two-runner`. The script writes
`trust.json` and `runner-policy.json` beside itself (both are git-ignored). If
creation succeeds but the identity check fails, wait briefly and retry. Inspect
an existing role before repeating role creation; account policies and catalog
controls can still restrict access.

---

## 6. Preflight

Run preflight before creating anything:

```bash
./run-two-tests.sh -Profile scales-demo -CapacityProfile admin
```

Expected output ends with:

```text
Preflight passed. Use -Execute to create resources and run four queries.
```

Preflight checks identity, DuckDB engine availability in `us-east-1`, local CLI
support for `EngineConfiguration`, and the small-file SHA-256 checksum. Actual
permission to create resources and query the tables is exercised during
execution.

For a custom CA bundle:

```bash
./run-two-tests.sh -Profile scales-demo -CapacityProfile admin \
  -CaBundle /path/to/bundle.pem
```

---

## 7. Run both tests

This creates a private S3 bucket, three workgroups, a temporary 16-DPU Athena
reservation and two Glue tables, then runs four billable queries:

```bash
./run-two-tests.sh -Profile scales-demo -CapacityProfile admin -Execute
```

- Replace `admin` with the real reservation-management profile. It must use the
  same AWS account as `scales-demo`.
- Region is `us-east-1` to match the public data.
- The DuckDB workgroup permits 0.25–16 DPUs; the same settings apply to both
  data sizes.
- Fixed query order: small on-demand v3, small DuckDB, large DuckDB, large
  provisioned v3. No large on-demand query is submitted.
- The provisioned workgroup enforces `min-dpu-count=16` and `max-dpu-count=16`.
  The script waits for `ACTIVE` with 16 allocated DPUs, assigns the workgroup,
  waits 60 seconds for assignment to settle, and requires `DpuCount=16`.
- The script requests cancellation of the reservation in an exit trap and waits
  for `CANCELLED` with zero allocated DPUs. Capacity bills while allocated,
  including idle time.

Each invocation creates a `scales-two-` plus ten-character directory beside the
scripts. `resources.json` records the account, region, profile and cloud
resource names. The runner prints the full evidence directory path when all
queries finish.

Each query has a five-minute client deadline. This is **not** a guaranteed
billing cap; closing the terminal can leave an AWS query running.

---

## 8. Collect and inspect results

After all four queries succeed, wait several minutes for usage statistics, then:

```bash
./collect-results.sh /full/path/to/scales-two-xxxxxxxxxx
```

With a custom CA bundle:

```bash
./collect-results.sh /full/path/to/scales-two-xxxxxxxxxx /path/to/bundle.pem
```

The collector:

- compares ordered query values across the two engines for each size,
- verifies the small input has 250,000 rows,
- requires the large provisioned Athena query to report 16 DPUs,
- exports four rows to `measurements.csv` and prints a summary table.

Column meanings:

| Column | Meaning |
| --- | --- |
| `TotalMs` | total query time, milliseconds |
| `EngineMs` | engine execution time, milliseconds |
| `QueueMs` | query queue time, milliseconds |
| `ScannedBytes` | reported scan volume |
| `PeakDPUs` | reported peak concurrent capacity |
| `DpuMillis` | cumulative compute usage |
| `Distributed` | DuckDB distribution status: `Confirmed`, `Unconfirmed`, `Pending metrics` |

Pending metrics can be refreshed by re-running the collector.

View the CSV:

```bash
column -s, -t < /full/path/to/scales-two-xxxxxxxxxx/measurements.csv
# or
cat /full/path/to/scales-two-xxxxxxxxxx/measurements.csv
```

These are single observations. Repeat `-Execute` in a new directory and report
sample sizes, averages and medians. The two data sizes do not establish an exact
distribution threshold.

---

## 9. Inspect interrupted queries

Each submitted query has an `*-id.txt` file. Using the profile and region from
`resources.json`:

```bash
QID=query-id-from-file
PROFILE=scales-demo
REGION=us-east-1

aws athena get-query-execution \
  --query-execution-id "$QID" --profile "$PROFILE" --region "$REGION" \
  --query QueryExecution.Status
```

Request cancellation, then poll the status until it is `SUCCEEDED`, `FAILED` or
`CANCELLED`:

```bash
aws athena stop-query-execution \
  --query-execution-id "$QID" --profile "$PROFILE" --region "$REGION"
```

If execution was interrupted, release its continuously billed reservation using
the saved settings:

```bash
RUN_DIR=/full/path/to/scales-two-xxxxxxxxxx
RESV=$(jq -r '.CapacityReservation' "$RUN_DIR/resources.json")
CAP_PROFILE=$(jq -r '.CapacityProfile // .Profile' "$RUN_DIR/resources.json")
REGION=$(jq -r '.Region' "$RUN_DIR/resources.json")

aws athena cancel-capacity-reservation \
  --name "$RESV" --profile "$CAP_PROFILE" --region "$REGION"

aws athena get-capacity-reservation \
  --name "$RESV" --profile "$CAP_PROFILE" --region "$REGION"
```

Repeat the status command until it reports `CANCELLED` and `AllocatedDpus: 0`.
Also stop any active query using its saved ID.

---

## 10. Clean up

Collect evidence and confirm every submitted query has stopped. Review
`resources.json`, then pass the evidence directory to `cleanup.sh`:

```bash
./cleanup.sh /full/path/to/scales-two-xxxxxxxxxx
```

To keep the runner role for another experiment, comment out the two final
`aws iam` lines in `cleanup.sh`. To remove the role, leave them enabled and set
their `--profile` to your administrator profile.

Cleanup first cancels the reservation recorded in `resources.json` (using
`CapacityProfile`, or `Profile` for older records) and waits up to five minutes
for `CANCELLED` with zero allocated DPUs. Already-cancelled reservations are
left as they are. If cancellation fails or release is not confirmed, cleanup
stops before deleting other resources. It never cancels unrelated reservations.

It then deletes the small object/bucket, Glue definitions and workgroups
(including workgroup query history). Local evidence, the public source and
Athena's shared service role are retained. Cleanup is not an automatic rollback;
review after partial setup or partial deletion.

---

## 11. Run the offline regression tests

Both suites mock every AWS call; they do not create resources or spend money.
They require `bash`, `jq`, and the repository files.

### 11.1 Cleanup reservation state machine

```bash
bash tests/test-cleanup-reservation.sh
```

Expected:

```text
PASS: cleanup from ACTIVE
PASS: cleanup from PENDING
PASS: cleanup from CANCELLING
PASS: cleanup from CANCELLED
PASS: cleanup from NONE
PASS: cleanup from FAIL
```

This verifies cancellation counts, that a cancellation failure prevents
deletion, and that cleanup never targets the wrong profile or reservation.

### 11.2 Provisioned workflow

```bash
bash tests/test-provisioned-workflow.sh
```

Expected:

```text
PASS: reported DPUs=16; routing, reuse, capacity limits and release verified
PASS: reported DPUs=8; routing, reuse, capacity limits and release verified
PASS: reported DPUs=null; routing, reuse, capacity limits and release verified
```

This verifies four submissions, correct small/large engine routing, explicit
result-reuse disabling for the provisioned Athena query, 16-DPU capacity limits,
reservation assignment and release, and that a non-16 DPU report fails the run.

---

## 12. Recommended end-to-end sequence

```bash
# 0. dependencies + executable bits
chmod +x configure-iam.sh collect-results.sh cleanup.sh run-two-tests.sh \
  tests/test-cleanup-reservation.sh tests/test-provisioned-workflow.sh

# 1. offline tests (free)
bash tests/test-cleanup-reservation.sh
bash tests/test-provisioned-workflow.sh

# 2. identity
aws sts get-caller-identity --profile admin

# 3. one-time runner role (set the real principal ARN)
ADMIN_PROFILE=admin SOURCE_PROFILE=admin \
TRUSTED_PRINCIPAL_ARN=arn:aws:iam::123456789012:user/your-user \
  ./configure-iam.sh

# 4. preflight (free)
./run-two-tests.sh -Profile scales-demo -CapacityProfile admin

# 5. billable run
./run-two-tests.sh -Profile scales-demo -CapacityProfile admin -Execute
# note the printed evidence directory

# 6. wait a few minutes, then collect
./collect-results.sh /full/path/to/scales-two-xxxxxxxxxx

# 7. review evidence, then clean up
./cleanup.sh /full/path/to/scales-two-xxxxxxxxxx
```

---

## 13. Cost and safety

- `-Execute` creates billable queries and a capacity reservation. The reservation
  bills while allocated, including idle time.
- A five-minute client deadline stops waiting and requests cancellation; it does
  not guarantee AWS stops billing immediately.
- Always run cleanup after collecting evidence, even after a failed run.
- Never cancel `scales-two-*` reservations by name unless they belong to your
  recorded run; `cleanup.sh` only targets the reservation in `resources.json`.
- Keep account-specific evidence private unless reviewed for publication.
- Generated run directories, rendered policies, trust bundles and CA files are
  git-ignored.

---

## 14. Troubleshooting

| Symptom | Fix |
| --- | --- |
| `jq: command not found` | Install `jq` (e.g. `sudo dnf install jq` / `sudo apt-get install jq`) and re-run. |
| `Update AWS CLI v2.` | Upgrade the AWS CLI; the `EngineConfiguration` model is required. |
| Preflight fails on DuckDB | DuckDB Scales preview is unavailable in `us-east-1` for this account/CLI. |
| `Small file checksum differs.` | Re-clone the repository; do not edit `sales-small.parquet`. |
| `16-DPU reservation unavailable.` | Capacity is constrained; retry later or choose another account/region. |
| `did not report 16 DPUs` | The query was not verified on reserved capacity; inspect the evidence and do not treat it as a valid comparison. |
| Cleanup stops on release | Confirm the saved query is stopped, then re-run `cleanup.sh` with the same directory. |
| CA/TLS errors | Pass `-CaBundle /path/to/bundle.pem` (runner) or the second argument (collector). |

---

## Appendix A: differences from the PowerShell scripts

These changes keep behavior equivalent while fitting a Linux shell:

1. **JSON tooling.** PowerShell `ConvertFrom-Json`/`ConvertTo-Json` is replaced
   with `jq`. This adds a `jq` runtime dependency.
2. **`configure-iam.sh` configuration.** Instead of editing variables inside the
   script, set `ADMIN_PROFILE`, `SOURCE_PROFILE` and `TRUSTED_PRINCIPAL_ARN`.
   Generated `trust.json` and `runner-policy.json` are written beside the script.
3. **`cleanup.sh` run directory.** The PowerShell placeholder is replaced by a
   first positional argument (or `RUN_DIRECTORY` env var):
   `./cleanup.sh /path/to/evidence`.
4. **`collect-results.sh` arguments.** Positional: run directory, then optional
   CA bundle, instead of named parameters.
5. **Numeric comparisons.** Result values are normalized with `jq`'s `tonumber`
   before comparison, matching the PowerShell decimal parsing for equality.
6. **IAM cleanup failures.** The final `aws iam` calls in `cleanup.sh` print a
   warning instead of aborting, matching the PowerShell script, which does not
   check the exit code of those unchecked native calls.
7. **Temporary test state.** The offline tests use `mktemp` directories and a
   mocked `aws` plus a no-op `sleep` on `PATH`.

The SQL files, data files, table template and policy template are unchanged.
