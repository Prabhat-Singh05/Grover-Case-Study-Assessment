# Grover data engineering case study

An hourly, incremental pipeline from S3 to Snowflake.

```
generator ──NDJSON──▶ S3 ──▶ Airflow ──PUT──▶ internal stage ──COPY──▶ RAW_EVENTS ──▶ DT_EVENTS
```

- The generator writes synthetic rental events under `ingestion_date=YYYY-MM-DD/` folders.
- The `s3_to_snowflake` DAG lists the last three arrival dates, downloads only files whose key and ETag are not yet in `RAW_EVENTS`, and loads them.
- `DT_EVENTS` is a dynamic table with typed columns, one row per `event_id` (latest update wins) and a one-hour freshness target.

## Prerequisites

- Git and Docker with the `docker compose` plugin
- [AWS CLI v2](https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html)
- A Snowflake account with a warehouse and a role that can create the objects
- [Terraform](https://developer.hashicorp.com/terraform/install), only if you want this repository to create the AWS resources

## 1. Configure

```bash
cp .env.example .env
```

| Setting | Value |
|---|---|
| `AWS_DEFAULT_REGION`, `S3_BUCKET`, `S3_PREFIX` | Your bucket. The default prefix is `ecommerce/events/` |
| `AWS_PROFILE` | Host profile used to obtain runtime credentials |
| `GENERATOR_IMAGE` | Versioned generator image |
| `SNOWFLAKE_PRIVATE_KEY_FILE` | Absolute path to your PKCS#8 key, stored outside the repository |
| `AIRFLOW_FERNET_KEY` | Output of `python3 -c 'import base64,secrets; print(base64.urlsafe_b64encode(secrets.token_bytes(32)).decode())'` |

Fill in the `SNOWFLAKE_*` entries too: Airflow builds its connection from them. Leave the passphrase empty for an unencrypted key. On Linux, also set `AIRFLOW_UID` to your user ID so the container can read the key.

## 2. AWS setup

**Existing bucket.** Set the bucket, region and event prefix in your local configuration. Use a runtime role with bucket location access, listing limited to the event prefix, and object read/write access under that prefix. Continue directly to the generator once those permissions are verified.

**New bucket.** In an isolated test account, the administrator bootstraps the provisioning user `terraform_user`, the execution role `terraform_role` and its provisioning policy `terraform_policy`. The user must be able to assume the execution role. Its policy must permit management of the chosen bucket and the three application IAM resources named below. Configure the local `terraform_role` AWS profile with that role's ARN and `source_profile = terraform_user`. Terraform uses this profile directly.

From the repository root, set these three shell variables to the values selected in your local configuration. Bucket names are globally unique, so choose your own.

```bash
export TF_VAR_bucket_name=your-unique-bucket-name
export TF_VAR_region=eu-central-1
export TF_VAR_prefix=ecommerce/events/
aws sts get-caller-identity --profile terraform_role
AWS_PROFILE=terraform_role terraform -chdir=terraform init
AWS_PROFILE=terraform_role terraform -chdir=terraform fmt -check
AWS_PROFILE=terraform_role terraform -chdir=terraform validate
AWS_PROFILE=terraform_role terraform -chdir=terraform plan -out=step2.tfplan
```

If the CLI authenticates but Terraform reports `failed to load assume role` for the source profile, run the plan in this subshell. The CLI resolves the same provisioning role and the provider uses its temporary session. Use the same wrapper for an approved apply or cleanup, replacing only the Terraform command inside it.

```bash
(
  role_env=$(aws configure export-credentials --profile terraform_role --format env) || exit 1
  eval "$role_env"
  unset role_env AWS_PROFILE AWS_DEFAULT_PROFILE
  terraform -chdir=terraform plan -out=step2.tfplan
)
```

Review the account, region, and bucket before applying. Terraform enables versioning and all four public access blocks. The bucket uses Amazon S3’s default SSE-S3 encryption for new uploads. Storage for retained versions and S3 requests can incur charges. Only `airflow_user` and the same account’s `terraform_user` are trusted to assume `airflow_role`. The DAG uses that role’s temporary credentials to list and read S3 events for ingestion into Snowflake. Review the trust and the dedicated `airflow_policy` in `terraform/main.tf`. Terraform may display generated policy JSON as known after apply because it references new resource ARNs.

After approval, apply the reviewed plan and configure the runtime profile. Use your existing `terraform_user` profile to obtain temporary runtime credentials on the host. This keeps `airflow_user` keyless.

```bash
AWS_PROFILE=terraform_role terraform -chdir=terraform apply step2.tfplan
terraform -chdir=terraform output
aws configure set role_arn "$(terraform -chdir=terraform output -raw runtime_role_arn)" --profile airflow_role
aws sts get-caller-identity --profile terraform_user
aws configure set source_profile terraform_user --profile airflow_role
aws configure set region "$TF_VAR_region" --profile airflow_role
aws sts get-caller-identity --profile airflow_role
```

Use the output bucket, region and prefix for both applications. Set `AWS_PROFILE=airflow_role` for local runtime commands. For container runs, export the role's temporary credentials in a subshell with `eval "$(aws configure export-credentials --profile airflow_role --format env)"` and pass only `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and `AWS_SESSION_TOKEN` as credential variables by name. Keep provisioning profiles on the host.

Verify versioning is enabled, all four public access blocks are true, encryption uses AES256, and the attached policy is `airflow_policy`. Then write, list and read a uniquely named probe outside the ingestion date folders.

```bash
aws s3api get-bucket-versioning --bucket "$TF_VAR_bucket_name" --profile terraform_role
aws s3api get-public-access-block --bucket "$TF_VAR_bucket_name" --profile terraform_role
aws s3api get-bucket-encryption --bucket "$TF_VAR_bucket_name" --profile terraform_role
aws iam list-attached-role-policies --role-name airflow_role --profile terraform_role
probe_key="${TF_VAR_prefix}_setup/$(uuidgen)"
printf 'runtime probe\n' | aws s3 cp - "s3://$TF_VAR_bucket_name/$probe_key" --profile airflow_role
aws s3api list-objects-v2 --bucket "$TF_VAR_bucket_name" --prefix "$probe_key" --profile airflow_role
aws s3 cp "s3://$TF_VAR_bucket_name/$probe_key" - --profile airflow_role
```

## 3. Generate events

The generator is published as `prabs05/grover-generator:1.0.0` (`linux/amd64` and `linux/arm64`).

If you already have AWS credentials in your shell, running the image is enough:

```bash
docker run --rm -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_SESSION_TOKEN \
  -e AWS_DEFAULT_REGION=eu-central-1 -e S3_BUCKET=your-unique-bucket-name \
  prabs05/grover-generator:1.0.0
```

To use a local AWS profile instead:

```bash
docker pull prabs05/grover-generator:1.0.0  # or: docker build -t prabs05/grover-generator:1.0.0 ./generator

export S3_BUCKET=your-unique-bucket-name AWS_DEFAULT_REGION=eu-central-1 S3_PREFIX=ecommerce/events/
run_generator() (
  role_env=$(aws configure export-credentials --profile airflow_role --format env) || exit 1
  eval "$role_env"
  docker run --rm -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_SESSION_TOKEN \
    -e S3_BUCKET -e AWS_DEFAULT_REGION -e S3_PREFIX "$@"
)
run_generator prabs05/grover-generator:1.0.0
```

This uploads 10–20 files for each of the last three UTC dates, each 3,000–15,000 bytes. Use `--files-per-day` for a fixed count. Keep the printed `total_events` to compare with the raw row count.

## 4. Create the Snowflake objects

Run [`snowflake/tables_ddl.sql`](snowflake/tables_ddl.sql) in Snowsight. It uses role `AIRFLOW`, warehouse `INGESTION` and schema `RAW.ECOMMERCE_DATA`; edit these names if yours differ. Use one schema per source bucket. Register the public half of your key pair on the Snowflake user ([key-pair authentication](https://docs.snowflake.com/en/user-guide/key-pair-auth)).

If a separate role owns the objects, have an authorized administrator run the following grants once after setup and assign the runtime role to the service user. The owner needs continued warehouse usage and access to the raw table for scheduled refreshes. [Dynamic table privileges](https://docs.snowflake.com/en/user-guide/dynamic-tables-privileges)

```sql
GRANT USAGE ON WAREHOUSE INGESTION TO ROLE AIRFLOW;
GRANT USAGE ON DATABASE RAW TO ROLE AIRFLOW;
GRANT USAGE ON SCHEMA RAW.ECOMMERCE_DATA TO ROLE AIRFLOW;
GRANT READ ON STAGE RAW.ECOMMERCE_DATA.EVENTS_INTERNAL_STAGE TO ROLE AIRFLOW;
GRANT WRITE ON STAGE RAW.ECOMMERCE_DATA.EVENTS_INTERNAL_STAGE TO ROLE AIRFLOW;
GRANT SELECT, INSERT ON TABLE RAW.ECOMMERCE_DATA.RAW_EVENTS TO ROLE AIRFLOW;
GRANT SELECT ON DYNAMIC TABLE RAW.ECOMMERCE_DATA.DT_EVENTS TO ROLE AIRFLOW;
```

Verify the objects:

```sql
USE SCHEMA RAW.ECOMMERCE_DATA;
SHOW STAGES LIKE 'EVENTS_INTERNAL_STAGE';
DESCRIBE TABLE RAW_EVENTS;
SHOW DYNAMIC TABLES LIKE 'DT_EVENTS';
SHOW GRANTS ON TABLE RAW_EVENTS;
SHOW GRANTS ON STAGE EVENTS_INTERNAL_STAGE;
SELECT COUNT(*) AS raw_rows FROM RAW_EVENTS;

-- Raw rows excluded from publication due to a missing ID or invalid timestamp.
SELECT COUNT(*) AS invalid_rows
FROM RAW_EVENTS
WHERE NULLIF(TRIM(STRIP_NULL_VALUE(payload:event_id)::VARCHAR), '') IS NULL
   OR TRY_TO_TIMESTAMP_TZ(STRIP_NULL_VALUE(payload:event_timestamp)::VARCHAR) IS NULL
   OR TRY_TO_TIMESTAMP_TZ(STRIP_NULL_VALUE(payload:event_updated_at)::VARCHAR) IS NULL;
```

## 5. Start Airflow

The stack runs Airflow 2.11.2 with the CeleryExecutor (PostgreSQL, Redis, scheduler, worker, triggerer, webserver).

> Export AWS credentials in the same shell **before** starting. Without them `load_events` fails with `NoCredentialsError`.

```bash
role_env=$(aws configure export-credentials --profile airflow_role --format env) && eval "$role_env"
unset role_env
docker compose config --quiet
docker compose up airflow-init
docker compose up -d --build
docker compose exec airflow-scheduler airflow dags list-import-errors
```

Compose builds the `snowflake_conn` connection from the `SNOWFLAKE_*` values in `.env`, so nothing needs to be created in the UI. It does not appear in the UI's connection list.

Then start the DAG:

```bash
docker compose exec airflow-scheduler airflow dags unpause s3_to_snowflake
docker compose exec airflow-scheduler airflow dags trigger s3_to_snowflake
```

Open `http://localhost:8080` (`airflow` / `airflow`, local demo only). The `load_events` log shows the `COPY` results and file count. It retries four times at five-minute intervals, one run at a time, on an hourly UTC schedule.

## 6. Verify

```sql
USE SCHEMA RAW.ECOMMERCE_DATA;
ALTER DYNAMIC TABLE DT_EVENTS REFRESH;  -- optional, instead of waiting

SELECT COUNT(*) AS raw_rows, COUNT(DISTINCT source_file, source_etag) AS revisions
FROM RAW_EVENTS;

-- Both should return no rows.
SELECT source_file, source_etag, file_row_number, COUNT(*) AS copies
FROM RAW_EVENTS GROUP BY 1, 2, 3 HAVING COUNT(*) > 1;

SELECT event_id, COUNT(*) AS copies FROM DT_EVENTS GROUP BY 1 HAVING COUNT(*) > 1;

LIST @EVENTS_INTERNAL_STAGE;  -- empty after a successful load
```

To check incremental loading, note the counts, trigger the DAG again (they should not change), then run `run_generator prabs05/grover-generator:1.0.0 --days 1 --files-per-day 10` and trigger once more (ten more revisions).

### Backfill

Scheduled runs cover the run date and the two days before. Load an older arrival date with:

```bash
docker compose exec airflow-scheduler airflow dags trigger s3_to_snowflake \
  --conf '{"arrival_date":"2026-12-01"}'
```

### Lint

```bash
uvx ruff check generator airflow
terraform -chdir=terraform fmt -check
```

## Troubleshooting

| Symptom | Fix |
|---|---|
| `NoCredentialsError` or `ExpiredToken` | Export credentials again (step 5), then `docker compose up -d --no-deps --force-recreate airflow-worker`. Run `aws login` first if the export fails |
| `Not loaded. Missing after COPY ...` | Check the `COPY` results in the log, then correct, rename or remove the named objects in S3 |
| Snowflake authentication fails | Check the account identifier, the registered public key and the `SNOWFLAKE_*` values in `.env`, then run `docker compose up -d` again |

## Design decisions and trade-offs

- **Internal stage.** No storage integration or cross-account trust is needed, so setup is easy to reproduce. The cost is that every file passes through the Airflow worker. At larger volume, an external stage with Snowpipe would avoid that.
- **`RAW_EVENTS` as the ledger.** Comparing key and ETag with loaded rows makes retries safe without an extra state table. `COPY` load history alone is not enough: a purged file that is uploaded again is loaded again. A fully rejected file leaves no row, so it is retried and fails the run while it stays in the window.
- **Three-day window.** Each run lists a small, fixed set of folders. Later arrivals in older folders need a backfill.
- **Key plus ETag.** A changed file is loaded as a new revision. Intermediate versions between runs, or a file overwritten while being downloaded, are not tracked exactly; S3 version IDs would be needed for that.
- **`ON_ERROR = 'SKIP_FILE'`.** One bad file does not block the valid ones, and the run then fails so it is noticed.
- **Staged filenames.** The S3 folder is carried in the stage path and the rest of the key in the filename, so prefix length does not matter. The part after the date folder must be 87 bytes or less; a longer name is not loaded and fails the run after the other files load. Empty files are skipped with a warning.
- **Target lag.** One hour is a freshness goal, not a guaranteed refresh time.

## Serving the data champions

About 30 analysts query the same published table. [`snowflake/analyst_access.sql`](snowflake/analyst_access.sql):

- adds table and column descriptions;
- creates the `EVENTS_ANALYST` role, which can query `DT_EVENTS` but not the raw payloads or stage;
- lists queries for load freshness and failed refreshes.

Failed loads show as failed Airflow runs after four retries. No alerts are sent: a production setup would add Airflow failure notifications, a freshness alert (a run that finds no files succeeds), a separate analyst warehouse with a resource monitor, and a named owner for schema changes.

## Shutdown and cleanup

`docker compose down` stops the stack and keeps its metadata; add `-v` to delete it. Suspend the dynamic table with `ALTER DYNAMIC TABLE DT_EVENTS SUSPEND` to stop warehouse use.

To remove AWS resources, first delete all object versions and delete markers in the test bucket (Terraform does not empty it), then run:

```bash
AWS_PROFILE=terraform_role terraform -chdir=terraform plan -destroy -out=cleanup.tfplan
AWS_PROFILE=terraform_role terraform -chdir=terraform apply cleanup.tfplan
```

## Verification status

End-to-end run of the current code, starting from 42 files (884 raw rows) already loaded:

| Step | Files loaded | Raw rows | Revisions | Published events |
|---|---|---|---|---|
| Generate 150 files (3,203 events), run DAG | 150 | 4,087 | 192 | |
| Run again with no new data | 0 | 4,087 | 192 | |
| Generate 10 files (197 events), run DAG, refresh | 10 | 4,284 | 202 | 4,082 |

The published count equals the distinct event IDs in raw. Both duplicate queries returned no rows and the internal stage was empty. `ruff check` and `terraform fmt -check` passed.

Edge cases, run with the current DAG in a temporary schema (all passed):

| Scenario | Result |
|---|---|
| Task fails after `COPY` commits, then retries | No rows loaded twice |
| Same key with changed content | Loaded as a second revision |
| Identical content under two keys | Both in raw, one published event |
| Stale update after a newer correction, and a late new event | Newer correction kept, late event published |
| Malformed file beside a valid one | Valid file loaded, bad file reported, corrected file loads |
| Empty file | Skipped |
| Filename over the limit | Reported, other files loaded |
| Older arrival date | Ignored by the 3-day window, loaded once by backfill |
| Long S3 prefix (245-byte keys) | Keys and ETags match S3 |
