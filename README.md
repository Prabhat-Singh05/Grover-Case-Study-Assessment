# Grover Case Study

[![checks](https://github.com/Prabhat-Singh05/Grover-Case-Study-Assessment/actions/workflows/checks.yml/badge.svg)](https://github.com/Prabhat-Singh05/Grover-Case-Study-Assessment/actions/workflows/checks.yml)

The legacy pipeline scans the whole S3 bucket and overwrites the target table on every run. This one loads **only new or changed files** and appends them, so history is kept and reruns are safe.

## Architecture

```mermaid
flowchart LR
    G["Event generator<br/>(Docker image)"] -->|NDJSON files| S3[("S3 bucket<br/>ingestion_date=YYYY-MM-DD/")]

    subgraph AF["Airflow (Docker Compose), hourly"]
        T["load_events task<br/>list, filter, download"]
    end

    subgraph SF["Snowflake"]
        ST[/"Internal stage"/]
        RAW[("RAW_EVENTS<br/>append only")]
        DT[("DT_EVENTS<br/>dynamic table, 1 hour lag")]
    end

    S3 -->|last 3 days| T
    RAW -.->|loaded keys and ETags| T
    T -->|PUT| ST
    ST -->|COPY, then purge| RAW
    RAW -->|type and deduplicate| DT
    DT --> A["Data champions<br/>(read only)"]
```

## Components and project layout

```
.
├── data-generator/         # Event generator and its Dockerfile
│   └── generate.py
├── airflow/
│   ├── dags/s3_to_snowflake.py
│   ├── dags/helpers/       # Failure alert
│   └── sql/                # COPY and loaded-file queries
├── snowflake/
│   ├── tables_ddl.sql      # Stage, raw table, dynamic table
│   └── analyst_access.sql  # Read-only analyst access
├── terraform/              # AWS bucket and IAM (optional)
├── tests/                  # Generator and DAG import checks
├── .github/workflows/      # Runs the checks on every push
├── docker-compose.yaml     # Local Airflow stack
├── Dockerfile              # Airflow image
├── requirements.txt        # Airflow dependencies
└── .env.example            # Configuration template
```

| Component | What it does |
|---|---|
| Event generator | Writes randomly named rental event files (3–15 KB) for the last 3 days. Published as `prabs05/grover-data-generator:1.0.0` (`amd64`, `arm64`) |
| Ingestion DAG | Loads files whose key and ETag are not yet in `RAW_EVENTS` |
| Snowflake objects | Stage, raw table, dynamic table and read-only analyst access |
| Local Airflow | Airflow 2.11.2 with CeleryExecutor |
| AWS resources (optional) | Bucket and least-privilege IAM role |

# Run it

You need Docker with Compose, an S3 bucket and a Snowflake account.

## 1. Configure

```bash
cp .env.example .env
```

Fill in these values in `.env`:

| Setting | Value |
|---|---|
| `AWS_DEFAULT_REGION`, `S3_BUCKET` | Your bucket |
| `S3_PREFIX` | Keep `ecommerce/events/`, or choose your own |
| `SNOWFLAKE_ACCOUNT`, `_USER`, `_ROLE`, `_WAREHOUSE`, `_DATABASE`, `_SCHEMA` | Your Snowflake settings, for example role `AIRFLOW`, warehouse `INGESTION`, database `RAW`, schema `ECOMMERCE_DATA` |
| `SNOWFLAKE_PRIVATE_KEY_FILE` | Absolute path to your private key (step 3) |
| `SNOWFLAKE_PRIVATE_KEY_PASSPHRASE` | Empty if the key is not encrypted |
| `AIRFLOW_FERNET_KEY` | Output of `python3 -c 'import base64,secrets; print(base64.urlsafe_b64encode(secrets.token_bytes(32)).decode())'` |

On Linux, also set `AIRFLOW_UID` to your user ID (`id -u`) so Airflow can read the key.

Then put AWS credentials in your terminal. Use the same terminal for steps 2 and 4.

```bash
export AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=...
# export AWS_SESSION_TOKEN=...   # only for temporary credentials
```

With an AWS CLI profile, use `eval "$(aws configure export-credentials --profile YOUR_PROFILE --format env)"` instead.

The credentials need `s3:ListBucket` on the bucket, plus `s3:GetObject` and `s3:PutObject` under your prefix.

## 2. Generate events into your bucket

```bash
docker run --rm \
  -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_SESSION_TOKEN \
  -e AWS_DEFAULT_REGION=eu-central-1 \
  -e S3_BUCKET=your-bucket \
  -e S3_PREFIX=ecommerce/events/ \
  prabs05/grover-data-generator:1.0.0
```

Each run adds 10–20 files per day for today and the two previous days (UTC), and prints `total_events`. Add `--days 1 --files-per-day 10` for a smaller run.

## 3. Create the Snowflake objects

**Key pair.** Create one outside the repository and register the public key on your user ([Snowflake guide](https://docs.snowflake.com/en/user-guide/key-pair-auth)):

```bash
openssl genrsa 2048 | openssl pkcs8 -topk8 -inform PEM -out ~/snowflake_key.p8 -nocrypt
openssl rsa -in ~/snowflake_key.p8 -pubout -out ~/snowflake_key.pub
```

```sql
ALTER USER YOUR_USER SET RSA_PUBLIC_KEY='<contents of snowflake_key.pub without the BEGIN and END lines>';
```

**Objects.** Run [`snowflake/tables_ddl.sql`](snowflake/tables_ddl.sql) in Snowsight.

**You can use your existing role and warehouse.** The script uses `AIRFLOW` and `INGESTION`, so replace those names before running it:

- `USE ROLE AIRFLOW;`
- `USE WAREHOUSE INGESTION;`
- `WAREHOUSE = INGESTION` in the dynamic table definition

Set the same names in `SNOWFLAKE_ROLE` and `SNOWFLAKE_WAREHOUSE` in `.env`. The role needs usage on the warehouse and permission to create the database (or use of an existing one), schema, stage, table and dynamic table.

To use a different database or schema than `RAW.ECOMMERCE_DATA`, also change those names in the script and in `SNOWFLAKE_DATABASE` and `SNOWFLAKE_SCHEMA`.

The script creates:

| Object | Purpose |
|---|---|
| `EVENTS_INTERNAL_STAGE` | Holds files briefly before `COPY` |
| `RAW_EVENTS` | Every loaded row with its source file, ETag and load time |
| `DT_EVENTS` | Typed events, one row per `event_id` (latest update wins) |

Optional: [`snowflake/analyst_access.sql`](snowflake/analyst_access.sql) gives analysts read access to `DT_EVENTS` only. Replace the warehouse, database and schema names there too.

## 4. Run the pipeline

```bash
docker compose up -d --build
docker compose ps      # wait until the services are healthy
docker compose exec airflow-scheduler airflow dags unpause s3_to_snowflake
docker compose exec airflow-scheduler airflow dags trigger s3_to_snowflake
```

Open `http://localhost:8080` (`airflow` / `airflow`). The `load_events` task log shows the number of files loaded. The Snowflake connection is built from `.env`, so there is nothing to set up in the UI.

**Slack alerts (optional).** To get a message when a task still fails after its four retries, set `SLACK_WEBHOOK_URL` in `.env` to a [Slack incoming webhook](https://api.slack.com/messaging/webhooks) and rerun `docker compose up -d`.

If you see `NoCredentialsError` or `ExpiredToken`, export the AWS credentials again (step 1) and rerun `docker compose up -d`.

## 5. Check the result

```sql
USE SCHEMA RAW.ECOMMERCE_DATA;
ALTER DYNAMIC TABLE DT_EVENTS REFRESH;   -- or wait for the 1 hour lag

SELECT COUNT(*) AS raw_rows, COUNT(DISTINCT source_file, source_etag) AS files FROM RAW_EVENTS;
SELECT COUNT(*) AS published_events FROM DT_EVENTS;
```

On a first load, `raw_rows` equals the generator's `total_events`. Published events are fewer, because each file contains one billing correction that replaces an earlier row.

**Incremental check:** trigger the DAG again and the counts stay the same. Run the generator again, trigger, and only the new files are added.

**Backfill** an older date that the 3-day window no longer covers:

```bash
docker compose exec airflow-scheduler airflow dags trigger s3_to_snowflake --conf '{"arrival_date":"2026-12-01"}'
```

Stop the stack with `docker compose down`.

# Design decisions

| Decision | Why | Trade-off |
|---|---|---|
| Internal stage | No storage integration or cross-account trust to set up | Files pass through the Airflow worker. At higher volume, use an external stage with Snowpipe |
| `RAW_EVENTS` records what was loaded | Retries are safe without a separate state table. `COPY` history alone is not enough: a purged file uploaded again is loaded again | A file with no loadable rows is retried on each run |
| 3-day window | Each run lists only a few folders | Older late files need a backfill |
| Key plus ETag | Detects new and changed files | Versions overwritten between runs are not captured |
| `ON_ERROR = 'SKIP_FILE'` | A bad file does not block good ones | The run fails afterwards so that someone looks at it |
| S3 details stored in the staged filename | `COPY` can record each row's source file without a lookup table | Names after the date folder are limited to 87 bytes. Longer ones are reported and not loaded |
| Dynamic table | Snowflake handles incremental refresh and deduplication | One hour lag is a target, not a guarantee |

**Edge cases handled:** retry after a committed `COPY`, changed or duplicate files, late and stale updates, malformed files and empty files (skipped).

**For about 30 data champions:** they share one published table with read-only access. In production I would add freshness alerts, a separate analyst warehouse and a named owner for schema changes.

# Testing

| Test | Result |
|---|---|
| 150 new files (3,203 events) | All loaded |
| Rerun with no new data | Nothing loaded |
| 10 more files (197 events) | Only those 10 loaded, no duplicates |
| Edge cases above, in a temporary schema | Passed |

The table above was run by hand against AWS and Snowflake.

[GitHub Actions](.github/workflows/checks.yml) runs these on every push, without any cloud credentials:

- `ruff` lint, `terraform fmt` and `validate`, and a Compose file check
- generator image build, with a test that files are valid NDJSON of 2–16 KB
- Airflow image build and DAG import

# Optional: create the AWS resources with Terraform

Skip this if you already have a bucket. Terraform creates a versioned, private bucket, the `airflow_role` with access limited to the event prefix, and a keyless `airflow_user`.

It expects an IAM user named `terraform_user` (trusted to assume `airflow_role`) and an AWS CLI profile `terraform_role` that is allowed to create these resources.

```bash
export TF_VAR_bucket_name=your-unique-bucket-name TF_VAR_region=eu-central-1
export AWS_PROFILE=terraform_role
terraform -chdir=terraform init
terraform -chdir=terraform plan -out=tf.tfplan
terraform -chdir=terraform apply tf.tfplan
unset AWS_PROFILE
```

The output `runtime_role_arn` is the role to use for steps 2 and 4. To remove everything later, empty the bucket (including old versions) and run `terraform -chdir=terraform destroy` with the same settings.
