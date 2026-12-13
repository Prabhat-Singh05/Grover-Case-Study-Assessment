import logging
import os
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

from airflow.decorators import dag, task
from airflow.operators.python import get_current_context
from airflow.providers.common.sql.hooks.sql import fetch_all_handler
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from helpers.alerts import alert_failure

SQL_DIR = Path(__file__).resolve().parents[1] / "sql"
BATCH_SIZE = 500
log = logging.getLogger(__name__)


def snowflake_hook():
    return SnowflakeHook(
        snowflake_conn_id="snowflake_conn", session_parameters={"TIMEZONE": "UTC"},
    )


def loaded_files(hook, prefixes):
    """Return the (key, etag) revisions already in raw under these prefixes."""
    rows = hook.get_records(
        (SQL_DIR / "loaded_files.sql").read_text(),
        {"patterns": [f"{prefix}%" for prefix in prefixes]},
    )
    return {tuple(row) for row in rows}


@dag(
    schedule="0 * * * *",
    start_date=datetime(2026, 12, 11),
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 4,
        "retry_delay": timedelta(minutes=5),
        "on_failure_callback": alert_failure,
    },
)
def s3_to_snowflake():
    @task
    def load_events():
        import boto3

        context = get_current_context()
        override = (context["dag_run"].conf or {}).get("arrival_date")
        end = context["data_interval_end"].astimezone(UTC).date()
        days = [date.fromisoformat(override)] if override else [
            end - timedelta(days=i) for i in range(3)]
        base = os.environ["S3_PREFIX"].strip("/")
        prefixes = [f"{base}/ingestion_date={day}/" for day in days]

        hook = snowflake_hook()
        committed = loaded_files(hook, prefixes)
        s3 = boto3.client("s3", region_name=os.environ["AWS_DEFAULT_REGION"])
        bucket = os.environ["S3_BUCKET"]
        paginator = s3.get_paginator("list_objects_v2")
        pending, too_long = {}, []
        with TemporaryDirectory() as temp:
            for index, prefix in enumerate(prefixes):
                # The folder goes in the stage path, so its length is not limited by filenames.
                folder = prefix.encode().hex()
                local = Path(temp) / str(index)
                local.mkdir()
                for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
                    for obj in page.get("Contents", []):
                        key, etag = obj["Key"], obj["ETag"].strip('"')
                        if key.endswith("/") or (key, etag) in committed:
                            continue
                        if obj["Size"] == 0:
                            log.warning("Skipping empty object: %s", key)
                            continue
                        # copy_events.sql rebuilds the S3 metadata from the stage path and name.
                        rest = key.removeprefix(prefix).encode().hex()
                        modified = int(obj["LastModified"].timestamp())
                        name = f"{rest}.{etag.encode().hex()}.{modified}.json"
                        if len(name) > 255:
                            too_long.append(key)
                            continue
                        s3.download_file(bucket, key, str(local / name))
                        pending[f"{folder}/{name}"] = (key, etag)
                if any(local.iterdir()):
                    hook.run(f"PUT 'file://{local}/*.json' "
                             f"@EVENTS_INTERNAL_STAGE/{folder} AUTO_COMPRESS=FALSE")

        sql = (SQL_DIR / "copy_events.sql").read_text()
        names = list(pending)
        for start in range(0, len(names), BATCH_SIZE):
            results = hook.run(
                sql,
                autocommit=True,
                parameters={"files": names[start:start + BATCH_SIZE]},
                handler=fetch_all_handler,
            )
            log.info("COPY results: %s", results)
        # A failed PUT or a skipped file does not raise, so confirm every file landed.
        committed = loaded_files(hook, prefixes)
        missing = [key for key, etag in pending.values() if (key, etag) not in committed]
        log.info("Loaded %d files", len(pending) - len(missing))
        # Fail only after the valid files are loaded, so one bad file does not block them.
        if missing or too_long:
            raise RuntimeError(f"Not loaded. Missing after COPY: {missing}. Name too long: {too_long}")

    load_events()


s3_to_snowflake()