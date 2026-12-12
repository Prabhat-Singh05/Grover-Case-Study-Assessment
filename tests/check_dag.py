from airflow.models import DagBag

bag = DagBag("/opt/airflow/dags", include_examples=False)
assert not bag.import_errors, bag.import_errors
assert "s3_to_snowflake" in bag.dags, "DAG s3_to_snowflake not found"
print("DAG imports successfully")
