"""Small helpers for the notebook: no hard-coded account IDs or job-run IDs."""
import json
import time
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor

import boto3
from botocore.exceptions import ClientError

ROOT = Path(__file__).resolve().parents[1]
CONFIG = ROOT / ".project" / "config.json"
TABLES = ("ratings", "ratings_for_ml", "sales_report", "ratings_per_product")
TERMINAL_STATES = {"SUCCEEDED", "FAILED", "STOPPED", "TIMEOUT", "ERROR", "EXPIRED"}


def load_config():
    if not CONFIG.exists():
        raise RuntimeError("Run ./scripts/setup.sh first; project configuration is missing.")
    return json.loads(CONFIG.read_text())


def project_session(config):
    session = boto3.Session(region_name=config["region"])
    account = session.client("sts").get_caller_identity()["Account"]
    if account != config["account_id"]:
        raise RuntimeError("AWS account does not match this project configuration.")
    return session


def run_job(config, key, arguments=None, timeout=1800):
    client = project_session(config).client("glue")
    name = config["jobs"][key]
    run_id = client.start_job_run(JobName=name, Arguments=arguments or {})["JobRunId"]
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        run = client.get_job_run(JobName=name, RunId=run_id, PredecessorsIncluded=False)["JobRun"]
        state = run["JobRunState"]
        if state == "SUCCEEDED":
            print(f"{key}: {state} ({run_id})")
            return {"job": key, "run_id": run_id, "state": state}
        if state in TERMINAL_STATES:
            raise RuntimeError(f"{name} {run_id}: {state}: {run.get('ErrorMessage', '')}")
        time.sleep(10)
    raise TimeoutError(f"{name} {run_id} is still running; inspect AWS Glue before retrying.")


def run_parallel(config, *keys):
    with ThreadPoolExecutor(max_workers=len(keys)) as pool:
        return list(pool.map(lambda key: run_job(config, key), keys))


def list_objects(config, prefix):
    s3 = project_session(config).client("s3")
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=config["lake_bucket"], Prefix=prefix)
    return [obj["Key"] for page in pages for obj in page.get("Contents", []) if obj["Size"]]


def require_landing(config):
    for name in ("customers", "employees", "offices", "orderdetails", "orders", "payments", "productlines", "products"):
        assert list_objects(config, f"landing_zone/rds/{name}/"), f"Missing landing table {name}"
    assert list_objects(config, "landing_zone/json/ratings/"), "Missing ratings landing files"


def athena_query(config, sql, database=None, *, session=None, workgroup=None, timeout=600):
    """Execute Athena SQL and fail on errors; useful for DDL and permission tests."""
    client = (session or project_session(config)).client("athena")
    execution_id = client.start_query_execution(QueryString=sql, QueryExecutionContext={
        "Database": database or config["curated_database"], "Catalog": "AwsDataCatalog"
    }, WorkGroup=workgroup or config["engineering_workgroup"])["QueryExecutionId"]
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        status = client.get_query_execution(QueryExecutionId=execution_id)["QueryExecution"]["Status"]
        if status["State"] == "SUCCEEDED":
            return execution_id
        if status["State"] in {"FAILED", "CANCELLED"}:
            raise RuntimeError(f"Athena {execution_id}: {status['State']}: {status.get('StateChangeReason', '')}")
        time.sleep(2)
    client.stop_query_execution(QueryExecutionId=execution_id)
    raise TimeoutError(f"Athena query timed out: {execution_id}")


def read_sql(config, sql, database=None, *, session=None, workgroup=None):
    import awswrangler as wr
    # Direct SELECT avoids creating temporary CTAS tables, including queries by ml_data_lake_user.
    return wr.athena.read_sql_query(sql=sql, database=database or config["curated_database"],
        workgroup=workgroup or config["engineering_workgroup"], ctas_approach=False,
        boto3_session=session or project_session(config))


def publish(config):
    """Publish four presentation Iceberg tables. Only run before LF locations are registered."""
    require_unregistered(config)
    glue = project_session(config).client("glue")
    database = config["presentation_database"]
    for table in TABLES:
        # Never silently overwrite an existing presentation snapshot.
        try:
            glue.get_table(DatabaseName=database, Name=table)
        except glue.exceptions.EntityNotFoundException:
            select = (ROOT / "sql" / f"{table}.sql").read_text().format(curated=config["curated_database"])
            query = f"""CREATE TABLE {table} WITH (
                table_type = 'ICEBERG', is_external = false, format = 'PARQUET',
                location = 's3://{config['lake_bucket']}/presentation_zone/{table}/'
            ) AS {select}"""
            print(f"{table}: {athena_query(config, query, database)}")
        else:
            raise RuntimeError(f"Presentation table {table} already exists. Use a fresh deployment; do not mix snapshots.")


def locations(config):
    return [f"arn:aws:s3:::{config['lake_bucket']}/{zone}" for zone in ("curated_zone", "presentation_zone")]


def lf_pages(client, operation, **kwargs):
    """Lake Formation ListResources/ListPermissions have tokens but no boto3 paginators."""
    while True:
        page = getattr(client, operation)(**kwargs)
        yield page
        token = page.get("NextToken")
        if not token:
            break
        kwargs["NextToken"] = token


def registered_locations(config):
    lf = project_session(config).client("lakeformation")
    return {r["ResourceArn"] for page in lf_pages(lf, "list_resources") for r in page.get("ResourceInfoList", [])}


def require_unregistered(config):
    if set(locations(config)) & registered_locations(config):
        raise RuntimeError("The Lake Formation data locations are registered. This project uses a one-run lifecycle; destroy and provision a fresh stack to rebuild.")


def assume_ml(config):
    session = project_session(config)
    creds = session.client("sts").assume_role(RoleArn=config["ml_arn"], RoleSessionName="retail-ml-check")["Credentials"]
    return boto3.Session(aws_access_key_id=creds["AccessKeyId"], aws_secret_access_key=creds["SecretAccessKey"],
        aws_session_token=creds["SessionToken"], region_name=config["region"])


def assert_denied(config, sql, session):
    try:
        athena_query(config, sql, config["presentation_database"], session=session, workgroup=config["ml_workgroup"])
    except (RuntimeError, ClientError) as exc:
        reason = str(exc).lower()
        if not any(token in reason for token in ("permission", "access denied", "accessdenied", "not authorized", "table_not_found", "table not found", "does not exist")):
            raise
        print(f"Expected denial: {sql}\n{exc}")
    else:
        raise AssertionError(f"Unexpected access: {sql}")
