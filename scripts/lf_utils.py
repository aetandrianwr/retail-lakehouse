"""Project-scoped Lake Formation setup, authorization and cleanup.

Account-wide defaults are preserved. Adding the operator as an admin is explicit.
"""
import argparse
import json
import os
import re
from pathlib import Path

import boto3
from botocore.exceptions import ClientError

from scripts.runtime import ROOT, load_config, project_session, locations, registered_locations, TABLES, lf_pages

STATE = ROOT / ".project"
VARS = ROOT / "terraform" / "project.auto.tfvars.json"
ADMIN_RECORD = STATE / "admin-added.json"


def current_identity(region):
    session = boto3.Session(region_name=region)
    identity = session.client("sts").get_caller_identity()
    arn = identity["Arn"]
    if ":assumed-role/" in arn:
        role_name = arn.split(":assumed-role/", 1)[1].split("/", 1)[0]
        if role_name == "voclabs":
            # The original environment uses this known, pathless IAM role.
            # Resolving its ARN does not require iam:GetRole.
            partition = arn.split(":", 2)[1]
            arn = f"arn:{partition}:iam::{identity['Account']}:role/voclabs"
        else:
            # Preserve the full IAM role path for other assumed roles.
            arn = session.client("iam").get_role(RoleName=role_name)["Role"]["Arn"]
    if not (":role/" in arn or ":user/" in arn):
        raise RuntimeError("Use an IAM role or IAM user, not the root account or a federated user ARN.")
    return session, identity["Account"], arn


def prepare(bootstrap_admin=False):
    project = os.environ.get("PROJECT_NAME", "retail-lakehouse")
    region = os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION") or boto3.Session().region_name or "us-east-1"
    if not re.fullmatch(r"[a-z][a-z0-9-]{2,21}[a-z0-9]", project):
        raise ValueError("PROJECT_NAME must be 4-23 lowercase letters, numbers or hyphens, beginning with a letter.")
    session, account, operator = current_identity(region)
    values = {"project": project, "region": region, "operator_arn": operator,
              "db_instance_class": os.environ.get("DB_INSTANCE_CLASS", "db.t4g.micro"),
              "db_engine_version": os.environ.get("DB_ENGINE_VERSION", "8.4")}
    STATE.mkdir(exist_ok=True, mode=0o700)
    binding_file = STATE / "identity.json"
    binding = {"project": project, "account_id": account, "region": region, "operator_arn": operator}
    if binding_file.exists() and json.loads(binding_file.read_text()) != binding:
        raise RuntimeError("This working directory is bound to another AWS project/account/operator. Use a fresh checkout.")
    lf = session.client("lakeformation")
    settings = lf.get_data_lake_settings()["DataLakeSettings"]
    admins = settings.get("DataLakeAdmins", [])
    if operator not in {a["DataLakePrincipalIdentifier"] for a in admins}:
        if not bootstrap_admin:
            raise RuntimeError("The operator is not a Lake Formation data lake admin. Use an existing admin or explicitly pass --bootstrap-lf-admin on an account where this change is authorized.")
        settings["DataLakeAdmins"] = [*admins, {"DataLakePrincipalIdentifier": operator}]
        lf.put_data_lake_settings(DataLakeSettings=settings)
        ADMIN_RECORD.write_text(json.dumps(binding))
        print(f"Added the operator as a Lake Formation admin in {region}; existing settings preserved.")
    binding_file.write_text(json.dumps(binding, indent=2))
    VARS.write_text(json.dumps(values, indent=2))
    print(f"Target: {project}, account {account}, region {region}")


def grant(lf, principal, resource, permissions):
    lf.grant_permissions(Principal={"DataLakePrincipalIdentifier": principal}, Resource=resource, Permissions=permissions)


def db_resource(name):
    return {"Database": {"Name": name}}


def table_resource(db, name=None):
    return {"Table": {"DatabaseName": db, **({"Name": name} if name else {"TableWildcard": {}})}}


def grant_data_location_access(lf_client, principal_arn, data_location_arn):
    grant(lf_client, principal_arn, {"DataLocation": {"ResourceArn": data_location_arn}}, ["DATA_LOCATION_ACCESS"])


def grant_database_access(lf_client, principal_arn, database_name, permissions=None):
    grant(lf_client, principal_arn, db_resource(database_name), permissions if permissions is not None else ["ALL"])


def grant_table_access(lf_client, principal_arn, database_name, table_name=None, permissions=None):
    grant(lf_client, principal_arn, table_resource(database_name, table_name), permissions if permissions is not None else ["ALL"])


def revoke_iam_default(lf, resource):
    """Remove IAM-only default grants from a specific project catalog resource."""
    principal = {"DataLakePrincipalIdentifier": "IAM_ALLOWED_PRINCIPALS"}
    entries = [item for page in lf_pages(lf, "list_permissions", Principal=principal, Resource=resource)
               for item in page.get("PrincipalResourcePermissions", [])]
    for item in entries:
        if not item["Permissions"]:
            continue
        kwargs = {"Principal": principal, "Resource": item["Resource"], "Permissions": item["Permissions"]}
        if item.get("PermissionsWithGrantOption"):
            kwargs["PermissionsWithGrantOption"] = item["PermissionsWithGrantOption"]
        lf.revoke_permissions(**kwargs)


def bootstrap(config):
    session = project_session(config)
    glue, lf = session.client("glue"), session.client("lakeformation")
    for name, zone in ((config["curated_database"], "curated_zone"), (config["presentation_database"], "presentation_zone")):
        database_input = {"Name": name, "Description": f"{config['project']} {zone}",
                          "LocationUri": f"s3://{config['lake_bucket']}/{zone}/", "CreateTableDefaultPermissions": [],
                          "Parameters": {"project": config["project"], "project_bucket": config["lake_bucket"]}}
        try:
            glue.create_database(DatabaseInput=database_input)
        except glue.exceptions.AlreadyExistsException:
            existing = glue.get_database(Name=name)["Database"]
            if existing.get("Parameters", {}).get("project_bucket") != config["lake_bucket"]:
                raise RuntimeError(f"Refusing to modify unowned database {name}")
            if existing.get("CreateTableDefaultPermissions"):
                glue.update_database(Name=name, DatabaseInput=database_input)
        # Remove the default IAM-only grant from this database, not the account-wide defaults.
        revoke_iam_default(lf, db_resource(name))
        for principal in (config["operator_arn"], config["glue_role_arn"]):
            grant_database_access(lf, principal, name, ["ALL"])
            grant_table_access(lf, principal, name, permissions=["ALL"])
        print(f"Configured catalog and permissions: {name}")


def grant_ml_permissions(config):
    """Register completed data locations and grant access to ratings_for_ml."""
    session = project_session(config)
    lf, glue = session.client("lakeformation"), session.client("glue")
    presentation = config["presentation_database"]
    for table in TABLES:
        glue.get_table(DatabaseName=presentation, Name=table)
    # Verify no table retained IAM-only defaults before registration and Machine Learning team permissions.
    for db in (config["curated_database"], presentation):
        revoke_iam_default(lf, db_resource(db))
        for page in glue.get_paginator("get_tables").paginate(DatabaseName=db):
            for table in page.get("TableList", []):
                revoke_iam_default(lf, table_resource(db, table["Name"]))
    registered = registered_locations(config)
    for arn in locations(config):
        if arn not in registered:
            lf.register_resource(ResourceArn=arn, UseServiceLinkedRole=True)
        for principal in (config["operator_arn"], config["glue_role_arn"]):
            grant_data_location_access(lf, principal, arn)
    ml = config["ml_arn"]
    grant_database_access(lf, ml, presentation, ["DESCRIBE"])
    grant_table_access(lf, ml, presentation, "ratings_for_ml", ["SELECT"])
    try:
        glue.get_database(Name="default")
    except glue.exceptions.EntityNotFoundException:
        pass
    else:
        # Athena can require DESCRIBE on its default database; no table access is granted.
        grant_database_access(lf, ml, "default", ["DESCRIBE"])
    print("Lake Formation registered curated and presentation zones; ml_data_lake_user has SELECT only on ratings_for_ml.")


def cleanup(config):
    session = project_session(config)
    lf, glue = session.client("lakeformation"), session.client("glue")
    # Deregister before deleting catalog entries and underlying buckets.
    registered = registered_locations(config)
    for arn in locations(config):
        if arn in registered:
            lf.deregister_resource(ResourceArn=arn)
    # Revoke the optional default-database grant, if present.
    ml = {"DataLakePrincipalIdentifier": config["ml_arn"]}
    try:
        for page in lf_pages(lf, "list_permissions", Principal=ml, Resource=db_resource("default")):
            for item in page.get("PrincipalResourcePermissions", []):
                if "DESCRIBE" in item["Permissions"]:
                    lf.revoke_permissions(Principal=ml, Resource=db_resource("default"), Permissions=["DESCRIBE"])
    except lf.exceptions.EntityNotFoundException:
        pass
    for db in (config["presentation_database"], config["curated_database"]):
        try:
            details = glue.get_database(Name=db)["Database"]
        except glue.exceptions.EntityNotFoundException:
            continue
        if details.get("Parameters", {}).get("project_bucket") != config["lake_bucket"]:
            raise RuntimeError(f"Refusing to delete unowned catalog database {db}")
        tables = [t["Name"] for page in glue.get_paginator("get_tables").paginate(DatabaseName=db) for t in page.get("TableList", [])]
        for table in tables:
            glue.delete_table(DatabaseName=db, Name=table)
        glue.delete_database(Name=db)
        print(f"Deleted owned catalog database {db}")


def restore_admin():
    if not ADMIN_RECORD.exists():
        return
    record = json.loads(ADMIN_RECORD.read_text())
    session, account, operator = current_identity(record["region"])
    if account != record["account_id"] or operator != record["operator_arn"]:
        raise RuntimeError("Use the original operator to restore the Lake Formation admin setting.")
    lf = session.client("lakeformation")
    settings = lf.get_data_lake_settings()["DataLakeSettings"]
    settings["DataLakeAdmins"] = [a for a in settings.get("DataLakeAdmins", []) if a["DataLakePrincipalIdentifier"] != operator]
    lf.put_data_lake_settings(DataLakeSettings=settings)
    ADMIN_RECORD.unlink()
    print("Removed the project-added Lake Formation admin entry; all other settings preserved.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["prepare", "bootstrap", "grant_ml_permissions", "cleanup", "restore-admin", "seed"])
    parser.add_argument("--bootstrap-lf-admin", action="store_true")
    args = parser.parse_args()
    if args.action == "prepare":
        prepare(args.bootstrap_lf_admin)
    elif args.action == "restore-admin":
        restore_admin()
    elif args.action == "seed":
        from scripts.runtime import run_job
        run_job(load_config(), "seed_mysql")
    else:
        globals()[args.action](load_config())


if __name__ == "__main__":
    main()
