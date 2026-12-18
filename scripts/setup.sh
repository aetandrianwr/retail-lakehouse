#!/usr/bin/env bash
# Prepare a local notebook, or provision the AWS stack with --aws.
# The assignment also shows "source scripts/setup.sh". Keep shell options,
# changes of directory and exit calls isolated from an interactive shell.
if [[ "${BASH_SOURCE[0]}" != "$0" ]]; then
    bash "${BASH_SOURCE[0]}" "$@"
    return $?
fi
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
umask 077

usage() {
    echo "Usage: $0 [--local | --aws [--yes] [--bootstrap-lf-admin]]"
}
mode=""
apply_flags=()
prepare_flags=()
for arg in "$@"; do
    case "$arg" in
        --local) [[ "$mode" != aws ]] || { usage >&2; exit 2; }; mode=local ;;
        --aws|--yes|--bootstrap-lf-admin)
            [[ "$mode" != local ]] || { usage >&2; exit 2; }
            mode=aws
            case "$arg" in
                --yes) apply_flags+=(-input=false -auto-approve) ;;
                --bootstrap-lf-admin) prepare_flags+=(--bootstrap-lf-admin) ;;
            esac ;;
        -h|--help) usage; exit 0 ;;
        *) usage >&2; exit 2 ;;
    esac
done
if [[ -z "$mode" ]]; then
    mode=local
    if [[ -f .project/identity.json && ! -f .project/local ]]; then mode=aws; fi
fi
if [[ "$mode" == local ]]; then
    echo "Preparing local Spark and Iceberg. No AWS resources will be changed."
    command -v java >/dev/null || { echo 'Install Java 11 or 17 first.' >&2; exit 1; }
    mkdir -p .project
    python3 -m pip install --disable-pip-version-check -q -r scripts/requirements-local.txt
    jar=.project/iceberg.jar
    checksum=81cdac61bf212e4274e6794a2bf15f73e5842985bebfac66f0daedf45360c4c5
    if [[ ! -f "$jar" ]] || ! echo "$checksum  $jar" | sha256sum -c --status; then
        trap 'rm -f .project/iceberg.jar.tmp' EXIT
        curl -fsSL --retry 3 https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.7.2/iceberg-spark-runtime-3.5_2.12-1.7.2.jar -o "$jar.tmp"
        echo "$checksum  $jar.tmp" | sha256sum -c
        mv "$jar.tmp" "$jar"
    fi
    touch .project/local
    echo "Local setup complete. Open retail_lakehouse.ipynb and run all cells."
    exit 0
fi
command -v terraform >/dev/null || { echo 'Install Terraform >= 1.5 first.' >&2; exit 1; }
python3 -c 'import boto3, awswrangler, matplotlib, pandas' || { echo 'The current Python environment must include boto3, awswrangler, matplotlib and pandas.' >&2; exit 1; }
python3 -m scripts.lf_utils prepare "${prepare_flags[@]}"
terraform -chdir=terraform init -input=false
terraform -chdir=terraform apply "${apply_flags[@]}"
terraform -chdir=terraform output -json project_config > .project/config.json.tmp
mv .project/config.json.tmp .project/config.json
python3 -m scripts.lf_utils bootstrap
python3 -m scripts.lf_utils seed
rm -f .project/local
printf '\nSetup complete. Open retail_lakehouse.ipynb.\n'
