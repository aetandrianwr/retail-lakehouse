#!/usr/bin/env bash
# Destroy only resources owned by this disposable project. All project data is deleted.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
if [[ ! -f .project/identity.json ]]; then
    echo 'No project identity found; refusing to destroy an unknown stack.' >&2; exit 1
fi
if [[ "${1:-}" != "--yes" ]]; then
    read -r -p 'Permanently delete the project RDS database, S3 data, catalog and jobs? Type DELETE: ' answer
    [[ "$answer" == DELETE ]] || { echo 'Cancelled.'; exit 0; }
fi
# Verify account even if setup failed before writing the Terraform output.
python3 - <<'PY'
import json
from pathlib import Path
from scripts.lf_utils import current_identity
expected = json.loads(Path('.project/identity.json').read_text())
_, account, operator = current_identity(expected['region'])
if (account, operator) != (expected['account_id'], expected['operator_arn']):
    raise SystemExit('Wrong AWS account/operator for this project; aborting.')
PY
if [[ -f .project/config.json ]]; then
    python3 -m scripts.lf_utils cleanup
fi
terraform -chdir=terraform destroy -auto-approve -input=false
python3 -m scripts.lf_utils restore-admin
rm -f .project/config.json .project/identity.json terraform/project.auto.tfvars.json
printf '\nProject destroyed. Check AWS Billing and CloudWatch for retained service logs.\n'
