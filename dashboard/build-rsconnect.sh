set -euo pipefail

rm -rf dashboard-build dist build

# Copy dashboard files
mkdir -p dashboard-build
cp -r waphl-data/src/ waphl-data/dashboard/. dashboard-build/
# Workflow schemes: the inspect and transfer pages read ./schemes relative to
# the app directory (the Docker image copies them to /app/schemes the same way).
cp -r waphl-data/schemes dashboard-build/schemes
cp -r waphl-data/configs dashboard-build/configs
cat waphl-data/pyproject.toml \
  | grep -Ev 'firecloud|google' \
  | sed 's/requires = \["setuptools[^"]*"\]/requires = ["setuptools"]/' \
  > dashboard-build/pyproject.toml

# Python to build with. Set PYTHON_BIN to choose one (match the Python version
# on Posit Connect); otherwise use the newest under /opt, then PATH.
PYTHON_BIN="${PYTHON_BIN:-$(
  find /opt -type f -path '*/bin/python*' -executable 2>/dev/null \
    | grep -E '/bin/python([0-9]+(\.[0-9]+)?)?$' \
    | sort -V \
    | tail -n 1
)}"

if [ -z "${PYTHON_BIN}" ]; then
  PYTHON_BIN="$(command -v python3 || true)"
fi

if [ -z "${PYTHON_BIN}" ]; then
  PYTHON_BIN="$(command -v python || true)"
fi

if [ -z "${PYTHON_BIN}" ]; then
  echo "Error: could not find a usable Python executable under /opt or in PATH." >&2
  exit 1
fi

echo "Using Python: ${PYTHON_BIN}"
"${PYTHON_BIN}" --version

# Ensure pip is available
if ! "${PYTHON_BIN}" -m pip --version >/dev/null 2>&1; then
  echo "Error: pip is not available for ${PYTHON_BIN}" >&2
  exit 1
fi

# Build the wheel with `pip wheel`. It installs nothing into the interpreter,
# so it works on Pythons you can't modify (uv-managed, system/PEP 668), and
# needs no 'build' package.
(
  cd dashboard-build
  "${PYTHON_BIN}" -m pip wheel --no-deps --wheel-dir dist .
)

# Point requirements.txt at the built wheel
WHEEL_PATH="$(find dashboard-build/dist -maxdepth 1 -type f -name '*.whl' | sort -V | tail -n 1)"

if [ -z "${WHEEL_PATH}" ]; then
  echo "Error: no wheel was built in dashboard-build/dist" >&2
  exit 1
fi

# Pin every dependency. Connect resolves requirements.txt with pip; given only
# the wheel's open-ended ranges, pip backtracks through boto3/botocore/
# aiobotocore releases until it gives up (ResolutionTooDeepError). With every
# version pinned there is nothing to resolve. Pins are for this Python version
# (the one rsconnect records for Connect to match). Set INDEX_URL to resolve
# against the same index Connect installs from (e.g. its Package Manager), so
# only versions it actually has are pinned.
PY_VER="$("${PYTHON_BIN}" -c 'import sys; print(f"{sys.version_info[0]}.{sys.version_info[1]}")')"
INDEX_ARGS=()
if [ -n "${INDEX_URL:-}" ]; then
  INDEX_ARGS=(--index-url "${INDEX_URL}")
fi
if command -v uv >/dev/null 2>&1; then
  uv pip compile dashboard-build/pyproject.toml --python-version "${PY_VER}" --no-header \
    ${INDEX_ARGS[@]+"${INDEX_ARGS[@]}"} -o dashboard-build/requirements.txt
elif "${PYTHON_BIN}" -m piptools --version >/dev/null 2>&1; then
  "${PYTHON_BIN}" -m piptools compile --quiet --no-header --strip-extras ${INDEX_ARGS[@]+"${INDEX_ARGS[@]}"} \
    -o dashboard-build/requirements.txt dashboard-build/pyproject.toml
else
  echo "Error: need uv (https://docs.astral.sh/uv/) or pip-tools (${PYTHON_BIN} -m pip install pip-tools)" \
       "to pin requirements.txt for Connect." >&2
  exit 1
fi
echo "./dist/$(basename "${WHEEL_PATH}")" >> dashboard-build/requirements.txt

echo "Generated requirements.txt:"
cat dashboard-build/requirements.txt

# replace --new with --app-id if the guid is known and you want to redeploy the same app
rsconnect \
    deploy streamlit \
    --new \
    -t 'WAPHL Bioinformatics Results' \
    -E AWS_ACCESS_KEY_ID="$AWS_ACCESS_KEY_ID" \
    -E AWS_SECRET_ACCESS_KEY="$AWS_SECRET_ACCESS_KEY" \
    -E AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION}" \
    -E WAPHL_STACK="${WAPHL_STACK:-waphl-prod2res}" \
    dashboard-build/
# Buckets, queues, job definitions and Terra settings come from the stack's
# /<stack>/stack and /<stack>/config parameters (the AWS key above needs
# ssm:GetParameter on them). Launching on Seqera also needs
# secretsmanager:GetSecretValue on <stack>/seqera and s3:PutObject/ListBucket
# on the production bucket's workflow/ prefix. The old PROD_BUCKET, RES_BUCKET, P2R_QUEUE_URL,
# P2RT_JOB_QUEUE, P2RT_JOB_DEFINITION, TERRA_PROJECT and TERRA_WORKSPACES
# variables still work as fallbacks if set on the content in Posit Connect.