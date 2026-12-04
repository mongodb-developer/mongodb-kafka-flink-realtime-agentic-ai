#!/usr/bin/env bash
set -euo pipefail

SERVICE_NAME="mongodb-mcp"
REGION="us-east-1"
ACCOUNT_ID="722245653955"
IMAGE_ECR="${ACCOUNT_ID}.dkr.ecr.${REGION}.amazonaws.com/mongodb-mcp-server:latest"
LOCAL_IMAGE="mongodb-mcp-server:lightsail-local"
CACHE_DIR="${HOME}/.cache/streaming-agents"
TOKEN_FILE="${CACHE_DIR}/lightsail-mcp-token"
PROJECT_TAG="realtime-agentic-ai-webinar"

usage() {
  printf 'Usage: %s deploy|destroy\n' "$0" >&2
  exit 2
}

load_aws_env() {
  eval "$(uv run python - <<'PY'
from dotenv import dotenv_values
import shlex
v = dotenv_values('.env')
for out, key in [
    ('AWS_ACCESS_KEY_ID', 'TF_VAR_aws_bedrock_access_key'),
    ('AWS_SECRET_ACCESS_KEY', 'TF_VAR_aws_bedrock_secret_key'),
    ('AWS_SESSION_TOKEN', 'TF_VAR_aws_session_token'),
]:
    print(f'export {out}={shlex.quote(v.get(key) or "")}')
print('export AWS_REGION=us-east-1')
print('export AWS_DEFAULT_REGION=us-east-1')
PY
)"
}

check_account() {
  local acct
  acct="$(aws sts get-caller-identity --query Account --output text)"
  if [[ "$acct" != "$ACCOUNT_ID" ]]; then
    printf 'Unexpected AWS account: %s\n' "$acct" >&2
    exit 1
  fi
  printf 'AWS account verified: %s\n' "$acct"
}

require_tools() {
  aws --version >/dev/null
  docker info >/dev/null
  if ! command -v lightsailctl >/dev/null 2>&1; then
    brew install aws/tap/lightsailctl
  fi
}

ensure_image() {
  aws ecr get-login-password --region "$REGION" \
    | docker login --username AWS --password-stdin "${ACCOUNT_ID}.dkr.ecr.${REGION}.amazonaws.com" >/dev/null
  if docker pull --platform linux/amd64 "$IMAGE_ECR" >/dev/null 2>&1; then
    printf '%s\n' "$IMAGE_ECR"
  else
    docker buildx build --platform linux/amd64 --load -t "$LOCAL_IMAGE" mcp-server >/dev/null
    printf '%s\n' "$LOCAL_IMAGE"
  fi
}

ensure_service() {
  local state exists
  rm -f /tmp/mcp-lightsail-err
  if state="$(aws lightsail get-container-services --service-name "$SERVICE_NAME" --region "$REGION" --query 'containerServices[0].state' --output text 2>/tmp/mcp-lightsail-err)"; then
    if [[ "$state" != "None" && -n "$state" ]]; then
      exists=1
    else
      exists=0
    fi
  else
    if grep -qi 'AccessDenied' /tmp/mcp-lightsail-err; then
      cat /tmp/mcp-lightsail-err >&2
      exit 1
    fi
    exists=0
  fi

  if [[ "$exists" == "0" ]]; then
    if aws lightsail create-container-service \
      --service-name "$SERVICE_NAME" \
      --power small \
      --scale 1 \
      --region "$REGION" \
      --tags key=project,value="$PROJECT_TAG" >/dev/null 2>/tmp/mcp-lightsail-create-err; then
      printf 'Created Lightsail service %s\n' "$SERVICE_NAME"
    elif grep -Eqi 'already exists|ServiceAlreadyExists|ResourceAlreadyExists' /tmp/mcp-lightsail-create-err; then
      printf 'Reusing existing Lightsail service %s\n' "$SERVICE_NAME"
    else
      cat /tmp/mcp-lightsail-create-err >&2
      exit 1
    fi
  else
    printf 'Reusing existing Lightsail service %s (state=%s)\n' "$SERVICE_NAME" "$state"
  fi

  for _ in {1..20}; do
    state="$(aws lightsail get-container-services --service-name "$SERVICE_NAME" --region "$REGION" --query 'containerServices[0].state' --output text)"
    [[ "$state" == "READY" || "$state" == "RUNNING" ]] && return 0
    sleep 30
  done
  printf 'Timed out waiting for Lightsail service readiness\n' >&2
  exit 1
}

push_image() {
  local image="$1"
  aws lightsail push-container-image \
    --service-name "$SERVICE_NAME" \
    --label mcp \
    --image "$image" \
    --region "$REGION" \
    | awk '/Refer to this image as/ {gsub(/"/, "", $6); print $6}'
}

deploy_container() {
  local lightsail_image="$1"
  mkdir -p "$CACHE_DIR"
  chmod 700 "$CACHE_DIR"
  local containers_file public_file
  containers_file="$(mktemp "${CACHE_DIR}/lightsail-containers-json-XXXXXX")"
  public_file="$(mktemp "${CACHE_DIR}/lightsail-public-json-XXXXXX")"
  chmod 600 "$containers_file" "$public_file"
  trap 'rm -f "$containers_file" "$public_file"' RETURN

  uv run python - "$lightsail_image" "$TOKEN_FILE" "$containers_file" "$public_file" <<'PY'
import json, os, secrets, stat, sys
from pathlib import Path
from urllib.parse import quote_plus
from dotenv import dotenv_values
image, token_file, containers_file, public_file = sys.argv[1:]
v = dotenv_values('.env')
base = (v.get('TF_VAR_mongodb_connection_string') or '').strip()
user = (v.get('TF_VAR_mongodb_username') or '').strip()
pw = (v.get('TF_VAR_mongodb_password') or '').strip()
if not base or not user or not pw:
    raise SystemExit('Missing MongoDB connection string, username, or password in .env')
if '://' in base:
    scheme, rest = base.split('://', 1)
    host_part = rest.split('/', 1)[0]
    if '@' in host_part:
        rest = rest.split('@', 1)[1]
    mongo_conn = f'{scheme}://{quote_plus(user)}:{quote_plus(pw)}@{rest}'
else:
    mongo_conn = f'mongodb+srv://{quote_plus(user)}:{quote_plus(pw)}@{base}'
token = secrets.token_hex(32)
Path(token_file).write_text(token)
os.chmod(token_file, stat.S_IRUSR | stat.S_IWUSR)
containers = {
    'mcp': {
        'image': image,
        'ports': {'8080': 'HTTP'},
        'environment': {
            'MDB_MCP_CONNECTION_STRING': mongo_conn,
            'MDB_MCP_HTTP_HEADERS': json.dumps({'Authorization': f'Bearer {token}'}),
            'MDB_MCP_EXTERNALLY_MANAGED_SESSIONS': 'true',
            'MDB_MCP_HTTP_RESPONSE_TYPE': 'json',
            'MDB_MCP_TRANSPORT': 'http',
            'MDB_MCP_HTTP_HOST': '0.0.0.0',
            'MDB_MCP_HTTP_PORT': '8000',
            'MDB_MCP_LOGGERS': 'stderr,mcp',
        },
    }
}
public_endpoint = {
    'containerName': 'mcp',
    'containerPort': 8080,
    'healthCheck': {'path': '/mcp', 'successCodes': '200-499'},
}
Path(containers_file).write_text(json.dumps(containers))
Path(public_file).write_text(json.dumps(public_endpoint))
PY

  aws lightsail create-container-service-deployment \
    --service-name "$SERVICE_NAME" \
    --containers "file://${containers_file}" \
    --public-endpoint "file://${public_file}" \
    --region "$REGION" >/dev/null
  rm -f "$containers_file" "$public_file"
  trap - RETURN

  for _ in {1..30}; do
    local state deploy_state
    state="$(aws lightsail get-container-services --service-name "$SERVICE_NAME" --region "$REGION" --query 'containerServices[0].state' --output text)"
    deploy_state="$(aws lightsail get-container-services --service-name "$SERVICE_NAME" --region "$REGION" --query 'containerServices[0].currentDeployment.state' --output text)"
    printf 'Lightsail service state=%s deployment=%s\n' "$state" "$deploy_state"
    [[ "$state" == "RUNNING" && "$deploy_state" == "ACTIVE" ]] && return 0
    if [[ "$deploy_state" == "FAILED" ]]; then
      aws lightsail get-container-log --service-name "$SERVICE_NAME" --container-name mcp --region "$REGION" --query 'logEvents[-50:].message' --output text \
        | sed -E 's#mongodb(\+srv)?://[^[:space:]]+#mongodb://<redacted>#g; s/Bearer [A-Za-z0-9._~+\/-=]+/Bearer <redacted>/g' >&2
      exit 1
    fi
    sleep 30
  done
  printf 'Timed out waiting for Lightsail deployment RUNNING/ACTIVE\n' >&2
  exit 1
}

ensure_atlas_access() {
  uv run python - <<'PY'
from dotenv import dotenv_values
from requests.auth import HTTPDigestAuth
import requests
v = dotenv_values('.env')
public = v.get('ATLAS_PUBLIC_KEY') or ''
private = v.get('ATLAS_PRIVATE_KEY') or ''
project = v.get('ATLAS_PROJECT_ID') or ''
base = f'https://cloud.mongodb.com/api/atlas/v2/groups/{project}/accessList'
headers = {'Accept': 'application/vnd.atlas.2023-02-01+json', 'Content-Type': 'application/json'}
auth = HTTPDigestAuth(public, private)
r = requests.get(base, headers=headers, auth=auth, timeout=30)
r.raise_for_status()
if any(item.get('cidrBlock') == '0.0.0.0/0' for item in r.json().get('results', [])):
    print('Atlas access list already has 0.0.0.0/0')
    raise SystemExit(0)
r = requests.post(base, headers=headers, auth=auth, json=[{
    'cidrBlock': '0.0.0.0/0',
    'comment': 'Temporary - realtime-agentic-ai webinar MCP on Lightsail',
    'deleteAfterDate': '2026-12-05T00:00:00Z',
}], timeout=30)
r.raise_for_status()
print('Atlas access list added 0.0.0.0/0')
PY
}

test_mcp() {
  uv run python - <<'PY'
from pathlib import Path
import json, os, subprocess, time, urllib.error, urllib.request
from dotenv import dotenv_values
v = dotenv_values('.env')
env = os.environ.copy()
env.update({
    'AWS_ACCESS_KEY_ID': v.get('TF_VAR_aws_bedrock_access_key') or '',
    'AWS_SECRET_ACCESS_KEY': v.get('TF_VAR_aws_bedrock_secret_key') or '',
    'AWS_SESSION_TOKEN': v.get('TF_VAR_aws_session_token') or '',
    'AWS_REGION': 'us-east-1',
    'AWS_DEFAULT_REGION': 'us-east-1',
})
url = subprocess.check_output(['aws','lightsail','get-container-services','--service-name','mongodb-mcp','--region','us-east-1','--query','containerServices[0].url','--output','text'], env=env, text=True).strip().rstrip('/')
token = (Path.home() / '.cache' / 'streaming-agents' / 'lightsail-mcp-token').read_text().strip()
body = json.dumps({'jsonrpc':'2.0','method':'initialize','params':{'protocolVersion':'2024-11-05','capabilities':{},'clientInfo':{'name':'lightsail-check','version':'1.0'}},'id':1}).encode()
endpoint = f'{url}/mcp'
for attempt in range(40):
    req = urllib.request.Request(endpoint, data=body, method='POST', headers={'Content-Type':'application/json','Accept':'application/json, text/event-stream','Authorization':f'Bearer {token}'})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            if resp.status == 200 and 'result' in resp.read().decode('utf-8', 'replace'):
                break
    except Exception:
        pass
    if attempt % 4 == 3:
        print(f'MCP initialize still pending after {(attempt + 1) * 15}s')
    time.sleep(15)
else:
    raise SystemExit('MCP initialize did not pass')
try:
    req = urllib.request.Request(endpoint, data=body, method='POST', headers={'Content-Type':'application/json','Accept':'application/json, text/event-stream'})
    urllib.request.urlopen(req, timeout=10)
    raise SystemExit('Unauthenticated MCP request unexpectedly succeeded')
except urllib.error.HTTPError as e:
    if e.code not in (401, 403):
        raise
print(url)
PY
}

update_env() {
  local url="$1"
  uv run python - "$url" "$TOKEN_FILE" <<'PY'
from pathlib import Path
import sys
url, token_file = sys.argv[1:]
token = Path(token_file).read_text().strip()
path = Path('.env')
updates = {'TF_VAR_mcp_server_url': url.rstrip('/'), 'TF_VAR_mcp_auth_token': token}
seen = set(); out = []
for line in path.read_text().splitlines():
    if '=' in line and not line.lstrip().startswith('#'):
        key = line.split('=', 1)[0].strip()
        if key in updates:
            out.append(f'{key}={updates[key]}')
            seen.add(key)
            continue
    out.append(line)
for key, value in updates.items():
    if key not in seen:
        out.append(f'{key}={value}')
path.write_text('\n'.join(out) + '\n')
PY
}

deploy() {
  load_aws_env
  check_account
  require_tools
  local image lightsail_image url
  image="$(ensure_image)"
  ensure_service
  lightsail_image="$(push_image "$image")"
  deploy_container "$lightsail_image"
  ensure_atlas_access
  url="$(test_mcp)"
  update_env "$url"
  printf 'Lightsail MCP ready: %s\n' "$url"
}

destroy() {
  load_aws_env
  check_account
  aws lightsail delete-container-service --service-name "$SERVICE_NAME" --region "$REGION" >/dev/null || true
  uv run python - <<'PY'
from pathlib import Path
path = Path('.env')
remove = {'TF_VAR_mcp_server_url', 'TF_VAR_mcp_auth_token'}
out = []
for line in path.read_text().splitlines():
    if '=' in line and not line.lstrip().startswith('#'):
        key = line.split('=', 1)[0].strip()
        if key in remove:
            continue
    out.append(line)
path.write_text('\n'.join(out) + '\n')
PY
  rm -f "$TOKEN_FILE"
  printf 'Lightsail MCP service delete requested and .env MCP overrides removed.\n'
}

[[ $# -eq 1 ]] || usage
case "$1" in
  deploy) deploy ;;
  destroy) destroy ;;
  *) usage ;;
esac
