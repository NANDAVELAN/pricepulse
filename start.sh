#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BACKEND_DIR="$ROOT_DIR/store-console"
FRONTEND_DIR="$ROOT_DIR/store-console/frontend"
VENV_ACTIVATE="$ROOT_DIR/.env/Scripts/activate"
ENV_FILE="$BACKEND_DIR/backend/.env"

AWS_PROFILE_NAME="${AWS_PROFILE:-default}"
AWS_REGION_NAME="${AWS_REGION:-us-east-1}"
DATA_MODE_OVERRIDE=""
FORCE_LOGIN="false"
SKIP_AWS="false"

usage() {
  cat <<EOF
Usage: ./start.sh [options]

Options:
  --mode <aws|mock>      Override DATA_MODE for this run (default: from backend/.env)
  --profile <name>       AWS CLI profile to verify/login (default: $AWS_PROFILE_NAME)
  --region <region>      AWS region (default: $AWS_REGION_NAME)
  --force-login          Always run 'aws login' before launching
  --skip-aws             Skip AWS login check (useful for mock mode)
  -h, --help             Show this help message
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --mode)
      DATA_MODE_OVERRIDE="${2:-}"
      shift 2
      ;;
    --profile)
      AWS_PROFILE_NAME="${2:-default}"
      shift 2
      ;;
    --region)
      AWS_REGION_NAME="${2:-us-east-1}"
      shift 2
      ;;
    --force-login)
      FORCE_LOGIN="true"
      shift
      ;;
    --skip-aws)
      SKIP_AWS="true"
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "Unknown option: $1" >&2
      usage
      exit 1
      ;;
  esac
done

# Determine active DATA_MODE
ACTIVE_MODE="$DATA_MODE_OVERRIDE"
if [[ -z "$ACTIVE_MODE" && -f "$ENV_FILE" ]]; then
  ACTIVE_MODE="$(grep -E '^DATA_MODE=' "$ENV_FILE" | head -n1 | cut -d'=' -f2 | tr -d '\r' || true)"
fi
ACTIVE_MODE="${ACTIVE_MODE:-aws}"

if [[ "$ACTIVE_MODE" == "mock" && "$FORCE_LOGIN" == "false" ]]; then
  SKIP_AWS="true"
fi

echo "=================================================="
echo "  PricePulse Store Console Launcher"
echo "  Mode:    $ACTIVE_MODE"
echo "  Profile: $AWS_PROFILE_NAME ($AWS_REGION_NAME)"
echo "=================================================="

# 1. AWS Login & Identity Check
if [[ "$SKIP_AWS" == "false" ]]; then
  if ! command -v aws >/dev/null 2>&1; then
    echo "ERROR: AWS CLI ('aws') not found in PATH." >&2
    exit 1
  fi

  export AWS_PROFILE="$AWS_PROFILE_NAME"
  export AWS_REGION="$AWS_REGION_NAME"
  export AWS_DEFAULT_REGION="$AWS_REGION_NAME"

  if [[ "$FORCE_LOGIN" == "true" ]]; then
    echo "[1/4] Running 'aws login' for profile '$AWS_PROFILE_NAME'..."
    aws login --profile "$AWS_PROFILE_NAME" --region "$AWS_REGION_NAME"
  else
    echo "[1/4] Checking AWS session for profile '$AWS_PROFILE_NAME'..."
    if ! aws sts get-caller-identity --profile "$AWS_PROFILE_NAME" --region "$AWS_REGION_NAME" >/dev/null 2>&1; then
      echo "AWS session expired or not logged in. Launching 'aws login'..."
      aws login --profile "$AWS_PROFILE_NAME" --region "$AWS_REGION_NAME"
    fi
  fi

  IDENTITY_OUT="$(aws sts get-caller-identity --profile "$AWS_PROFILE_NAME" --region "$AWS_REGION_NAME" --query '[Account,Arn]' --output text)"
  echo "Connected AWS Identity: $IDENTITY_OUT"
else
  echo "[1/4] Skipping AWS login check."
fi

# 2. Activate Python venv
if [[ ! -f "$VENV_ACTIVATE" ]]; then
  echo "ERROR: Python virtualenv not found at $VENV_ACTIVATE" >&2
  exit 1
fi
echo "[2/4] Activating Python venv..."
# shellcheck disable=SC1090
source "$VENV_ACTIVATE"

if [[ -n "$DATA_MODE_OVERRIDE" ]]; then
  export DATA_MODE="$DATA_MODE_OVERRIDE"
fi

# 3. Ensure frontend dependencies exist
if [[ ! -d "$FRONTEND_DIR/node_modules" ]]; then
  echo "[3/4] Installing frontend npm dependencies..."
  (cd "$FRONTEND_DIR" && npm install)
else
  echo "[3/4] Frontend dependencies ready."
fi

# 4. Launch Backend + Frontend with clean shutdown trap
BACKEND_PID=""
FRONTEND_PID=""

cleanup() {
  echo ""
  echo "Stopping PricePulse servers..."
  if [[ -n "$FRONTEND_PID" ]] && kill -0 "$FRONTEND_PID" 2>/dev/null; then
    kill "$FRONTEND_PID" 2>/dev/null || true
  fi
  if [[ -n "$BACKEND_PID" ]] && kill -0 "$BACKEND_PID" 2>/dev/null; then
    kill "$BACKEND_PID" 2>/dev/null || true
  fi
}
trap cleanup EXIT INT TERM

echo "[4/4] Starting FastAPI backend (http://127.0.0.1:8000)..."
(
  cd "$BACKEND_DIR"
  exec python -m uvicorn backend.main:app --host 127.0.0.1 --port 8000
) &
BACKEND_PID=$!

# Wait briefly for backend health
for _ in $(seq 1 30); do
  if python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/api/health', timeout=1)" >/dev/null 2>&1; then
    break
  fi
  sleep 0.5
done

echo "Starting Vite frontend (http://127.0.0.1:5173)..."
(
  cd "$FRONTEND_DIR"
  exec npm run dev -- --host 127.0.0.1 --port 5173
) &
FRONTEND_PID=$!

echo ""
echo "PricePulse Store Console is running:"
echo "  UI:      http://127.0.0.1:5173/"
echo "  API:     http://127.0.0.1:8000/docs"
echo "Press Ctrl+C to stop both servers."
echo ""

wait
