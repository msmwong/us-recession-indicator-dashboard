#!/usr/bin/env bash
# Local runner for weekly US Recession Indicator Monitor refresh.
# Usage:
#   ./scripts/run_weekly_update.sh [--push] [--email]

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
LOG_DIR="${REPO_DIR}/logs"
mkdir -p "${LOG_DIR}"
LOG_FILE="${LOG_DIR}/weekly_update.log"

PUSH=false
EMAIL=false
for arg in "$@"; do
  case "$arg" in
    --push) PUSH=true ;;
    --email) EMAIL=true ;;
    -h|--help)
      echo "Usage: $0 [--push] [--email]"
      echo "  --push   Commit and push updated data/HTML to git remote origin main"
      echo "  --email  Send weekly email digest via scripts/send_email.py"
      exit 0
      ;;
    *)
      echo "Unknown option: $arg" >&2
      exit 1
      ;;
  esac
done

ts() { date -u +"%Y-%m-%dT%H:%M:%SZ"; }

{
  echo "=== [$(ts)] Starting US Recession Indicator Monitor refresh ==="
  cd "${REPO_DIR}"
  python3 update_dashboard.py

  if [[ "${PUSH}" == "true" ]]; then
    git add data/recession_data.json data/weekly_email.html index.html us_recession_indicator_dashboard.html
    if git diff --cached --quiet; then
      echo "[$(ts)] No changes to commit."
    else
      git commit -m "chore(data): weekly US recession monitor refresh ($(date -u +%Y-%m-%d))"
      git push origin main
      echo "[$(ts)] Pushed updates to origin/main."
    fi
  fi

  if [[ "${EMAIL}" == "true" ]]; then
    python3 scripts/send_email.py
  fi
  echo "=== [$(ts)] Completed successfully ==="
} 2>&1 | tee -a "${LOG_FILE}"
