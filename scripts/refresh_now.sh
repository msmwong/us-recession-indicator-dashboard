#!/usr/bin/env bash
# Trigger an on-demand refresh of the US Recession Indicator Monitor to capture newly released data.
#
# Usage:
#   ./scripts/refresh_now.sh [--push] [--email] [--reason "Post-NFP release"]
#   ./scripts/refresh_now.sh --remote [--email] [--reason "Post-FOMC"] [--no-watch]

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
REPO_SLUG="msmwong/us-recession-indicator-dashboard"
WORKFLOW="weekly-update.yml"

REMOTE=false
PUSH=false
EMAIL=false
WATCH=true
REASON="on-demand refresh"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --remote) REMOTE=true; shift ;;
    --push) PUSH=true; shift ;;
    --email) EMAIL=true; shift ;;
    --no-watch) WATCH=false; shift ;;
    --reason) REASON="${2:-on-demand refresh}"; shift 2 ;;
    -h|--help)
      echo "Usage: $0 [--remote] [--push] [--email] [--reason \"note\"] [--no-watch]"
      echo "  --remote   Trigger GitHub Actions workflow remotely via gh CLI and watch until done"
      echo "  --push     (Local mode) Commit and push updated data/HTML to origin main"
      echo "  --email    Send refreshed weekly email digest"
      echo "  --reason   Optional release note recorded in commit message"
      exit 0
      ;;
    *)
      echo "Unknown option: $1" >&2
      exit 1
      ;;
  esac
done

if [[ "${REMOTE}" == "true" ]]; then
  command -v gh >/dev/null 2>&1 || { echo "gh CLI is required for --remote mode." >&2; exit 1; }
  echo "Triggering GitHub Actions workflow '${WORKFLOW}' on ${REPO_SLUG}..."
  gh workflow run "${WORKFLOW}" -R "${REPO_SLUG}" --ref main \
    -f "send_email=${EMAIL}" \
    -f "reason=${REASON}"
  if [[ "${WATCH}" == "true" ]]; then
    sleep 4
    RUN_ID=$(gh run list -R "${REPO_SLUG}" --workflow "${WORKFLOW}" --limit 1 --json databaseId --jq '.[0].databaseId')
    if [[ -n "${RUN_ID}" ]]; then
      echo "Watching run #${RUN_ID}..."
      gh run watch "${RUN_ID}" -R "${REPO_SLUG}" --exit-status
    fi
  fi
  exit 0
fi

cd "${REPO_DIR}"
python3 update_dashboard.py

if [[ "${PUSH}" == "true" ]]; then
  git add data/recession_data.json data/weekly_email.html index.html us_recession_indicator_dashboard.html
  if git diff --cached --quiet; then
    echo "No data changes to commit."
  else
    git commit -m "chore(data): US recession monitor refresh — ${REASON} ($(date -u +%Y-%m-%d))"
    git push origin main
    echo "Pushed refreshed dashboard to origin/main."
  fi
fi

if [[ "${EMAIL}" == "true" ]]; then
  python3 scripts/send_email.py
fi
