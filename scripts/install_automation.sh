#!/usr/bin/env bash
# Install local weekly automation (Monday 00:00 UTC = Monday 08:00 HKT) via cron, systemd, or launchd.
# Usage:
#   ./scripts/install_automation.sh [--cron | --systemd | --launchd] [--push] [--email] [--uninstall] [--dry-run]

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
RUNNER="${REPO_DIR}/scripts/run_weekly_update.sh"

MODE=""
FLAGS=""
UNINSTALL=false
DRY_RUN=false

for arg in "$@"; do
  case "$arg" in
    --cron) MODE="cron" ;;
    --systemd) MODE="systemd" ;;
    --launchd) MODE="launchd" ;;
    --push) FLAGS="${FLAGS} --push" ;;
    --email) FLAGS="${FLAGS} --email" ;;
    --uninstall) UNINSTALL=true ;;
    --dry-run) DRY_RUN=true ;;
    -h|--help)
      echo "Usage: $0 [--cron | --systemd | --launchd] [--push] [--email] [--uninstall] [--dry-run]"
      exit 0
      ;;
    *)
      echo "Unknown option: $arg" >&2
      exit 1
      ;;
  esac
done

if [[ -z "${MODE}" ]]; then
  case "$(uname -s)" in
    Darwin) MODE="launchd" ;;
    Linux)
      if command -v systemctl >/dev/null 2>&1 && systemctl --user status >/dev/null 2>&1; then
        MODE="systemd"
      else
        MODE="cron"
      fi
      ;;
    *) MODE="cron" ;;
  esac
fi

CRON_MARKER="# us-recession-indicator-dashboard-weekly"
SYSTEMD_DIR="${HOME}/.config/systemd/user"
SERVICE_NAME="us-recession-indicator-dashboard"
LAUNCHD_LABEL="com.local.us-recession-indicator-dashboard"
LAUNCHD_PLIST="${HOME}/Library/LaunchAgents/${LAUNCHD_LABEL}.plist"

install_cron() {
  local line="0 0 * * 1 ${RUNNER}${FLAGS} ${CRON_MARKER}"
  if [[ "${UNINSTALL}" == "true" ]]; then
    if [[ "${DRY_RUN}" == "true" ]]; then
      echo "[dry-run] Would remove crontab line matching ${CRON_MARKER}"
      return
    fi
    (crontab -l 2>/dev/null | grep -v "${CRON_MARKER}" || true) | crontab -
    echo "Removed cron job."
    return
  fi
  if [[ "${DRY_RUN}" == "true" ]]; then
    echo "[dry-run] Would install crontab entry: ${line}"
    return
  fi
  (crontab -l 2>/dev/null | grep -v "${CRON_MARKER}" || true; echo "${line}") | crontab -
  echo "Installed cron job: ${line}"
}

install_systemd() {
  local svc="${SYSTEMD_DIR}/${SERVICE_NAME}.service"
  local tmr="${SYSTEMD_DIR}/${SERVICE_NAME}.timer"
  if [[ "${UNINSTALL}" == "true" ]]; then
    if [[ "${DRY_RUN}" == "true" ]]; then
      echo "[dry-run] Would disable and remove ${svc} and ${tmr}"
      return
    fi
    systemctl --user disable --now "${SERVICE_NAME}.timer" 2>/dev/null || true
    rm -f "${svc}" "${tmr}"
    systemctl --user daemon-reload
    echo "Removed systemd user timer and service."
    return
  fi
  local svc_content="[Unit]
Description=US Recession Indicator Monitor Weekly Refresh
After=network-online.target

[Service]
Type=oneshot
WorkingDirectory=${REPO_DIR}
ExecStart=${RUNNER}${FLAGS}
"
  local tmr_content="[Unit]
Description=Run US Recession Indicator Monitor every Monday 00:00 UTC (08:00 HKT)

[Timer]
OnCalendar=Mon *-*-* 00:00:00 UTC
Persistent=true

[Install]
WantedBy=timers.target
"
  if [[ "${DRY_RUN}" == "true" ]]; then
    echo "[dry-run] Would write ${svc} and ${tmr}"
    return
  fi
  mkdir -p "${SYSTEMD_DIR}"
  printf "%s" "${svc_content}" > "${svc}"
  printf "%s" "${tmr_content}" > "${tmr}"
  systemctl --user daemon-reload
  systemctl --user enable --now "${SERVICE_NAME}.timer"
  echo "Installed systemd timer: ${tmr}"
}

install_launchd() {
  if [[ "${UNINSTALL}" == "true" ]]; then
    if [[ "${DRY_RUN}" == "true" ]]; then
      echo "[dry-run] Would unload and remove ${LAUNCHD_PLIST}"
      return
    fi
    launchctl unload "${LAUNCHD_PLIST}" 2>/dev/null || true
    rm -f "${LAUNCHD_PLIST}"
    echo "Removed launchd agent."
    return
  fi
  local plist="<?xml version=\"1.0\" encoding=\"UTF-8\"?>
<!DOCTYPE plist PUBLIC \"-//Apple//DTD PLIST 1.0//EN\" \"http://www.apple.com/DTDs/PropertyList-1.0.dtd\">
<plist version=\"1.0\">
<dict>
  <key>Label</key><string>${LAUNCHD_LABEL}</string>
  <key>ProgramArguments</key>
  <array>
    <string>/usr/bin/env</string>
    <string>bash</string>
    <string>-lc</string>
    <string>${RUNNER}${FLAGS}</string>
  </array>
  <key>StartCalendarInterval</key>
  <dict>
    <key>Weekday</key><integer>1</integer>
    <key>Hour</key><integer>8</integer>
    <key>Minute</key><integer>0</integer>
  </dict>
</dict>
</plist>
"
  if [[ "${DRY_RUN}" == "true" ]]; then
    echo "[dry-run] Would write ${LAUNCHD_PLIST}"
    return
  fi
  mkdir -p "$(dirname "${LAUNCHD_PLIST}")"
  printf "%s" "${plist}" > "${LAUNCHD_PLIST}"
  launchctl load -w "${LAUNCHD_PLIST}"
  echo "Installed launchd agent: ${LAUNCHD_PLIST}"
}

case "${MODE}" in
  cron) install_cron ;;
  systemd) install_systemd ;;
  launchd) install_launchd ;;
esac
