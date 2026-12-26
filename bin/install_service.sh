#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
UNIT_DIR="${HOME}/.config/systemd/user"
UNIT_PATH="${UNIT_DIR}/voice-cockpit.service"
HOST="${VOICE_COCKPIT_HOST:-127.0.0.1}"
PORT="${VOICE_COCKPIT_PORT:-8820}"

mkdir -p "${UNIT_DIR}"
cat > "${UNIT_PATH}" <<EOF
[Unit]
Description=Voice Cockpit Personal Voice Terminal Server
After=network-online.target

[Service]
Type=simple
WorkingDirectory=${REPO_ROOT}
Environment=VOICE_COCKPIT_HOST=${HOST}
Environment=VOICE_COCKPIT_PORT=${PORT}
Environment=VOICE_ROUTER_PROVIDER=${VOICE_ROUTER_PROVIDER:-agy_helium}
Environment=VOICE_ROUTER_MODEL=${VOICE_ROUTER_MODEL:-gemini-helium-low}
Environment=PATH=${HOME}/bin:${HOME}/.local/bin:/usr/local/bin:/usr/bin:/bin
ExecStart=${REPO_ROOT}/bin/start_server.sh
KillMode=process
TimeoutStopSec=15
Restart=on-failure
RestartSec=3

[Install]
WantedBy=default.target
EOF

systemctl --user daemon-reload
systemctl --user enable --now voice-cockpit.service
systemctl --user --no-pager status voice-cockpit.service
