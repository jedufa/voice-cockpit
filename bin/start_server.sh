#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
HOST="${VOICE_COCKPIT_HOST:-127.0.0.1}"
PORT="${VOICE_COCKPIT_PORT:-8820}"

export PATH="${HOME}/bin:${HOME}/.local/bin:/usr/local/bin:/usr/bin:/bin:${PATH:-}"

cd "${REPO_ROOT}"
exec "${REPO_ROOT}/.venv/bin/python" -m uvicorn server.app:create_app --factory --host "${HOST}" --port "${PORT}" "$@"
