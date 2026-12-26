#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
FLUTTER_DIR="${REPO_ROOT}/flutter_app"
OUT_DIR="${REPO_ROOT}/runtime/artifacts"

export PATH="${HOME}/.local/bin:/usr/local/bin:/usr/bin:/bin:${PATH:-}"
if [[ -z "${JAVA_HOME:-}" ]]; then
  for candidate in "${HOME}/.tooling/jdk-17" "/usr/lib/jvm/java-17-openjdk-amd64"; do
    if [[ -x "${candidate}/bin/java" ]]; then
      export JAVA_HOME="${candidate}"
      export PATH="${JAVA_HOME}/bin:${PATH}"
      break
    fi
  done
fi
if [[ -z "${ANDROID_HOME:-}" && -d "${HOME}/.tooling/android-sdk" ]]; then
  export ANDROID_HOME="${HOME}/.tooling/android-sdk"
  export ANDROID_SDK_ROOT="${ANDROID_HOME}"
  export PATH="${ANDROID_HOME}/platform-tools:${ANDROID_HOME}/cmdline-tools/latest/bin:${PATH}"
fi

SERVER_URL="${VOICE_COCKPIT_SERVER_URL:-}"
if [[ -z "${SERVER_URL}" ]]; then
  LAN_IP="$(hostname -I 2>/dev/null | awk '{print $1}' || true)"
  SERVER_URL="http://${LAN_IP:-localhost}:${VOICE_COCKPIT_PORT:-8820}"
fi

BUILD_ID="$(date -u +%Y%m%dT%H%M%SZ)-$(git -C "${REPO_ROOT}" rev-parse --short HEAD 2>/dev/null || echo dev)"

cd "${FLUTTER_DIR}"
flutter pub get
flutter analyze
flutter test
flutter build apk --release \
  --dart-define="VOICE_COCKPIT_SERVER_URL=${SERVER_URL}" \
  --dart-define="VOICE_COCKPIT_BUILD_ID=${BUILD_ID}"

mkdir -p "${OUT_DIR}"
APK_SRC="${FLUTTER_DIR}/build/app/outputs/flutter-apk/app-release.apk"
APK_DST="${OUT_DIR}/voice-cockpit-release.apk"
cp "${APK_SRC}" "${APK_DST}.tmp.$$"
mv -f "${APK_DST}.tmp.$$" "${APK_DST}"

printf '%s\n' "${BUILD_ID}" > "${OUT_DIR}/voice-cockpit-build-id.txt.tmp.$$"
mv -f "${OUT_DIR}/voice-cockpit-build-id.txt.tmp.$$" "${OUT_DIR}/voice-cockpit-build-id.txt"

echo "[ok] Built APK: ${APK_DST}"
echo "[info] Build ID: ${BUILD_ID}"
echo "[info] Default server URL: ${SERVER_URL}"
echo "[info] Size: $(stat -c %s "${APK_DST}") bytes"
