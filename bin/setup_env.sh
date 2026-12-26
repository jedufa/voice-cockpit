#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${REPO_ROOT}"

UV_BIN="${UV_BIN:-$(command -v uv || echo "${HOME}/bin/uv")}"
if [[ ! -x "${UV_BIN}" ]]; then
  echo "[error] uv not found at ${UV_BIN}" >&2
  exit 1
fi

if [[ ! -d "${REPO_ROOT}/.venv" ]]; then
  echo "[setup] Creating Python 3.12 virtualenv..."
  "${UV_BIN}" venv --python 3.12 "${REPO_ROOT}/.venv"
fi

echo "[setup] Installing Python dependencies..."
"${UV_BIN}" pip install --python "${REPO_ROOT}/.venv/bin/python" -e ".[dev]"

MODELS_DIR="${REPO_ROOT}/runtime/models"
mkdir -p "${MODELS_DIR}/stt" "${MODELS_DIR}/tts"

# Download sherpa-onnx streaming English Zipformer int8 model (idempotent, non-fatal).
STT_NAME="sherpa-onnx-streaming-zipformer-en-2023-06-26"
STT_DIR="${MODELS_DIR}/stt/${STT_NAME}"
if [[ ! -d "${STT_DIR}" ]]; then
  echo "[setup] Downloading sherpa-onnx streaming English Zipformer model..."
  TMP_TAR="${MODELS_DIR}/stt/${STT_NAME}.tar.bz2"
  STT_URL="https://github.com/k2-fsa/sherpa-onnx/releases/download/asr-models/${STT_NAME}.tar.bz2"
  if curl -fL --retry 2 --connect-timeout 15 --max-time 300 -o "${TMP_TAR}" "${STT_URL}"; then
    tar -xjf "${TMP_TAR}" -C "${MODELS_DIR}/stt"
    rm -f "${TMP_TAR}"
    echo "[ok] Installed STT model at ${STT_DIR}"
  else
    rm -f "${TMP_TAR}"
    echo "[warn] Could not download STT model from ${STT_URL}; server will start with StubSttEngine." >&2
  fi
else
  echo "[ok] STT model already present at ${STT_DIR}"
fi

# Download sherpa-onnx Parakeet-TDT 0.6B v2 int8 second-pass model (idempotent, non-fatal).
P2_NAME="sherpa-onnx-nemo-parakeet-tdt-0.6b-v2-int8"
P2_DIR="${MODELS_DIR}/stt/${P2_NAME}"
if [[ ! -d "${P2_DIR}" ]]; then
  echo "[setup] Downloading Parakeet-TDT 0.6B v2 int8 second-pass model..."
  TMP_P2="${MODELS_DIR}/stt/${P2_NAME}.tar.bz2"
  P2_URL="https://github.com/k2-fsa/sherpa-onnx/releases/download/asr-models/${P2_NAME}.tar.bz2"
  if curl -fL --retry 2 --connect-timeout 15 --max-time 600 -o "${TMP_P2}" "${P2_URL}"; then
    tar -xjf "${TMP_P2}" -C "${MODELS_DIR}/stt"
    rm -f "${TMP_P2}"
    echo "[ok] Installed Parakeet second-pass model at ${P2_DIR}"
  else
    rm -f "${TMP_P2}"
    echo "[warn] Could not download Parakeet model from ${P2_URL}; continuing with streaming Zipformer only." >&2
  fi
else
  echo "[ok] Parakeet second-pass model already present at ${P2_DIR}"
fi

# Download Piper TTS English voice (idempotent, non-fatal).
TTS_BASE="en_US-lessac-medium"
TTS_ONNX="${MODELS_DIR}/tts/${TTS_BASE}.onnx"
TTS_JSON="${MODELS_DIR}/tts/${TTS_BASE}.onnx.json"
PIPER_BASE_URL="https://huggingface.co/rhasspy/piper-voices/resolve/v1.0.0/en/en_US/lessac/medium"
if [[ ! -f "${TTS_ONNX}" || ! -f "${TTS_JSON}" ]]; then
  echo "[setup] Downloading Piper TTS voice (${TTS_BASE})..."
  if curl -fL --retry 2 --connect-timeout 15 --max-time 300 -o "${TTS_ONNX}.tmp" "${PIPER_BASE_URL}/${TTS_BASE}.onnx" \
     && curl -fL --retry 2 --connect-timeout 15 --max-time 60 -o "${TTS_JSON}.tmp" "${PIPER_BASE_URL}/${TTS_BASE}.onnx.json"; then
    mv -f "${TTS_ONNX}.tmp" "${TTS_ONNX}"
    mv -f "${TTS_JSON}.tmp" "${TTS_JSON}"
    echo "[ok] Installed TTS voice at ${TTS_ONNX}"
  else
    rm -f "${TTS_ONNX}.tmp" "${TTS_JSON}.tmp"
    echo "[warn] Could not download Piper voice from ${PIPER_BASE_URL}; server will start with fallback TTS." >&2
  fi
else
  echo "[ok] TTS voice already present at ${TTS_ONNX}"
fi

echo "[setup] Verifying imports..."
"${REPO_ROOT}/.venv/bin/python" -c "import fastapi, uvicorn, websockets, httpx, numpy, sherpa_onnx, piper; print('ok')"
