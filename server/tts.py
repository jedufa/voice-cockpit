"""CPU streaming text-to-speech via Piper ONNX with graceful fallback synthesizer."""

from __future__ import annotations

import logging
import math
import re
import tempfile
import threading
import wave
from pathlib import Path
from typing import Iterator

import numpy as np

log = logging.getLogger(__name__)

SENTENCE_SPLIT_RE = re.compile(r"(?<=[.!?])\s+|\n+")
CODE_BLOCK_RE = re.compile(r"```[\s\S]*?```")
URL_RE = re.compile(r"https?://\S+")


def clean_text_for_speech(text: str) -> str:
  s = str(text or "").replace("\u0000", " ")
  s = CODE_BLOCK_RE.sub(" code block omitted ", s)
  s = URL_RE.sub("", s)
  s = re.sub(r"`([^`]*)`", r"\1", s)
  s = re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", s)
  s = re.sub(r"[*_~>#|]+", " ", s)
  return re.sub(r"\s+", " ", s).strip()


def split_sentences(text: str) -> list[str]:
  cleaned = clean_text_for_speech(text)
  if not cleaned:
    return []
  parts = [p.strip() for p in SENTENCE_SPLIT_RE.split(cleaned) if p.strip()]
  if not parts:
    return [cleaned]
  # Merge ultra-short fragments so prosody stays natural.
  merged: list[str] = []
  for p in parts:
    if merged and len(merged[-1]) < 24:
      merged[-1] = f"{merged[-1]} {p}"
    else:
      merged.append(p)
  return merged


def _fallback_tone_pcm16(duration_ms: int = 180, sample_rate: int = 22050) -> bytes:
  n = max(1, int(sample_rate * duration_ms / 1000.0))
  t = np.arange(n, dtype=np.float32) / float(sample_rate)
  window = np.hanning(n).astype(np.float32)
  wave_f = 0.18 * window * np.sin(2.0 * math.pi * 440.0 * t)
  return (wave_f * 32767.0).astype(np.int16).tobytes()


class StreamingTtsEngine:
  """Sentence-streaming CPU Piper TTS engine with disk WAV caching."""

  def __init__(self, *, onnx_path: Path, config_path: Path | None = None) -> None:
    self.onnx_path = Path(onnx_path)
    self.config_path = Path(config_path) if config_path else Path(f"{onnx_path}.json")
    self._lock = threading.Lock()
    self._voice: object | None = None
    self._sample_rate = 22050
    self._ready = False
    self._error = ""
    self._load()

  @property
  def ready(self) -> bool:
    return self._ready

  @property
  def error(self) -> str:
    return self._error

  @property
  def sample_rate(self) -> int:
    return self._sample_rate

  @property
  def engine_name(self) -> str:
    return "piper" if self._ready else "fallback"

  def _load(self) -> None:
    if not self.onnx_path.is_file():
      self._ready = False
      self._error = f"Piper voice missing: {self.onnx_path}"
      return
    try:
      try:
        from piper_tts import PiperVoice  # type: ignore[import-not-found]
      except ImportError:
        from piper import PiperVoice  # type: ignore[import-not-found]

      cfg = str(self.config_path) if self.config_path.is_file() else None
      voice = PiperVoice.load(str(self.onnx_path), config_path=cfg, use_cuda=False)
      sr = int(getattr(getattr(voice, "config", None), "sample_rate", 22050) or 22050)
      with self._lock:
        self._voice = voice
        self._sample_rate = sr
        self._ready = True
        self._error = ""
      log.info("Loaded Piper TTS voice from %s (%d Hz)", self.onnx_path, sr)
    except Exception as exc:
      self._ready = False
      self._error = str(exc)
      log.warning("Piper TTS load failed (%s); using fallback tone synthesizer", exc)

  def _synth_sentence(self, sentence: str) -> bytes:
    with self._lock:
      voice = self._voice
    if voice is None:
      return _fallback_tone_pcm16(duration_ms=min(400, 100 + len(sentence) * 4), sample_rate=self._sample_rate)

    chunks: list[bytes] = []
    # Support both newer piper-tts (synthesize yields AudioChunk) and older (synthesize_stream_raw).
    if hasattr(voice, "synthesize_stream_raw"):
      try:
        for raw in voice.synthesize_stream_raw(sentence):  # type: ignore[attr-defined]
          if isinstance(raw, (bytes, bytearray)):
            chunks.append(bytes(raw))
        if chunks:
          return b"".join(chunks)
      except Exception:
        chunks.clear()

    if hasattr(voice, "synthesize"):
      res = voice.synthesize(sentence)  # type: ignore[attr-defined]
      if res is not None:
        for chunk in res:
          if hasattr(chunk, "audio_int16_bytes"):
            chunks.append(bytes(chunk.audio_int16_bytes))
          elif isinstance(chunk, (bytes, bytearray)):
            chunks.append(bytes(chunk))
    return b"".join(chunks) if chunks else _fallback_tone_pcm16(sample_rate=self._sample_rate)

  def stream_sentences(self, text: str) -> Iterator[tuple[str, bytes, int]]:
    """Yield (sentence_text, pcm16_bytes, sample_rate) sentence-by-sentence."""
    sentences = split_sentences(text)
    if not sentences:
      return
    for sentence in sentences:
      pcm = self._synth_sentence(sentence)
      if pcm:
        yield sentence, pcm, self._sample_rate

  def render_to_wav(self, text: str, out_path: Path) -> Path:
    out_path = Path(out_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    pcm_parts = [pcm for _, pcm, _ in self.stream_sentences(text)]
    all_pcm = b"".join(pcm_parts) if pcm_parts else _fallback_tone_pcm16(sample_rate=self._sample_rate)
    fd, tmp_name = tempfile.mkstemp(dir=out_path.parent, prefix=f".{out_path.stem}.", suffix=".wav.tmp")
    tmp_path = Path(tmp_name)
    try:
      with open(fd, "wb") as fh:
        with wave.open(fh, "wb") as wf:
          wf.setnchannels(1)
          wf.setsampwidth(2)
          wf.setframerate(self._sample_rate)
          wf.writeframes(all_pcm)
      tmp_path.replace(out_path)
    except Exception:
      tmp_path.unlink(missing_ok=True)
      raise
    return out_path
