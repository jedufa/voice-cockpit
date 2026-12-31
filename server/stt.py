"""CPU streaming speech-to-text via sherpa-onnx with graceful stub fallback."""

from __future__ import annotations

import logging
import re
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

import numpy as np

log = logging.getLogger(__name__)

SAMPLE_RATE = 16000
CLOSING_PHRASES = ("send it", "that's it", "submit it")
CANCEL_PHRASES = ("cancel it", "cancel that", "scrap that", "never mind", "cancel")
DISCARD_KEYWORDS = frozenset({"cancel", "delete_it"})
PLAYBACK_STOP_PHRASES = frozenset({"stop", "pause", "stop now", "stop please", "pause please", "please stop", "please pause"})


def is_playback_stop(text: str) -> bool:
  return " ".join(text.lower().split()).strip(".,!? ") in PLAYBACK_STOP_PHRASES


@dataclass
class SttResult:
  text: str
  keyword: str = ""  # "", "send_it", "cancel", or "delete_it"
  duration_ms: float = 0.0
  engine: str = "stub"
  raw_streaming_text: str = ""
  second_pass_ms: float = 0.0


class SttStreamSession(Protocol):
  def accept_pcm16(self, pcm_bytes: bytes) -> None: ...
  def get_partial(self) -> str: ...
  def detect_control_keyword(self) -> str: ...
  def finalize(self) -> SttResult: ...


def strip_trailing_control_phrase(text: str) -> tuple[str, str]:
  """Check for trailing send/cancel phrase and return (cleaned_text, keyword)."""
  raw = " ".join(str(text or "").strip().split())
  if not raw:
    return "", ""
  lower = raw.lower().rstrip(".,!? ")
  if lower == "delete it" or lower.endswith(" delete it"):
    return "", "delete_it"
  for phrase in CANCEL_PHRASES:
    if lower == phrase or lower.endswith(" " + phrase):
      if lower == phrase:
        return "", "cancel"
      idx = raw.lower().rfind(phrase)
      return raw[:idx].strip(" ,.-"), "cancel"
  for phrase in CLOSING_PHRASES:
    if lower == phrase or lower.endswith(" " + phrase):
      if lower == phrase:
        return "", "send_it"
      idx = raw.lower().rfind(phrase)
      return raw[:idx].strip(" ,.-"), "send_it"
  return raw, ""


class StubSttSession:
  """Fallback session when sherpa-onnx model files are unavailable."""

  def __init__(self, preset_text: str = "") -> None:
    self._started = time.monotonic()
    self._bytes = 0
    self._preset_text = preset_text

  def accept_pcm16(self, pcm_bytes: bytes) -> None:
    self._bytes += len(pcm_bytes)

  def get_partial(self) -> str:
    return self._preset_text

  def detect_control_keyword(self) -> str:
    _, kw = strip_trailing_control_phrase(self._preset_text)
    return kw

  def finalize(self) -> SttResult:
    cleaned, kw = strip_trailing_control_phrase(self._preset_text)
    return SttResult(
      text=cleaned,
      keyword=kw,
      duration_ms=(time.monotonic() - self._started) * 1000.0,
      engine="stub",
    )


class SherpaSttSession:
  """Streaming sherpa-onnx online transducer session with optional offline Parakeet second pass."""

  def __init__(
    self,
    recognizer: object,
    sample_rate: int = SAMPLE_RATE,
    second_pass: "OfflineParakeetEngine | None" = None,
  ) -> None:
    self._recognizer = recognizer
    self._stream = recognizer.create_stream()  # type: ignore[attr-defined]
    self._sample_rate = sample_rate
    self._second_pass = second_pass
    self._lock = threading.Lock()
    self._last_text = ""
    self._samples_received = 0
    self._last_text_change = 0
    self._last_delete_check = ""
    self._pcm_buf = bytearray()

  def accept_pcm16(self, pcm_bytes: bytes) -> None:
    if not pcm_bytes:
      return
    even_len = len(pcm_bytes) - (len(pcm_bytes) % 2)
    if even_len <= 0:
      return
    chunk = pcm_bytes[:even_len]
    samples = np.frombuffer(chunk, dtype=np.int16).astype(np.float32) / 32768.0
    with self._lock:
      self._samples_received += len(samples)
      if self._second_pass is not None:
        self._pcm_buf.extend(chunk)
      self._stream.accept_waveform(self._sample_rate, samples)
      while self._recognizer.is_ready(self._stream):  # type: ignore[attr-defined]
        self._recognizer.decode_stream(self._stream)  # type: ignore[attr-defined]
      text = self._recognizer.get_result(self._stream).strip()  # type: ignore[attr-defined]
      if text != self._last_text:
        self._last_text = text
        self._last_text_change = self._samples_received

  def get_partial(self) -> str:
    with self._lock:
      return _normalize_transcript(self._last_text)

  def detect_control_keyword(self) -> str:
    with self._lock:
      text = self._last_text
      _, kw = strip_trailing_control_phrase(text)
      if kw in {"cancel", "send_it", "delete_it"}:
        # Require the phrase to settle at an endpoint so partial utterances like
        # "Cancel the worker" or "Send it to my email" never fire mid-sentence.
        if self._samples_received - self._last_text_change < self._sample_rate * 0.4:
          return ""
        if not self._recognizer.is_endpoint(self._stream):  # type: ignore[attr-defined]
          return ""
        return kw
      if text.lower().rstrip(".,!? ").split()[-1:] != ["it"]:
        return ""
      # Require the phrase to settle, including when a long capture trips
      # Zipformer's duration-based endpoint.
      if self._samples_received - self._last_text_change < self._sample_rate * 0.4:
        return ""
      if not self._recognizer.is_endpoint(self._stream):  # type: ignore[attr-defined]
        return ""
      if self._second_pass is None or not self._second_pass.ready or text == self._last_delete_check:
        return ""
      self._last_delete_check = text
      # Zipformer can hear "delete it" as "to lead it". Confirm ambiguous
      # endings using only the tail, even when the draft is several minutes.
      tail = bytes(self._pcm_buf[-4 * self._sample_rate * 2 :])
    verified = self._second_pass.transcribe_pcm16(tail, self._sample_rate)
    _, kw = strip_trailing_control_phrase(verified)
    return "delete_it" if kw == "delete_it" else ""

  def take_endpoint_text(self) -> str | None:
    with self._lock:
      if not self._recognizer.is_endpoint(self._stream):  # type: ignore[attr-defined]
        return None
      text = self._last_text
      self._recognizer.reset(self._stream)  # type: ignore[attr-defined]
      self._last_text = ""
      return text

  def finalize(self) -> SttResult:
    t0 = time.monotonic()
    tail_pad = np.zeros(int(self._sample_rate * 0.4), dtype=np.float32)
    with self._lock:
      self._stream.accept_waveform(self._sample_rate, tail_pad)
      self._stream.input_finished()
      while self._recognizer.is_ready(self._stream):  # type: ignore[attr-defined]
        self._recognizer.decode_stream(self._stream)  # type: ignore[attr-defined]
      raw = self._recognizer.get_result(self._stream).strip()  # type: ignore[attr-defined]
      pcm_copy = bytes(self._pcm_buf)
    stream_norm = _normalize_transcript(raw)
    cleaned, kw = strip_trailing_control_phrase(stream_norm)
    first_pass_ms = (time.monotonic() - t0) * 1000.0

    # Two-pass hybrid: re-transcribe full clip with Parakeet-TDT 0.6B v2 int8 (CPU) for high accuracy + punctuation.
    if (
      self._second_pass is not None
      and self._second_pass.ready
      and kw not in DISCARD_KEYWORDS
      and len(pcm_copy) >= self._sample_rate // 2  # >= ~250ms audio
    ):
      t1 = time.monotonic()
      p2_text = self._second_pass.transcribe_pcm16(pcm_copy, self._sample_rate)
      p2_ms = (time.monotonic() - t1) * 1000.0
      if p2_text:
        p2_cleaned, p2_kw = strip_trailing_control_phrase(p2_text)
        return SttResult(
          text=p2_cleaned if p2_kw in DISCARD_KEYWORDS else p2_cleaned or cleaned,
          keyword=p2_kw or kw,
          duration_ms=first_pass_ms + p2_ms,
          engine="zipformer+parakeet",
          raw_streaming_text=cleaned,
          second_pass_ms=p2_ms,
        )

    return SttResult(
      text=cleaned,
      keyword=kw,
      duration_ms=first_pass_ms,
      engine="sherpa-onnx",
      raw_streaming_text=cleaned,
    )


def _normalize_transcript(raw: str) -> str:
  text = " ".join(str(raw or "").strip().split())
  if not text:
    return ""
  # Zipformer models emit ALL CAPS; normalize gently for readability & regex routers.
  if text.isupper() and len(text) > 2:
    text = text.lower()
    text = re.sub(r"\bi\b", "I", text)
    text = text[0].upper() + text[1:]
  return text


def _find_model_file(model_dir: Path, pattern: str, prefer_int8: bool = True) -> Path | None:
  matches = sorted(model_dir.glob(pattern))
  if not matches:
    return None
  if prefer_int8:
    int8 = [m for m in matches if "int8" in m.name]
    if int8:
      return int8[0]
  return matches[0]


class OfflineParakeetEngine:
  """Second-pass offline NVIDIA Parakeet-TDT 0.6B v2 (int8, CPU) recognizer via sherpa-onnx."""

  def __init__(self, *, model_dir: Path, num_threads: int = 4) -> None:
    self.model_dir = Path(model_dir)
    self.num_threads = num_threads
    self._lock = threading.Lock()
    self._recognizer: object | None = None
    self._ready = False
    self._error = ""
    self._load()

  @property
  def ready(self) -> bool:
    return self._ready

  @property
  def error(self) -> str:
    return self._error

  def _load(self) -> None:
    if not self.model_dir.is_dir():
      self._ready = False
      self._error = f"Parakeet model dir missing: {self.model_dir}"
      return
    tokens = self.model_dir / "tokens.txt"
    encoder = _find_model_file(self.model_dir, "encoder*.onnx")
    decoder = _find_model_file(self.model_dir, "decoder*.onnx")
    joiner = _find_model_file(self.model_dir, "joiner*.onnx")
    if not (tokens.is_file() and encoder and decoder and joiner):
      self._ready = False
      self._error = f"Incomplete Parakeet model files in {self.model_dir}"
      return
    try:
      import sherpa_onnx  # type: ignore[import-not-found]

      recognizer = sherpa_onnx.OfflineRecognizer.from_transducer(
        encoder=str(encoder),
        decoder=str(decoder),
        joiner=str(joiner),
        tokens=str(tokens),
        num_threads=self.num_threads,
        sample_rate=SAMPLE_RATE,
        feature_dim=80,
        decoding_method="greedy_search",
        model_type="nemo_transducer",
        provider="cpu",
      )
      with self._lock:
        self._recognizer = recognizer
        self._ready = True
        self._error = ""
      log.info("Loaded Parakeet-TDT second-pass STT from %s", self.model_dir)
    except Exception as exc:
      self._ready = False
      self._error = str(exc)
      log.warning("Parakeet second-pass load failed (%s); continuing with Zipformer only", exc)

  def transcribe_pcm16(self, pcm_bytes: bytes, sample_rate: int = SAMPLE_RATE) -> str:
    with self._lock:
      rec = self._recognizer
    if rec is None or not pcm_bytes:
      return ""
    even_len = len(pcm_bytes) - (len(pcm_bytes) % 2)
    if even_len <= 0:
      return ""
    samples = np.frombuffer(pcm_bytes[:even_len], dtype=np.int16).astype(np.float32) / 32768.0
    try:
      stream = rec.create_stream()  # type: ignore[attr-defined]
      stream.accept_waveform(sample_rate, samples)
      rec.decode_stream(stream)  # type: ignore[attr-defined]
      return " ".join(str(stream.result.text or "").strip().split())
    except Exception as exc:
      log.warning("Parakeet decode failed: %s", exc)
      return ""


class StreamingSttEngine:
  """Manages CPU sherpa-onnx streaming Zipformer + optional Parakeet-TDT second-pass recognizer."""

  def __init__(
    self,
    *,
    model_dir: Path,
    num_threads: int = 4,
    hotwords_path: Path | None = None,
    second_pass_dir: Path | None = None,
  ) -> None:
    self.model_dir = Path(model_dir)
    self.num_threads = num_threads
    self.hotwords_path = hotwords_path
    self.second_pass: OfflineParakeetEngine | None = (
      OfflineParakeetEngine(model_dir=second_pass_dir, num_threads=num_threads)
      if second_pass_dir is not None
      else None
    )
    self._lock = threading.Lock()
    self._recognizer: object | None = None
    self._ready = False
    self._error = ""
    self._load()

  @property
  def ready(self) -> bool:
    return self._ready

  @property
  def second_pass_ready(self) -> bool:
    return bool(self.second_pass is not None and self.second_pass.ready)

  @property
  def error(self) -> str:
    return self._error

  @property
  def engine_name(self) -> str:
    if not self._ready:
      return "stub"
    return "zipformer+parakeet" if self.second_pass_ready else "sherpa-onnx"

  def _load(self) -> None:
    if not self.model_dir.is_dir():
      self._ready = False
      self._error = f"STT model directory missing: {self.model_dir}"
      return
    tokens = self.model_dir / "tokens.txt"
    encoder = _find_model_file(self.model_dir, "encoder*.onnx")
    decoder = _find_model_file(self.model_dir, "decoder*.onnx")
    joiner = _find_model_file(self.model_dir, "joiner*.onnx")
    if not (tokens.is_file() and encoder and decoder and joiner):
      self._ready = False
      self._error = f"Incomplete sherpa-onnx model files in {self.model_dir}"
      return

    try:
      import sherpa_onnx  # type: ignore[import-not-found]

      kwargs: dict[str, object] = {
        "tokens": str(tokens),
        "encoder": str(encoder),
        "decoder": str(decoder),
        "joiner": str(joiner),
        "num_threads": self.num_threads,
        "sample_rate": SAMPLE_RATE,
        "feature_dim": 80,
        "provider": "cpu",
        "enable_endpoint_detection": True,
        "rule1_min_trailing_silence": 2.4,
        "rule2_min_trailing_silence": 0.55,
        "rule3_min_utterance_length": 20.0,
      }
      if self.hotwords_path and self.hotwords_path.is_file() and self.hotwords_path.stat().st_size > 0:
        bpe_vocab = self.model_dir / "bpe.vocab"
        if bpe_vocab.is_file():
          kwargs["decoding_method"] = "modified_beam_search"
          kwargs["modeling_unit"] = "bpe"
          kwargs["bpe_vocab"] = str(bpe_vocab)
          kwargs["hotwords_file"] = str(self.hotwords_path)
          kwargs["hotwords_score"] = 1.5
      try:
        recognizer = sherpa_onnx.OnlineRecognizer.from_transducer(**kwargs)
      except Exception:
        # Retry cleanly without hotwords if model lacks BPE hotword metadata.
        kwargs.pop("hotwords_file", None)
        kwargs.pop("hotwords_score", None)
        kwargs.pop("modeling_unit", None)
        kwargs.pop("bpe_vocab", None)
        kwargs["decoding_method"] = "greedy_search"
        recognizer = sherpa_onnx.OnlineRecognizer.from_transducer(**kwargs)

      with self._lock:
        self._recognizer = recognizer
        self._ready = True
        self._error = ""
      log.info("Loaded sherpa-onnx streaming STT from %s", self.model_dir)
    except Exception as exc:
      self._ready = False
      self._error = str(exc)
      log.warning("STT load failed (%s); falling back to stub engine", exc)

  def reload_hotwords(self, hotwords_path: Path | None) -> None:
    self.hotwords_path = hotwords_path
    self._load()

  def create_session(self) -> SttStreamSession:
    with self._lock:
      rec = self._recognizer
    if rec is None:
      return StubSttSession()
    return SherpaSttSession(rec, second_pass=self.second_pass)

  def create_playback_session(self) -> SherpaSttSession | None:
    with self._lock:
      rec = self._recognizer
    return SherpaSttSession(rec) if rec is not None else None

  def transcribe_pcm16(self, pcm_bytes: bytes) -> SttResult:
    session = self.create_session()
    chunk_size = SAMPLE_RATE * 2 // 5  # 200ms chunks
    for i in range(0, len(pcm_bytes), chunk_size):
      session.accept_pcm16(pcm_bytes[i : i + chunk_size])
    return session.finalize()

  def transcribe_wav_bytes(self, wav_bytes: bytes) -> SttResult:
    import io
    import wave

    with wave.open(io.BytesIO(wav_bytes), "rb") as wf:
      sr = wf.getframerate()
      nch = wf.getnchannels()
      sampwidth = wf.getsampwidth()
      raw = wf.readframes(wf.getnframes())
    if sampwidth != 2:
      raise ValueError(f"Unsupported WAV sample width: {sampwidth} bytes (expected 16-bit PCM)")
    samples = np.frombuffer(raw, dtype=np.int16)
    if nch > 1:
      samples = samples.reshape(-1, nch).mean(axis=1).astype(np.int16)
    if sr != SAMPLE_RATE and len(samples) > 0:
      # Linear resample to 16 kHz.
      target_len = max(1, int(len(samples) * SAMPLE_RATE / sr))
      x_old = np.linspace(0.0, 1.0, len(samples), endpoint=False)
      x_new = np.linspace(0.0, 1.0, target_len, endpoint=False)
      samples = np.interp(x_new, x_old, samples.astype(np.float32)).astype(np.int16)
    return self.transcribe_pcm16(samples.tobytes())
