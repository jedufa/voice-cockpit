"""OTA APK manifest, SHA-256 caching, and on-demand rebuild runner."""

from __future__ import annotations

import hashlib
import subprocess
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .config import REPO_ROOT, Settings


def _utc_now() -> str:
  return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


class ApkOtaManager:
  """Manages voice-cockpit-release.apk manifest & background rebuilds."""

  def __init__(self, settings: Settings) -> None:
    self.settings = settings
    self._lock = threading.Lock()
    self._cache_key: tuple[int, int] = (0, 0)
    self._cache_sha: str = ""
    self.running = False
    self.status = "idle"
    self.output = ""
    self.error = ""
    self.started_at = ""
    self.finished_at = ""

  def _sha256_cached(self, path: Path, mtime_ns: int, size: int) -> str:
    with self._lock:
      if self._cache_key == (mtime_ns, size) and self._cache_sha:
        return self._cache_sha
    digest = hashlib.sha256()
    with path.open("rb") as fh:
      for chunk in iter(lambda: fh.read(1024 * 1024), b""):
        digest.update(chunk)
    sha = digest.hexdigest()
    with self._lock:
      self._cache_key = (mtime_ns, size)
      self._cache_sha = sha
    return sha

  def build_snapshot(self) -> dict[str, Any]:
    with self._lock:
      return {
        "running": self.running,
        "status": self.status,
        "output": self.output[-40_000:],
        "error": self.error,
        "started_at": self.started_at,
        "finished_at": self.finished_at,
      }

  def manifest(self) -> dict[str, Any]:
    apk = self.settings.apk_path
    build_id = ""
    if self.settings.apk_build_id_path.is_file():
      build_id = self.settings.apk_build_id_path.read_text(encoding="utf-8").strip()
    if not apk.is_file():
      return {
        "available": False,
        "apk_name": apk.name,
        "build_id": build_id,
        "build": self.build_snapshot(),
      }
    st = apk.stat()
    sha = self._sha256_cached(apk, st.st_mtime_ns, st.st_size)
    built_at = datetime.fromtimestamp(st.st_mtime, tz=timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")
    return {
      "available": True,
      "apk_name": apk.name,
      "size_bytes": st.st_size,
      "sha256": sha,
      "built_at": built_at,
      "build_id": build_id,
      "download_url": "/apk",
      "build": self.build_snapshot(),
    }

  def start_build(self) -> dict[str, Any]:
    script = REPO_ROOT / "bin" / "build_apk.sh"
    if not script.is_file():
      return {**self.build_snapshot(), "status": "failed", "error": f"Missing {script}"}
    with self._lock:
      if self.running:
        return self.build_snapshot()
      self.running = True
      self.status = "running"
      self.output = ""
      self.error = ""
      self.started_at = _utc_now()
      self.finished_at = ""

    def worker() -> None:
      try:
        proc = subprocess.Popen(
          [str(script)],
          cwd=str(REPO_ROOT),
          stdin=subprocess.DEVNULL,
          stdout=subprocess.PIPE,
          stderr=subprocess.STDOUT,
          text=True,
          bufsize=1,
        )
        assert proc.stdout is not None
        for line in proc.stdout:
          with self._lock:
            self.output = (self.output + line)[-60_000:]
        rc = proc.wait()
        with self._lock:
          self.running = False
          self.status = "succeeded" if rc == 0 else "failed"
          self.error = "" if rc == 0 else f"build exited with {rc}"
          self.finished_at = _utc_now()
      except Exception as exc:
        with self._lock:
          self.running = False
          self.status = "failed"
          self.error = str(exc)
          self.finished_at = _utc_now()

    threading.Thread(target=worker, name="voice-cockpit-apk-build", daemon=True).start()
    return self.build_snapshot()
