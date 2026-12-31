"""FastAPI application: WebSocket Voice Gateway, Inbox, Offline Clips, Corrections, Flight Recorder, OTA APK."""

from __future__ import annotations

import asyncio
import base64
import json
import re
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, AsyncIterator

from fastapi import FastAPI, HTTPException, Request, WebSocket
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, Response, StreamingResponse

from . import __version__
from .apk_ota import ApkOtaManager
from .config import Settings, load_settings
from .correction_log import CorrectionLog
from .deeper_ai_config import (
  deeper_ai_config_response,
  get_deeper_ai_config,
  save_deeper_ai_config,
)
from .router import FrontDeskRouter
from .scripts_lane import ScriptContext, ScriptRegistry
from .state import VoiceStateStore
from .stt import DISCARD_KEYWORDS, StreamingSttEngine
from .tts import StreamingTtsEngine
from .voice_ws import VoiceWsHub, _public_inbox_item
from .watchdog import DeterministicWatchdog
from .workers import WorkerManager, find_agy_binary, find_codex_binary, find_codex_wrapper

UPDATE_PAGE_PATH = Path(__file__).resolve().with_name("update_page.html")
CAPTURE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$")


class AppServices:
  """Container for all server subsystems (makes testing & DI clean)."""

  def __init__(
    self,
    settings: Settings,
    *,
    stt: StreamingSttEngine | None = None,
    tts: StreamingTtsEngine | None = None,
    worker_runner: Any = None,
  ) -> None:
    self.settings = settings
    self.settings.ensure_dirs()
    self.started_at = time.time()
    self.store = VoiceStateStore(settings.db_path)
    self.correction_log = CorrectionLog(
      vocab_path=settings.vocab_path,
      rules_path=settings.rules_path,
      history_path=settings.corrections_history_path,
      scan_root=settings.scan_root,
    )
    hotwords_file = settings.state_dir / "hotwords.txt"
    self.correction_log.generate_hotwords_file(hotwords_file)

    self.stt = stt or StreamingSttEngine(
      model_dir=settings.stt_model_dir,
      num_threads=settings.stt_num_threads,
      hotwords_path=hotwords_file,
      second_pass_dir=settings.stt_second_pass_dir,
    )
    self.tts = tts or StreamingTtsEngine(
      onnx_path=settings.tts_onnx_path,
      config_path=settings.tts_config_path,
    )
    self.ota = ApkOtaManager(settings)

    # Wire circular refs cleanly.
    self.hub: VoiceWsHub | None = None
    self.watchdog = DeterministicWatchdog(
      settings=settings,
      store=self.store,
      tts=self.tts,
      on_inbox_ready=self._on_inbox_ready,
      on_alert=self._on_alert,
    )
    self.workers = WorkerManager(
      settings=settings,
      store=self.store,
      custom_runner=worker_runner,
      on_job_event=lambda job, status: self.watchdog.handle_job_finished_sync(job, status),
    )
    self.scripts = ScriptRegistry(
      ScriptContext(
        store=self.store,
        scan_root=settings.scan_root,
        started_at=self.started_at,
        active_workers_count=self.workers.active_count,
      )
    )
    self.router = FrontDeskRouter(
      settings=settings,
      store=self.store,
      correction_log=self.correction_log,
      scripts=self.scripts,
    )
    self.hub = VoiceWsHub(
      settings=settings,
      store=self.store,
      correction_log=self.correction_log,
      stt=self.stt,
      tts=self.tts,
      scripts=self.scripts,
      router=self.router,
      workers=self.workers,
    )

  async def _on_inbox_ready(self, item: dict[str, Any], is_alert: bool) -> None:
    if self.hub is not None:
      await self.hub.handle_inbox_ready(item, is_alert)

  async def _on_alert(self, alert: dict[str, Any]) -> None:
    if self.hub is not None:
      await self.hub.handle_alert(alert)


def create_app(
  settings: Settings | None = None,
  *,
  services: AppServices | None = None,
) -> FastAPI:
  cfg = settings or load_settings()
  svc = services or AppServices(cfg)

  @asynccontextmanager
  async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    svc.store.recover_orphaned_jobs()
    svc.router.warm_start()
    svc.watchdog.start(asyncio.get_running_loop())
    try:
      yield
    finally:
      await svc.watchdog.stop()
      svc.workers.cancel_all()
      svc.router.close()

  app = FastAPI(title="voice-cockpit", version=__version__, lifespan=lifespan)
  app.state.services = svc

  @app.get("/")
  @app.get("/health")
  async def health() -> dict[str, Any]:
    return {
      "ok": True,
      "app": "voice-cockpit",
      "version": __version__,
      "uptime_sec": round(max(0.0, time.time() - svc.started_at), 1),
      "stt_ready": svc.stt.ready,
      "stt_engine": svc.stt.engine_name,
      "stt_second_pass_ready": svc.stt.second_pass_ready,
      "tts_ready": svc.tts.ready,
      "tts_engine": svc.tts.engine_name,
      "tts_sample_rate": svc.tts.sample_rate,
      "router_provider": svc.settings.router_provider,
      "router_model": svc.settings.router_model,
      "router_warm": svc.router.is_warm,
      "agy_available": bool(find_agy_binary()),
      "codex_available": bool(find_codex_binary()),
      "codex_wrapper_available": bool(find_codex_wrapper(svc.settings.codex_worker_wrapper)),
      "connected_clients": svc.hub.connected_count if svc.hub else 0,
      "active_workers": svc.workers.active_count(),
      "pending_inbox": svc.store.count_pending_inbox(),
    }

  @app.get("/settings/deeper-ai")
  async def read_deeper_ai_settings(refresh: bool = False) -> dict[str, Any]:
    config = get_deeper_ai_config(svc.store, svc.settings)
    return await asyncio.to_thread(deeper_ai_config_response, config, force_refresh=refresh)

  @app.put("/settings/deeper-ai")
  async def write_deeper_ai_settings(payload: dict[str, Any]) -> dict[str, Any]:
    try:
      config = save_deeper_ai_config(
        svc.store,
        model_id=str(payload.get("model_id") or ""),
        reasoning_effort=str(payload.get("reasoning_effort") or ""),
      )
    except ValueError as exc:
      raise HTTPException(status_code=422, detail=str(exc)) from exc
    return await asyncio.to_thread(deeper_ai_config_response, config)

  @app.websocket("/ws/voice")
  async def ws_voice(ws: WebSocket) -> None:
    assert svc.hub is not None
    await svc.hub.serve(ws)

  @app.websocket("/ws/playback-controls")
  async def ws_playback_controls(ws: WebSocket) -> None:
    assert svc.hub is not None
    await svc.hub.serve_playback_controls(ws)

  # --- Inbox endpoints (with HTTP Range audio streaming) ---

  @app.get("/inbox")
  async def list_inbox(include_archived: bool = False, limit: int = 50) -> dict[str, Any]:
    items = svc.store.list_inbox_items(include_archived=include_archived, limit=max(1, min(200, limit)))
    return {
      "items": [_public_inbox_item(i) for i in items],
      "pending_count": svc.store.count_pending_inbox(),
    }

  @app.post("/inbox/{item_id}/archive")
  async def archive_inbox(item_id: int) -> dict[str, Any]:
    updated = svc.store.update_inbox_status(item_id, "archived")
    if updated is None:
      raise HTTPException(status_code=404, detail="inbox item not found")
    return {"ok": True, "item": _public_inbox_item(updated)}

  @app.get("/inbox/{item_id}/audio")
  async def get_inbox_audio(item_id: int, request: Request) -> Response:
    item = svc.store.get_inbox_item(item_id)
    if item is None:
      raise HTTPException(status_code=404, detail="inbox item not found")
    audio_path = Path(str(item.get("audio_path") or ""))
    if not audio_path.is_file():
      # Render lazily if missing.
      audio_path = svc.settings.audio_cache_dir / f"inbox_{item_id}.wav"
      await asyncio.to_thread(svc.tts.render_to_wav, str(item["briefing_text"]), audio_path)
      svc.store.update_inbox_audio_path(item_id, str(audio_path))
    return _serve_file_with_range(audio_path, request, media_type="audio/wav")

  # --- Offline outbox clip upload (strict capture_id idempotency) ---

  @app.post("/clips/upload")
  async def upload_offline_clip(payload: dict[str, Any]) -> dict[str, Any]:
    capture_id = str(payload.get("capture_id") or "").strip()
    if not capture_id:
      raise HTTPException(status_code=400, detail="capture_id is required")
    if not CAPTURE_ID_RE.fullmatch(capture_id):
      raise HTTPException(status_code=400, detail="invalid capture_id")
    phone_state = payload.get("phone_state") if isinstance(payload.get("phone_state"), dict) else {}

    is_new, existing = svc.store.register_capture(capture_id, source="offline", phone_state=phone_state)
    if not is_new:
      if existing["status"] in {"complete", "cancelled"}:
        return {"duplicate": True, **existing["decision"]}
      if existing["status"] == "received":
        raise HTTPException(status_code=409, detail="capture already in progress")

    raw_b64 = str(payload.get("audio_base64") or "").strip()
    preset_text = str(payload.get("text") or "").strip()
    stt_ms = 0.0
    transcript = preset_text

    try:
      if raw_b64:
        try:
          audio_bytes = base64.b64decode(raw_b64)
        except Exception as exc:
          raise HTTPException(status_code=400, detail=f"Invalid base64 audio: {exc}") from exc
        cache_root = svc.settings.clip_cache_dir.resolve()
        clip_file = (cache_root / f"{capture_id}.wav").resolve()
        if not clip_file.is_relative_to(cache_root):
          raise HTTPException(status_code=400, detail="invalid capture_id")
        if not transcript:
          stt_res = await asyncio.to_thread(svc.stt.transcribe_wav_bytes, audio_bytes)
          if stt_res.keyword == "cancel" and svc.store.get_latest_pending_confirmation() is not None:
            transcript = f"{stt_res.text} cancel".strip()
          elif stt_res.keyword in DISCARD_KEYWORDS:
            result = {"capture_id": capture_id, "cancelled": True}
            svc.store.complete_capture(capture_id, transcript="", decision=result, status="cancelled")
            return {"duplicate": False, **result}
          else:
            transcript = stt_res.text
          stt_ms = stt_res.duration_ms
        clip_file.write_bytes(audio_bytes)

      assert svc.hub is not None
      result = await svc.hub.process_utterance(
        capture_id=capture_id,
        transcript=transcript,
        phone_state=phone_state,
        stt_ms=stt_ms,
        sess=None,
        stream_tts=False,
      )
      return {"duplicate": False, **result}
    except Exception:
      svc.store.complete_capture(
        capture_id,
        transcript=transcript,
        decision={"capture_id": capture_id, "error": "upload_failed"},
        status="failed",
      )
      raise

  # --- Workers & Safety Gate ---

  @app.get("/workers")
  async def list_workers(limit: int = 30, active_only: bool = False) -> dict[str, Any]:
    jobs = svc.store.list_jobs(status="running" if active_only else None, limit=max(1, min(100, limit)))
    return {"jobs": jobs, "active_count": svc.workers.active_count()}

  @app.post("/workers/{job_id}/cancel")
  async def cancel_worker(job_id: str) -> dict[str, Any]:
    ok = svc.workers.cancel_job(job_id)
    if not ok:
      raise HTTPException(status_code=404, detail="worker not running")
    return {"ok": True, "job_id": job_id}

  @app.post("/confirm/{action_id}")
  async def confirm_action(action_id: str, payload: dict[str, Any]) -> dict[str, Any]:
    assert svc.hub is not None
    choice = str(payload.get("decision") or "cancel")
    return await svc.hub.resolve_confirmation(action_id, choice)

  # --- Scripts catalog ---

  @app.get("/scripts")
  async def list_scripts() -> dict[str, Any]:
    return {"scripts": svc.scripts.catalog()}

  # --- Correction Log ---

  @app.get("/corrections")
  async def get_corrections() -> dict[str, Any]:
    return svc.correction_log.snapshot()

  @app.post("/corrections/rules")
  async def add_correction_rule(payload: dict[str, Any]) -> dict[str, Any]:
    utterance = str(payload.get("utterance") or payload.get("rule") or "").strip()
    if not utterance:
      raise HTTPException(status_code=400, detail="rule or utterance is required")
    entry = svc.correction_log.record_correction(
      utterance=utterance,
      extracted_rule=str(payload.get("rule") or ""),
      vocab_terms=[str(t) for t in payload.get("vocab_terms") or []],
    )
    return {"ok": True, "entry": entry, **svc.correction_log.snapshot()}

  @app.put("/corrections/rules")
  async def replace_rules_markdown(payload: dict[str, Any]) -> dict[str, Any]:
    md = str(payload.get("rules_markdown") or "")
    svc.correction_log.save_rules_markdown(md)
    return {"ok": True, **svc.correction_log.snapshot()}

  @app.post("/corrections/vocab")
  async def update_vocab(payload: dict[str, Any]) -> dict[str, Any]:
    if "vocab_text" in payload:
      svc.correction_log.set_vocab_text(str(payload.get("vocab_text") or ""))
    elif isinstance(payload.get("terms"), list):
      svc.correction_log.add_vocab_terms([str(t) for t in payload["terms"]])
    hw_path = svc.settings.state_dir / "hotwords.txt"
    svc.correction_log.generate_hotwords_file(hw_path)
    if svc.stt.ready:
      await asyncio.to_thread(svc.stt.reload_hotwords, hw_path)
    return {"ok": True, **svc.correction_log.snapshot()}

  # --- Flight Recorder ---

  @app.get("/flight-recorder")
  async def get_flight_recorder(limit: int = 50) -> dict[str, Any]:
    return {"records": svc.store.list_flight_records(limit=max(1, min(200, limit)))}

  # --- OTA APK endpoints ---

  @app.get("/update", response_class=HTMLResponse)
  async def update_page() -> HTMLResponse:
    if not UPDATE_PAGE_PATH.is_file():
      raise HTTPException(status_code=404, detail="update page missing")
    return HTMLResponse(UPDATE_PAGE_PATH.read_text(encoding="utf-8"))

  @app.get("/apk/manifest")
  async def apk_manifest() -> dict[str, Any]:
    return svc.ota.manifest()

  @app.get("/apk")
  async def download_apk() -> FileResponse:
    if not svc.settings.apk_path.is_file():
      raise HTTPException(status_code=404, detail="APK not built yet")
    return FileResponse(
      path=str(svc.settings.apk_path),
      media_type="application/vnd.android.package-archive",
      filename=svc.settings.apk_path.name,
    )

  @app.post("/apk/build")
  async def trigger_apk_build() -> dict[str, Any]:
    return svc.ota.start_build()

  @app.get("/apk/build-status")
  async def apk_build_status() -> dict[str, Any]:
    return svc.ota.build_snapshot()

  return app


def _serve_file_with_range(path: Path, request: Request, *, media_type: str) -> Response:
  file_size = path.stat().st_size
  range_header = request.headers.get("range", "").strip()
  if not range_header or not range_header.startswith("bytes="):
    return FileResponse(str(path), media_type=media_type, headers={"Accept-Ranges": "bytes"})

  if file_size <= 0:
    return JSONResponse(
      {"error": "range_not_satisfiable"},
      status_code=416,
      headers={"Content-Range": "bytes */0"},
    )

  spec = range_header[6:].split(",")[0].strip()
  if "-" not in spec:
    return JSONResponse(
      {"error": "invalid_range"},
      status_code=416,
      headers={"Content-Range": f"bytes */{file_size}"},
    )
  start_s, _, end_s = spec.partition("-")
  start_s = start_s.strip()
  end_s = end_s.strip()
  try:
    if not start_s:
      # RFC 9110 suffix-byte-range-spec: bytes=-N
      if not end_s:
        raise ValueError("empty range")
      suffix_len = int(end_s)
      if suffix_len <= 0:
        raise ValueError("non-positive suffix")
      start = max(0, file_size - suffix_len)
      end = file_size - 1
    else:
      start = int(start_s)
      end = int(end_s) if end_s else file_size - 1
      if start < 0 or end < start or start >= file_size:
        raise ValueError("out of bounds")
      end = min(end, file_size - 1)
  except ValueError:
    return JSONResponse(
      {"error": "range_not_satisfiable"},
      status_code=416,
      headers={"Content-Range": f"bytes */{file_size}"},
    )
  length = end - start + 1

  def iter_bytes() -> Any:
    with path.open("rb") as fh:
      fh.seek(start)
      remaining = length
      while remaining > 0:
        chunk = fh.read(min(65536, remaining))
        if not chunk:
          break
        remaining -= len(chunk)
        yield chunk

  return StreamingResponse(
    iter_bytes(),
    status_code=206,
    media_type=media_type,
    headers={
      "Accept-Ranges": "bytes",
      "Content-Range": f"bytes {start}-{end}/{file_size}",
      "Content-Length": str(length),
    },
  )


def main() -> None:
  import uvicorn

  cfg = load_settings()
  uvicorn.run(create_app(cfg), host=cfg.host, port=cfg.port, log_level="info")


if __name__ == "__main__":
  main()
