"""Full-duplex WebSocket Voice Gateway with anti-spam batching, Safety Gate, and Flight Recorder."""

from __future__ import annotations

import asyncio
import json
import logging
import time
import uuid
from dataclasses import dataclass, field
from typing import Any

from fastapi import WebSocket, WebSocketDisconnect

from .config import Settings
from .correction_log import CorrectionLog
from .router import FrontDeskRouter, RouterDecision
from .scripts_lane import ScriptRegistry, resolve_email_recipient
from .state import VoiceStateStore
from .stt import StreamingSttEngine, SttStreamSession
from .tts import StreamingTtsEngine
from .workers import WorkerManager

log = logging.getLogger(__name__)


@dataclass
class ClientSession:
  conn_id: str
  ws: WebSocket
  phone_state: dict[str, Any] = field(default_factory=dict)
  stt_session: SttStreamSession | None = None
  active_capture_id: str = ""
  capture_started_at: float = 0.0
  announcement_ignored: bool = False
  lock: asyncio.Lock = field(default_factory=asyncio.Lock)

  async def send_json(self, payload: dict[str, Any]) -> None:
    async with self.lock:
      await self.ws.send_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")))

  async def send_bytes(self, data: bytes) -> None:
    async with self.lock:
      await self.ws.send_bytes(data)


class VoiceWsHub:
  """Coordinates live phone WebSockets, streaming STT/TTS, Safety Gate timers, and inbox knocks."""

  def __init__(
    self,
    *,
    settings: Settings,
    store: VoiceStateStore,
    correction_log: CorrectionLog,
    stt: StreamingSttEngine,
    tts: StreamingTtsEngine,
    scripts: ScriptRegistry,
    router: FrontDeskRouter,
    workers: WorkerManager,
  ) -> None:
    self.settings = settings
    self.store = store
    self.correction_log = correction_log
    self.stt = stt
    self.tts = tts
    self.scripts = scripts
    self.router = router
    self.workers = workers
    self._clients: dict[str, ClientSession] = {}
    self._undo_tasks: dict[str, asyncio.Task[None]] = {}

  @property
  def connected_count(self) -> int:
    return len(self._clients)

  async def broadcast_json(self, payload: dict[str, Any]) -> None:
    dead: list[str] = []
    for cid, sess in list(self._clients.items()):
      try:
        await sess.send_json(payload)
      except Exception:
        dead.append(cid)
    for cid in dead:
      self._clients.pop(cid, None)

  async def handle_inbox_ready(self, item: dict[str, Any], is_alert: bool) -> None:
    """Enforce headset check + anti-spam batching when a worker finishes."""
    dead: list[str] = []
    for cid, sess in list(self._clients.items()):
      mode = str(sess.phone_state.get("mode") or "idle").lower()
      headset = bool(sess.phone_state.get("headset_connected", False))
      allow_speaker = bool(sess.phone_state.get("allow_speaker_knocks", False))
      can_announce = headset or allow_speaker
      busy = mode in {"playing", "capturing", "reply_window"} or sess.announcement_ignored

      try:
        # Always keep the Flutter Inbox list & badge up to date.
        await sess.send_json(
          {
            "type": "inbox_sync",
            "pending_count": self.store.count_pending_inbox(),
            "item": _public_inbox_item(item),
          }
        )
        if is_alert and can_announce:
          await sess.send_json(
            {
              "type": "agent_alert",
              "item_id": item["id"],
              "task_name": item["task_name"],
              "headline": item["headline"],
              "message": item["briefing_text"],
              "audio_url": f"/inbox/{item['id']}/audio",
              "open_reply_window_ms": 4000,
              "cue": "offline_double_beep",
            }
          )
          await self._stream_tts_to_client(
            sess, f"alert_{item['id']}", str(item["briefing_text"]), open_reply_window_ms=4000
          )
        elif can_announce and not busy:
          self.store.update_inbox_status(int(item["id"]), "announced")
          await sess.send_json(
            {
              "type": "inbox_knock",
              "item_id": item["id"],
              "task_name": item["task_name"],
              "headline": item["headline"],
              "briefing_text": item["briefing_text"],
              "audio_url": f"/inbox/{item['id']}/audio",
              "open_reply_window_ms": 4000,
              "cue": "inbox_knock",
            }
          )
          await self._stream_tts_to_client(
            sess, f"knock_{item['id']}", str(item["headline"]), open_reply_window_ms=4000
          )
      except Exception:
        dead.append(cid)
    for cid in dead:
      self._clients.pop(cid, None)

  async def handle_alert(self, alert: dict[str, Any]) -> None:
    await self.broadcast_json({**alert, "cue": "offline_double_beep"})

  async def serve(self, ws: WebSocket) -> None:
    await ws.accept()
    conn_id = f"ws_{uuid.uuid4().hex[:8]}"
    sess = ClientSession(conn_id=conn_id, ws=ws)
    self._clients[conn_id] = sess
    await sess.send_json(
      {
        "type": "hello",
        "conn_id": conn_id,
        "stt_ready": self.stt.ready,
        "tts_ready": self.tts.ready,
        "tts_sample_rate": self.tts.sample_rate,
        "pending_inbox": self.store.count_pending_inbox(),
      }
    )
    try:
      while True:
        msg = await ws.receive()
        if msg.get("type") == "websocket.disconnect":
          break
        if "bytes" in msg and msg["bytes"] is not None:
          await self._handle_audio_frame(sess, msg["bytes"])
        elif "text" in msg and msg["text"] is not None:
          await self._handle_text_frame(sess, msg["text"])
    except WebSocketDisconnect:
      pass
    except Exception as exc:
      log.debug("WebSocket %s ended: %s", conn_id, exc)
    finally:
      self._clients.pop(conn_id, None)

  async def _handle_audio_frame(self, sess: ClientSession, data: bytes) -> None:
    if sess.stt_session is None:
      return
    sess.stt_session.accept_pcm16(data)
    partial = sess.stt_session.get_partial()
    if partial:
      await sess.send_json(
        {
          "type": "stt_partial",
          "capture_id": sess.active_capture_id,
          "text": partial,
        }
      )
    kw = sess.stt_session.detect_control_keyword()
    if kw == "cancel":
      cid = sess.active_capture_id
      sess.stt_session = None
      sess.active_capture_id = ""
      await sess.send_json({"type": "capture_cancelled", "capture_id": cid, "cue": "soft_tick"})
    elif kw == "send_it":
      await self._finalize_capture(sess, sess.active_capture_id)

  async def _handle_text_frame(self, sess: ClientSession, raw: str) -> None:
    try:
      data = json.loads(raw)
    except Exception:
      await sess.send_json({"type": "error", "error": "invalid_json"})
      return
    if not isinstance(data, dict):
      return
    mtype = str(data.get("type") or "").strip()

    if mtype == "ping":
      await sess.send_json({"type": "pong", "ts": data.get("ts"), "server_ts": int(time.time() * 1000)})
      return

    if mtype == "state_update":
      st = data.get("phone_state")
      if isinstance(st, dict):
        sess.phone_state = st
        if st.get("mode") in {"playing", "idle"} and st.get("announcement_handled"):
          sess.announcement_ignored = False
      return

    if mtype == "announcement_ignored":
      sess.announcement_ignored = True
      return

    if mtype == "capture_start":
      cid = str(data.get("capture_id") or f"cap_{uuid.uuid4().hex[:12]}")
      if isinstance(data.get("phone_state"), dict):
        sess.phone_state = data["phone_state"]
      is_new, existing = self.store.register_capture(cid, source="live", phone_state=sess.phone_state)
      if not is_new and existing["status"] == "complete":
        await sess.send_json(
          {
            "type": "capture_ack",
            "capture_id": cid,
            "duplicate": True,
            "decision": existing["decision"],
          }
        )
        return
      sess.active_capture_id = cid
      sess.capture_started_at = time.monotonic()
      sess.stt_session = self.stt.create_session()
      await sess.send_json({"type": "capture_ack", "capture_id": cid, "duplicate": False})
      return

    if mtype == "capture_cancel":
      cid = str(data.get("capture_id") or sess.active_capture_id)
      sess.stt_session = None
      sess.active_capture_id = ""
      await sess.send_json({"type": "capture_cancelled", "capture_id": cid, "cue": "soft_tick"})
      return

    if mtype == "capture_end":
      cid = str(data.get("capture_id") or sess.active_capture_id)
      await self._finalize_capture(sess, cid)
      return

    if mtype == "capture_text":
      cid = str(data.get("capture_id") or f"cap_{uuid.uuid4().hex[:12]}")
      if isinstance(data.get("phone_state"), dict):
        sess.phone_state = data["phone_state"]
      text = str(data.get("text") or "").strip()
      is_new, existing = self.store.register_capture(cid, source="text", phone_state=sess.phone_state)
      if not is_new and existing["status"] == "complete":
        await sess.send_json(
          {
            "type": "turn_result",
            "capture_id": cid,
            "duplicate": True,
            "transcript": existing["transcript"],
            "decision": existing["decision"],
          }
        )
        return
      await self.process_utterance(
        capture_id=cid,
        transcript=text,
        phone_state=sess.phone_state,
        stt_ms=0.0,
        sess=sess,
        stream_tts=bool(data.get("stream_tts", True)),
      )
      return

    if mtype == "confirm_action":
      action_id = str(data.get("action_id") or "")
      choice = str(data.get("decision") or "cancel")
      result = await self.resolve_confirmation(action_id, choice, sess=sess)
      await sess.send_json({"type": "confirm_result", **result})
      return

  async def _finalize_capture(self, sess: ClientSession, capture_id: str) -> None:
    stt_sess = sess.stt_session
    sess.stt_session = None
    sess.active_capture_id = ""
    if stt_sess is None:
      return
    stt_res = await asyncio.to_thread(stt_sess.finalize)
    await sess.send_json(
      {
        "type": "stt_final",
        "capture_id": capture_id,
        "text": stt_res.text,
        "keyword": stt_res.keyword,
        "stt_ms": round(stt_res.duration_ms, 2),
        "engine": stt_res.engine,
      }
    )
    if stt_res.keyword == "cancel" or not stt_res.text:
      await sess.send_json({"type": "capture_cancelled", "capture_id": capture_id, "cue": "soft_tick"})
      return
    await self.process_utterance(
      capture_id=capture_id,
      transcript=stt_res.text,
      phone_state=sess.phone_state,
      stt_ms=stt_res.duration_ms,
      sess=sess,
      stream_tts=True,
    )

  async def process_utterance(
    self,
    *,
    capture_id: str,
    transcript: str,
    phone_state: dict[str, Any],
    stt_ms: float,
    sess: ClientSession | None = None,
    stream_tts: bool = True,
  ) -> dict[str, Any]:
    t0 = time.monotonic()
    decision = await self.router.route(transcript, phone_state)

    reply_parts: list[str] = []
    if decision.spoken_reply:
      reply_parts.append(decision.spoken_reply)
    cue = decision.cue
    emitted_cmds: list[dict[str, Any]] = []
    spawned_jobs: list[dict[str, Any]] = []
    confirmation_prompt: dict[str, Any] | None = None
    error_text = ""

    for action in decision.actions:
      atype = str(action.get("type") or "")
      if atype == "client_cmd":
        cmd = dict(action)
        if cmd.get("cmd") == "archive" and cmd.get("item_id"):
          try:
            self.store.update_inbox_status(int(cmd["item_id"]), "archived")
          except Exception:
            pass
        elif cmd.get("cmd") == "play_item" and cmd.get("item_id"):
          item = self.store.get_inbox_item(int(cmd["item_id"]))
          if item:
            self.store.update_inbox_status(int(item["id"]), "playing")
            cmd["audio_url"] = f"/inbox/{item['id']}/audio"
            cmd["briefing_text"] = item["briefing_text"]
        elif cmd.get("cmd") == "read_full" and cmd.get("item_id"):
          item = self.store.get_inbox_item(int(cmd["item_id"]))
          if item:
            reply_parts.append(item["full_text"][:1500])
        elif cmd.get("cmd") == "defer_item" and sess is not None:
          sess.announcement_ignored = True
        emitted_cmds.append(cmd)
        if sess is not None:
          await sess.send_json({"type": "client_cmd", **cmd})

      elif atype == "script":
        sname = str(action.get("name") or "")
        sargs = action.get("args") if isinstance(action.get("args"), dict) else {}
        spec = self.scripts.get(sname)
        if spec is None:
          reply_parts.append(f"I don't have a script named {sname}.")
          continue
        if spec.safety_tier == "hard_yn":
          if sname == "send_email":
            to_addr = resolve_email_recipient(sargs.get("to"))
            if not to_addr:
              reply_parts.append("Specify a recipient or configure a default email address.")
              continue
            action = {**action, "args": {**sargs, "to": to_addr}}
            subj = str(sargs.get("subject") or "Voice Cockpit Update").strip()
            prompt_text = f"Send email to {to_addr} with subject {subj}? Yes or no."
          else:
            prompt_text = f"Confirm {sname.replace('_', ' ')}? Yes or no."
          conf = self.store.create_confirmation(
            task_name=sname,
            action=action,
            prompt_text=prompt_text,
            mode="hard_yn",
            ttl_sec=20.0,
          )
          confirmation_prompt = conf
          reply_parts = [prompt_text]
          cue = "offline_double_beep"
        elif spec.safety_tier == "undo_5s":
          prompt_text = f"Running {sname.replace('_', ' ')} in 5 seconds. Say cancel to stop."
          conf = self.store.create_confirmation(
            task_name=sname,
            action=action,
            prompt_text=prompt_text,
            mode="undo_5s",
            ttl_sec=5.0,
          )
          confirmation_prompt = conf
          reply_parts = [prompt_text]
          cue = "soft_tick"
          self._schedule_undo_5s(conf["action_id"], sname, sargs)
        else:
          res = await asyncio.to_thread(self.scripts.execute, sname, sargs)
          reply_parts.append(res.summary)
          if not res.ok:
            error_text = res.summary

      elif atype == "spawn_worker":
        try:
          job = self.workers.submit_job(
            capture_id=capture_id,
            task_name=str(action.get("task_name") or "Background task"),
            prompt=str(action.get("prompt") or transcript),
            repo_root=str(action.get("repo") or ""),
            resume_last=bool(action.get("resume_last", False)),
          )
          spawned_jobs.append({"job_id": job["job_id"], "task_name": job["task_name"], "status": job["status"]})
          if sess is not None:
            await sess.send_json(
              {
                "type": "worker_started",
                "job_id": job["job_id"],
                "task_name": job["task_name"],
              }
            )
          cue = cue or "rising_chime"
        except Exception as exc:
          error_text = str(exc)
          reply_parts.append(f"Could not start worker: {exc}")
          cue = "offline_double_beep"

      elif atype == "record_correction":
        prior = self.store.get_active_context()
        entry = self.correction_log.record_correction(
          utterance=str(action.get("utterance") or transcript),
          prior_turn=prior,
          extracted_rule=str(action.get("rule") or ""),
        )
        emitted_cmds.append({"type": "correction_saved", "rule": entry["extracted_rule"]})

      elif atype == "add_vocab":
        terms = [str(t) for t in action.get("terms") or []]
        added = self.correction_log.add_vocab_terms(terms)
        emitted_cmds.append({"type": "vocab_saved", "added": added})
        if self.stt.ready:
          hw_path = self.settings.state_dir / "hotwords.txt"
          self.correction_log.generate_hotwords_file(hw_path)
          await asyncio.to_thread(self.stt.reload_hotwords, hw_path)

      elif atype == "confirm_action":
        res = await self.resolve_confirmation(
          str(action.get("action_id") or ""),
          str(action.get("decision") or "cancel"),
          sess=sess,
        )
        reply_parts = [res.get("summary") or reply_parts[0] if reply_parts else ""]

    spoken = " ".join(p.strip() for p in reply_parts if p and p.strip()).strip()
    self.store.set_context("last_transcript", transcript)
    self.store.set_context("last_lane", decision.lane)
    self.store.set_context("last_actions_json", json.dumps(decision.actions, ensure_ascii=False))

    tts_first_ms = 0.0
    if cue and sess is not None:
      await sess.send_json({"type": "play_cue", "cue": cue})

    if confirmation_prompt and sess is not None:
      await sess.send_json({"type": "confirm_prompt", **confirmation_prompt})

    if spoken and sess is not None and stream_tts:
      tts_first_ms = await self._stream_tts_to_client(sess, capture_id, spoken)

    total_ms = stt_ms + (time.monotonic() - t0) * 1000.0
    result_payload = {
      "capture_id": capture_id,
      "transcript": transcript,
      "decision": decision.to_dict(),
      "spoken_reply": spoken,
      "cue": cue,
      "client_cmds": emitted_cmds,
      "spawned_jobs": spawned_jobs,
      "confirmation": confirmation_prompt,
      "latencies": {
        "stt_ms": round(stt_ms, 2),
        "router_ms": round(decision.router_ms, 2),
        "tts_first_ms": round(tts_first_ms, 2),
        "total_ms": round(total_ms, 2),
      },
    }
    self.store.complete_capture(capture_id, transcript=transcript, decision=result_payload, status="complete")
    self.store.record_flight(
      capture_id=capture_id,
      transcript=transcript,
      phone_state=phone_state,
      lane=decision.lane,
      actions=decision.actions,
      stt_ms=stt_ms,
      router_ms=decision.router_ms,
      tts_first_ms=tts_first_ms,
      total_ms=total_ms,
      error=error_text,
      retention_sec=self.settings.flight_recorder_retention_sec,
    )
    if sess is not None:
      await sess.send_json({"type": "turn_result", **result_payload})
    return result_payload

  async def _stream_tts_to_client(
    self,
    sess: ClientSession,
    capture_id: str,
    text: str,
    *,
    open_reply_window_ms: int = 0,
  ) -> float:
    from .tts import split_sentences

    t0 = time.monotonic()
    first_chunk_ms = 0.0
    sentences = split_sentences(text)
    if not sentences:
      return 0.0
    await sess.send_json(
      {
        "type": "tts_start",
        "capture_id": capture_id,
        "text": text,
        "sample_rate": self.tts.sample_rate,
        "engine": self.tts.engine_name,
      }
    )
    for sentence in sentences:
      pcm = await asyncio.to_thread(self.tts._synth_sentence, sentence)  # noqa: SLF001
      if not pcm:
        continue
      if first_chunk_ms == 0.0:
        first_chunk_ms = (time.monotonic() - t0) * 1000.0
      await sess.send_json({"type": "tts_sentence", "capture_id": capture_id, "text": sentence})
      # Stream in ~8 KB frames so Android AudioTrack starts playing cleanly.
      for off in range(0, len(pcm), 8192):
        await sess.send_bytes(pcm[off : off + 8192])
    await sess.send_json(
      {
        "type": "tts_end",
        "capture_id": capture_id,
        "open_reply_window_ms": max(0, int(open_reply_window_ms)),
      }
    )
    return first_chunk_ms

  def _schedule_undo_5s(self, action_id: str, script_name: str, args: dict[str, Any]) -> None:
    async def runner() -> None:
      await asyncio.sleep(5.0)
      conf = self.store.get_confirmation(action_id)
      if conf is None or conf["status"] != "pending":
        return
      self.store.update_confirmation_status(action_id, "executed")
      res = await asyncio.to_thread(self.scripts.execute, script_name, args)
      await self.broadcast_json(
        {
          "type": "confirm_result",
          "action_id": action_id,
          "status": "executed",
          "summary": res.summary,
          "cue": "rising_chime",
        }
      )

    task = asyncio.create_task(runner(), name=f"undo-5s-{action_id}")
    self._undo_tasks[action_id] = task

  async def resolve_confirmation(
    self,
    action_id: str,
    choice: str,
    *,
    sess: ClientSession | None = None,
  ) -> dict[str, Any]:
    conf = self.store.get_confirmation(action_id)
    if conf is None:
      return {"ok": False, "action_id": action_id, "status": "not_found", "summary": "Confirmation not found."}
    if conf["status"] != "pending":
      return {"ok": False, "action_id": action_id, "status": conf["status"], "summary": f"Already {conf['status']}."}

    task = self._undo_tasks.pop(action_id, None)
    if choice.lower() in {"cancel", "no", "abort"}:
      if task is not None:
        task.cancel()
      self.store.update_confirmation_status(action_id, "cancelled")
      return {"ok": True, "action_id": action_id, "status": "cancelled", "summary": "Cancelled."}

    if task is not None:
      task.cancel()
    action = conf["action"]
    if action.get("type") == "script":
      res = await asyncio.to_thread(
        self.scripts.execute, str(action.get("name") or ""), action.get("args") or {}
      )
      self.store.update_confirmation_status(action_id, "executed")
      return {"ok": res.ok, "action_id": action_id, "status": "executed", "summary": res.summary}

    self.store.update_confirmation_status(action_id, "confirmed")
    return {"ok": True, "action_id": action_id, "status": "confirmed", "summary": "Confirmed."}


def _public_inbox_item(item: dict[str, Any]) -> dict[str, Any]:
  return {
    "id": item["id"],
    "job_id": item.get("job_id", ""),
    "task_name": item["task_name"],
    "headline": item["headline"],
    "briefing_text": item["briefing_text"],
    "full_text": item["full_text"],
    "status": item["status"],
    "priority": item["priority"],
    "conversation_id": item.get("conversation_id", ""),
    "audio_url": f"/inbox/{item['id']}/audio",
    "created_at": item["created_at"],
  }
