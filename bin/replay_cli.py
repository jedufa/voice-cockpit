#!/usr/bin/env python3
"""Replay CLI harness: send a WAV file or text utterance to /ws/voice and report latencies."""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
import time
import uuid
import wave
from pathlib import Path
from typing import Any


async def replay_over_ws(
  *,
  url: str,
  text: str = "",
  wav_path: Path | None = None,
  mode: str = "idle",
  headset: bool = True,
  timeout_s: float = 15.0,
) -> dict[str, Any]:
  import websockets

  capture_id = f"replay_{uuid.uuid4().hex[:10]}"
  phone_state = {"mode": mode, "headset_connected": headset}
  t_start = time.monotonic()
  tts_bytes = 0
  first_tts_ms: float | None = None
  events: list[dict[str, Any]] = []
  turn_result: dict[str, Any] | None = None

  async with websockets.connect(url, open_timeout=5.0, close_timeout=2.0) as ws:
    hello = json.loads(await asyncio.wait_for(ws.recv(), timeout=timeout_s))
    events.append(hello)

    if wav_path is not None:
      await ws.send(json.dumps({"type": "capture_start", "capture_id": capture_id, "phone_state": phone_state}))
      ack = json.loads(await asyncio.wait_for(ws.recv(), timeout=2.0))
      events.append(ack)
      with wave.open(str(wav_path), "rb") as wf:
        chunk_frames = max(1, int(wf.getframerate() * 0.1))  # 100ms chunks
        while True:
          frames = wf.readframes(chunk_frames)
          if not frames:
            break
          await ws.send(frames)
      await ws.send(json.dumps({"type": "capture_end", "capture_id": capture_id}))
    else:
      await ws.send(
        json.dumps(
          {
            "type": "capture_text",
            "capture_id": capture_id,
            "text": text,
            "phone_state": phone_state,
            "stream_tts": True,
          }
        )
      )

    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
      remaining = max(0.1, deadline - time.monotonic())
      raw = await asyncio.wait_for(ws.recv(), timeout=remaining)
      if isinstance(raw, bytes):
        if first_tts_ms is None:
          first_tts_ms = (time.monotonic() - t_start) * 1000.0
        tts_bytes += len(raw)
        continue
      evt = json.loads(raw)
      events.append(evt)
      if evt.get("type") == "turn_result":
        turn_result = evt
        break
      if evt.get("type") == "capture_cancelled":
        turn_result = evt
        break

  wall_ms = (time.monotonic() - t_start) * 1000.0
  return {
    "capture_id": capture_id,
    "wall_ms": round(wall_ms, 2),
    "first_tts_ms": round(first_tts_ms, 2) if first_tts_ms is not None else None,
    "tts_audio_bytes": tts_bytes,
    "turn_result": turn_result,
    "events_count": len(events),
  }


def main(argv: list[str] | None = None) -> int:
  parser = argparse.ArgumentParser(description="Replay text or WAV utterances against voice-cockpit /ws/voice.")
  parser.add_argument("--url", default="ws://127.0.0.1:8820/ws/voice", help="WebSocket URL")
  group = parser.add_mutually_exclusive_group(required=True)
  group.add_argument("--text", help="Text utterance to replay")
  group.add_argument("--wav", type=Path, help="16-bit mono 16kHz WAV file to stream")
  parser.add_argument("--mode", default="idle", help="Phone state mode (idle, playing, reply_window, shutdown_prompt)")
  parser.add_argument("--timeout", type=float, default=15.0, help="Timeout in seconds")
  parser.add_argument("--json", action="store_true", help="Output raw JSON")
  args = parser.parse_args(argv)

  if args.wav is not None and not args.wav.is_file():
    print(f"[error] WAV file not found: {args.wav}", file=sys.stderr)
    return 2

  res = asyncio.run(
    replay_over_ws(
      url=args.url,
      text=args.text or "",
      wav_path=args.wav,
      mode=args.mode,
      timeout_s=args.timeout,
    )
  )
  if args.json:
    print(json.dumps(res, indent=2))
  else:
    tr = res.get("turn_result") or {}
    lat = tr.get("latencies") or {}
    dec = tr.get("decision") or {}
    print(f"capture_id : {res['capture_id']}")
    print(f"transcript : {tr.get('transcript', '')}")
    print(f"lane       : {dec.get('lane', '')} ({dec.get('provider', '')})")
    print(f"reply      : {tr.get('spoken_reply', '')}")
    print(f"cue        : {tr.get('cue', '')}")
    print(
      f"latency    : stt={lat.get('stt_ms', 0)}ms router={lat.get('router_ms', 0)}ms "
      f"tts_first={lat.get('tts_first_ms', 0)}ms total={lat.get('total_ms', 0)}ms "
      f"wall={res['wall_ms']}ms audio_bytes={res['tts_audio_bytes']}"
    )
  return 0 if res.get("turn_result") else 1


if __name__ == "__main__":
  raise SystemExit(main())
