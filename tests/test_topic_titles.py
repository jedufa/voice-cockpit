"""Topic identity across immediate replies and asynchronously completed answers."""

import json
import threading
from pathlib import Path

import pytest

from server.app import AppServices
from server.config import Settings
from server.state import VoiceStateStore
from server.stt import StreamingSttEngine
from server.topic_titles import clean_topic_title, extract_topic_output, topic_output_prompt
from server.tts import StreamingTtsEngine
from server.watchdog import DeterministicWatchdog
from server.workers import WorkerManager


@pytest.mark.asyncio
@pytest.mark.parametrize('payload,expected', [
  ({'topic_title': 'Mountain weather', 'spoken_reply': 'Snow is expected.'},
   'Mountain weather: Snow is expected.'),
  ({'topics': [{'title': 'Mountain weather', 'response': 'Snow is expected.'},
               {'title': 'Train times', 'response': 'The train leaves at noon.'}]},
   'Mountain weather: Snow is expected. Train times: The train leaves at noon.'),
])
async def test_immediate_titles_reach_voice_display_and_capture(tmp_path, monkeypatch, payload, expected):
  settings = Settings(state_dir=tmp_path, models_dir=tmp_path / 'models',
                      scan_root=tmp_path, router_provider='heuristic')
  svc = AppServices(settings, stt=StreamingSttEngine(model_dir=tmp_path / 'missing'),
                    tts=StreamingTtsEngine(onnx_path=tmp_path / 'missing.onnx'))
  decision = svc.router._parse_ai_json(json.dumps({'lane': 'direct', **payload}), provider='test')

  async def route(*args):
    return decision

  monkeypatch.setattr(svc.router, 'route', route)
  spoken = []

  async def stream_tts(*args):
    spoken.append(args[2])
    return 0

  class Session:
    async def send_json(self, message):
      pass

  monkeypatch.setattr(svc.hub, '_stream_tts_to_client', stream_tts)
  svc.store.register_capture('titled-capture', source='live')
  result = await svc.hub.process_utterance(capture_id='titled-capture', transcript='request',
                                            phone_state={}, stt_ms=0, sess=Session(), stream_tts=True)
  assert result['spoken_reply'] == expected
  assert spoken == [expected]
  assert svc.store.get_capture('titled-capture')['decision']['spoken_reply'] == expected


def test_out_of_order_answers_keep_generated_titles(tmp_path: Path):
  settings = Settings(state_dir=tmp_path, models_dir=tmp_path / 'models', scan_root=tmp_path)
  settings.ensure_dirs()
  store = VoiceStateStore(settings.db_path)
  watchdog = DeterministicWatchdog(settings=settings, store=store,
                                  tts=StreamingTtsEngine(onnx_path=tmp_path / 'missing.onnx'))
  release_first = threading.Event()
  first_done = threading.Event()
  second_done = threading.Event()
  items = []

  def runner(job, progress, cancelled):
    if job['prompt'] == 'weather':
      assert release_first.wait(5)
      return 'complete', 'Topic: Mountain weather\nSnow is expected.', ''
    return 'complete', 'Topic: Train times\nThe train leaves at noon.', ''

  def finished(job, status):
    items.append(watchdog.handle_job_finished_sync(job, status))
    (first_done if job['prompt'] == 'weather' else second_done).set()

  manager = WorkerManager(settings=settings, store=store, custom_runner=runner, on_job_event=finished)
  first = manager.submit_job(task_name='Temporary weather', prompt='weather', answer_only=True)
  second = manager.submit_job(task_name='Temporary train', prompt='train', answer_only=True)
  try:
    assert second_done.wait(5)
  finally:
    release_first.set()
  assert first_done.wait(5)
  assert [item['task_name'] for item in items] == ['Train times', 'Mountain weather']
  for item, job in zip(items, [second, first]):
    assert item['job_id'] == job['job_id']
    assert store.get_job(job['job_id'])['task_name'] == item['task_name']
    assert item['task_name'] in item['headline']
    assert item['task_name'] in item['briefing_text']
    assert 'Topic:' not in item['full_text']
    assert Path(item['audio_path']).is_file()


@pytest.mark.parametrize('output', ['An older plain response.', 'Topic: \nAnswer.', 'Topic: Title only'])
def test_missing_or_malformed_title_preserves_answer(output):
  assert extract_topic_output(output) == ('', output)


def test_title_bounds_language_and_fallback_notice():
  assert clean_topic_title(None) == ''
  assert clean_topic_title('  Schneelage\n am Berg  ') == 'Schneelage am Berg'
  assert len(clean_topic_title('x' * 100)) == 80
  title, body = extract_topic_output('Provider fallback notice.\n\nTopic: Zug nach Wien\nAbfahrt um zwölf.')
  assert title == 'Zug nach Wien'
  assert body == 'Provider fallback notice.\n\nAbfahrt um zwölf.'
  assert 'Topic: <concise descriptive title>' in topic_output_prompt('request')
