import threading
import time

import httpx
import pytest

import main
from class_types import Subtitle, SubtitleTranslate
from unique_queue import UniqueQueue


@pytest.fixture(autouse=True)
def isolated_state(monkeypatch):
    monkeypatch.setattr(main, "task_queue", UniqueQueue(key_fn=main.key_fn))
    monkeypatch.setattr(main, "failure_counts", {})
    monkeypatch.setattr(main, "failure_times", {})
    monkeypatch.setattr(main, "recent_completions", {})
    monkeypatch.setattr(main, "shutdown_thread_event", threading.Event())
    monkeypatch.setattr(main, "translation_delay", 0)
    monkeypatch.setattr(main, "requeue_cooldown", 300)
    monkeypatch.setattr(main, "last_request_time", 0.0)


def _task(video_id=10):
    return SubtitleTranslate(
        base_subtitle=Subtitle(name="English", code2="en", code3="eng",
                               path="/media/movie.en.srt", forced=False, hi=False, file_size=1024),
        to_language="nl",
        to_forced=False,
        to_hi=False,
        video_id=video_id,
        is_serie=True,
    )


def _key(task):
    return main.task_key(task.is_serie, task.video_id, task.to_language, task.to_forced, task.to_hi)


def _run_worker(task, handler, monkeypatch):
    monkeypatch.setattr(main, "build_worker_client",
                        lambda: httpx.Client(transport=httpx.MockTransport(handler)))
    main.task_queue.put(task)
    worker = threading.Thread(target=main.translation_worker, args=(0, "http://bazarr", "api-key"))
    worker.start()
    try:
        assert main.task_queue.join(timeout=5) is True
    finally:
        main.task_queue.put(None)
        worker.join(timeout=5)
    assert not worker.is_alive()


def test_rate_limit_wait_enforces_global_spacing(monkeypatch):
    monkeypatch.setattr(main, "translation_delay", 10)
    waits = []

    class FakeEvent:
        def wait(self, seconds):
            waits.append(seconds)
            return False

    monkeypatch.setattr(main, "shutdown_thread_event", FakeEvent())
    monkeypatch.setattr(main, "last_request_time", time.monotonic() - 4)

    assert main.rate_limit_wait() is False
    assert len(waits) == 1
    assert waits[0] > 0

    assert main.rate_limit_wait() is False
    assert len(waits) == 2
    assert waits[1] > 0


def test_rate_limit_disabled_returns_immediately(monkeypatch):
    monkeypatch.setattr(main, "translation_delay", 0)
    assert main.rate_limit_wait() is False


def test_rate_limit_wait_aborts_on_shutdown(monkeypatch):
    monkeypatch.setattr(main, "translation_delay", 10)

    class ShutdownEvent:
        def wait(self, seconds):
            return True

    monkeypatch.setattr(main, "shutdown_thread_event", ShutdownEvent())
    monkeypatch.setattr(main, "last_request_time", time.monotonic())
    assert main.rate_limit_wait() is True


def test_translation_worker_success_clears_failures_and_records_completion(monkeypatch):
    requests = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200)

    task = _task()
    key = _key(task)
    main.failure_counts[key] = 2
    main.failure_times[key] = time.monotonic()
    _run_worker(task, handler, monkeypatch)

    assert len(requests) == 1
    assert requests[0].method == "PATCH"
    assert requests[0].url.path == "/api/subtitles"
    assert key not in main.failure_counts
    assert key not in main.failure_times
    assert main.recent_completions.pop(key, None) is not None


def test_translation_worker_does_not_record_completion_when_cooldown_is_disabled(monkeypatch):
    monkeypatch.setattr(main, "requeue_cooldown", 0)

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200)

    task = _task()
    _run_worker(task, handler, monkeypatch)

    assert _key(task) not in main.recent_completions
    assert main.recent_completions == {}


def test_translation_worker_counts_failures_and_records_failure_time(monkeypatch):
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500)

    task = _task()
    key = _key(task)
    _run_worker(task, handler, monkeypatch)

    assert main.failure_counts.get(key) == 1
    assert main.failure_times.get(key) is not None


def test_prune_recent_completions_removes_only_expired_entries(monkeypatch):
    monkeypatch.setattr(main, "requeue_cooldown", 300)
    now = time.monotonic()
    main.recent_completions["expired"] = now - 301
    main.recent_completions["fresh"] = now
    main.prune_recent_completions()
    assert "expired" not in main.recent_completions
    assert "fresh" in main.recent_completions


def test_prune_recent_completions_noop_when_cooldown_disabled(monkeypatch):
    monkeypatch.setattr(main, "requeue_cooldown", 0)
    main.recent_completions["kept"] = time.monotonic()
    main.prune_recent_completions()
    assert "kept" in main.recent_completions
