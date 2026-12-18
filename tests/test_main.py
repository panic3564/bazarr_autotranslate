import asyncio
import threading
import time

import httpx
import pytest

import main
from unique_queue import UniqueQueue


@pytest.fixture(autouse=True)
def isolated_state(monkeypatch):
    monkeypatch.setattr(main, "task_queue", UniqueQueue(key_fn=main.key_fn))
    monkeypatch.setattr(main, "shutdown_thread_event", threading.Event())
    monkeypatch.setattr(main, "failure_counts", {})
    monkeypatch.setattr(main, "failure_times", {})
    monkeypatch.setattr(main, "recent_completions", {})
    monkeypatch.setattr(main, "base_languages", ["en"])
    monkeypatch.setattr(main, "to_languages", ["nl"])
    monkeypatch.setattr(main, "min_subtitle_age", 0)
    monkeypatch.setattr(main, "num_workers", 1)
    monkeypatch.setattr(main, "series_scan", True)
    monkeypatch.setattr(main, "movies_scan", False)
    monkeypatch.setattr(main, "interval_between_scans", 60)
    monkeypatch.setattr(main, "translation_delay", 0)
    monkeypatch.setattr(main, "requeue_cooldown", 0)
    monkeypatch.setattr(main, "retry_backoff", 0)
    monkeypatch.setattr(main, "max_retries", 3)
    monkeypatch.setattr(main, "max_translations_per_scan", 0)
    monkeypatch.setattr(main, "shutdown_timeout", 0)
    monkeypatch.setattr(main, "dry_run", False)


def _missing():
    return {"name": "Dutch", "code2": "nl", "code3": "nld", "forced": False, "hi": False}


def _episode(video_id):
    return {
        "sonarrEpisodeId": video_id,
        "sonarrSeriesId": 1,
        "missing_subtitles": [_missing()],
        "subtitles": None,
    }


def _metadata(video_id):
    return {
        "sonarrEpisodeId": video_id,
        "sonarrSeriesId": 1,
        "missing_subtitles": [],
        "subtitles": [{
            "name": "English",
            "code2": "en",
            "code3": "eng",
            "path": f"/not-mounted/{video_id}.en.srt",
            "forced": False,
            "hi": False,
            "file_size": 1024,
        }],
    }


def _use_mock_transport(monkeypatch, handler):
    real_async_client = httpx.AsyncClient

    def client_factory(*args, **kwargs):
        kwargs["transport"] = httpx.MockTransport(handler)
        return real_async_client(*args, **kwargs)

    monkeypatch.setattr(main.httpx, "AsyncClient", client_factory)
    monkeypatch.setattr(main, "build_worker_client",
                        lambda: httpx.Client(transport=httpx.MockTransport(handler)))


def test_main_once_scans_series_and_movies_and_shuts_down(monkeypatch):
    monkeypatch.setattr(main, "series_scan", True)
    monkeypatch.setattr(main, "movies_scan", True)
    monkeypatch.setattr(main, "dry_run", True)
    paths = []

    def handler(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        if request.url.path == "/api/system/status":
            return httpx.Response(200)
        return httpx.Response(200, json={"data": []})

    _use_mock_transport(monkeypatch, handler)

    async def scenario():
        monkeypatch.setattr(main, "shutdown_event", asyncio.Event())
        await asyncio.wait_for(main.main("http://bazarr", "key", run_once=True), timeout=5)

    asyncio.run(scenario())

    assert paths == ["/api/system/status", "/api/episodes/wanted", "/api/movies/wanted"]
    assert main.task_queue.unfinished_tasks == 0
    assert main.shutdown_thread_event.is_set()


def test_main_once_waits_for_translation_to_finish(monkeypatch):
    monkeypatch.setattr(main, "requeue_cooldown", 300)
    patch_finished = threading.Event()
    patch_requests = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/system/status":
            return httpx.Response(200)
        if request.url.path == "/api/episodes/wanted":
            return httpx.Response(200, json={"data": [_episode(10)]})
        if request.url.path == "/api/episodes":
            return httpx.Response(200, json={"data": [_metadata(10)]})
        patch_requests.append(request)
        time.sleep(0.3)
        patch_finished.set()
        return httpx.Response(200)

    _use_mock_transport(monkeypatch, handler)

    async def scenario():
        monkeypatch.setattr(main, "shutdown_event", asyncio.Event())
        await asyncio.wait_for(main.main("http://bazarr", "key", run_once=True), timeout=5)

    asyncio.run(scenario())

    assert patch_finished.is_set()
    assert len(patch_requests) == 1
    assert main.task_queue.unfinished_tasks == 0
    key = main.task_key(True, 10, "nl", False, False)
    assert key in main.recent_completions


def test_main_once_honors_shutdown_timeout(monkeypatch):
    monkeypatch.setattr(main, "shutdown_timeout", 0.2)
    patch_started = threading.Event()
    patch_finished = threading.Event()
    release_patch = threading.Event()
    worker_threads = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/system/status":
            return httpx.Response(200)
        if request.url.path == "/api/episodes/wanted":
            return httpx.Response(200, json={"data": [_episode(10)]})
        if request.url.path == "/api/episodes":
            return httpx.Response(200, json={"data": [_metadata(10)]})
        worker_threads.append(threading.current_thread())
        patch_started.set()
        release_patch.wait(timeout=5)
        patch_finished.set()
        return httpx.Response(200)

    _use_mock_transport(monkeypatch, handler)

    async def scenario():
        monkeypatch.setattr(main, "shutdown_event", asyncio.Event())
        await asyncio.wait_for(main.main("http://bazarr", "key", run_once=True), timeout=3)

    try:
        asyncio.run(scenario())
        assert patch_started.is_set()
        assert not patch_finished.is_set()
    finally:
        release_patch.set()
        for worker in worker_threads:
            worker.join(timeout=2)

    assert all(not worker.is_alive() for worker in worker_threads)


def test_signal_during_once_leaves_queued_task_unstarted(monkeypatch):
    patch_started = threading.Event()
    release_patch = threading.Event()
    patch_requests = []
    worker_threads = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/system/status":
            return httpx.Response(200)
        if request.url.path == "/api/episodes/wanted":
            return httpx.Response(200, json={"data": [_episode(10), _episode(11)]})
        if request.url.path == "/api/episodes":
            return httpx.Response(200, json={"data": [_metadata(10), _metadata(11)]})
        worker_threads.append(threading.current_thread())
        patch_requests.append(request)
        patch_started.set()
        release_patch.wait(timeout=5)
        return httpx.Response(200)

    _use_mock_transport(monkeypatch, handler)

    async def scenario():
        monkeypatch.setattr(main, "shutdown_event", asyncio.Event())
        main_task = asyncio.create_task(main.main("http://bazarr", "key", run_once=True))
        try:
            assert await asyncio.to_thread(patch_started.wait, 2)
            main.handle_shutdown()
        finally:
            release_patch.set()
        await asyncio.wait_for(main_task, timeout=3)

    asyncio.run(scenario())

    for worker in worker_threads:
        worker.join(timeout=2)
    assert len(patch_requests) == 1
    assert main.task_queue.unfinished_tasks == 1
    remaining = [item for item in main.task_queue.q if item is not None]
    assert len(remaining) == 1
    assert remaining[0].video_id == 11


def test_continuous_main_sleep_is_interrupted_by_shutdown(monkeypatch):
    monkeypatch.setattr(main, "dry_run", True)
    scan_started = threading.Event()

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/system/status":
            return httpx.Response(200)
        scan_started.set()
        return httpx.Response(200, json={"data": []})

    _use_mock_transport(monkeypatch, handler)

    async def scenario():
        monkeypatch.setattr(main, "shutdown_event", asyncio.Event())
        main_task = asyncio.create_task(main.main("http://bazarr", "key", run_once=False))
        assert await asyncio.to_thread(scan_started.wait, 2)
        main.handle_shutdown()
        await asyncio.wait_for(main_task, timeout=2)

    asyncio.run(scenario())

    assert scan_started.is_set()
    assert main.shutdown_event.is_set()
    assert main.task_queue.unfinished_tasks == 0
