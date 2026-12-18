import asyncio

import httpx
import pytest

import main
from unique_queue import UniqueQueue


@pytest.fixture(autouse=True)
def isolated_state(monkeypatch):
    monkeypatch.setattr(main, "task_queue", UniqueQueue(key_fn=main.key_fn))
    monkeypatch.setattr(main, "failure_counts", {})
    monkeypatch.setattr(main, "failure_times", {})
    monkeypatch.setattr(main, "recent_completions", {})
    monkeypatch.setattr(main, "base_languages", ["en"])
    monkeypatch.setattr(main, "to_languages", ["nl"])
    monkeypatch.setattr(main, "min_subtitle_age", 0)
    monkeypatch.setattr(main, "dry_run", False)
    monkeypatch.setattr(main, "requeue_cooldown", 0)
    monkeypatch.setattr(main, "retry_backoff", 0)
    monkeypatch.setattr(main, "max_retries", 3)


def _missing():
    return {"name": "Dutch", "code2": "nl", "code3": "nld", "forced": False, "hi": False}


def _subtitle():
    return {
        "name": "English",
        "code2": "en",
        "code3": "eng",
        "path": "/not-mounted/source.en.srt",
        "forced": False,
        "hi": False,
        "file_size": 1024,
    }


def _episode(video_id=10):
    return {
        "sonarrEpisodeId": video_id,
        "sonarrSeriesId": 1,
        "missing_subtitles": [_missing()],
        "subtitles": None,
    }


def _episode_metadata(video_id=10):
    return {
        "sonarrEpisodeId": video_id,
        "sonarrSeriesId": 1,
        "missing_subtitles": [],
        "subtitles": [_subtitle()],
    }


def _movie(movie_id=7):
    return {
        "title": "Movie",
        "radarrId": movie_id,
        "missing_subtitles": [_missing()],
        "subtitles": None,
    }


def _movie_metadata(movie_id=7):
    return {
        "title": "Movie",
        "radarrId": movie_id,
        "missing_subtitles": [],
        "subtitles": [_subtitle()],
    }


def test_movie_api_endpoints_and_parameters():
    requests = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.url.path == "/api/movies/wanted":
            return httpx.Response(200, json={"data": [_movie()]})
        return httpx.Response(200, json={"data": [_movie_metadata()]})

    async def scenario():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            wanted = await main.get_wanted_movies(client, "http://bazarr", "key")
            metadata = await main.get_movies_metadata(client, "http://bazarr", "key", movie_ids=[7])
            return wanted, metadata

    wanted, metadata = asyncio.run(scenario())

    assert wanted[0].radarr_id == 7
    assert metadata[0].radarr_id == 7
    assert requests[0].url.path == "/api/movies/wanted"
    assert requests[0].url.params["start"] == "0"
    assert requests[0].url.params["length"] == "-1"
    assert requests[1].url.path == "/api/movies"
    assert requests[1].url.params.get_list("radarrid[]") == ["7"]


def test_scan_wanted_handles_failed_and_empty_fetches():
    async def failed_fetch():
        return None

    async def empty_fetch():
        return []

    async def scenario():
        await main._scan_wanted(None, "http://bazarr", "key", "movies", failed_fetch())
        await main._scan_wanted(None, "http://bazarr", "key", "episodes", empty_fetch())

    asyncio.run(scenario())
    assert main.task_queue.unfinished_tasks == 0


def test_movie_scan_queues_movie_translation():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/movies/wanted":
            return httpx.Response(200, json={"data": [_movie()]})
        assert request.url.path == "/api/movies"
        return httpx.Response(200, json={"data": [_movie_metadata()]})

    async def scenario():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            await main.scan_and_process_movies(client, "http://bazarr", "key")

    asyncio.run(scenario())

    assert main.task_queue.unfinished_tasks == 1
    task = main.task_queue.q[0]
    assert task.video_id == 7
    assert task.is_serie is False


def test_series_and_movies_share_one_budget():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/episodes/wanted":
            return httpx.Response(200, json={"data": [_episode()]})
        if request.url.path == "/api/episodes":
            return httpx.Response(200, json={"data": [_episode_metadata()]})
        if request.url.path == "/api/movies/wanted":
            return httpx.Response(200, json={"data": [_movie()]})
        assert request.url.path == "/api/movies"
        return httpx.Response(200, json={"data": [_movie_metadata()]})

    async def scenario():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            budget = main.ScanBudget(1)
            await main.scan_and_process_series(client, "http://bazarr", "key", budget)
            await main.scan_and_process_movies(client, "http://bazarr", "key", budget)
            return budget

    budget = asyncio.run(scenario())

    assert budget.used == 1
    assert main.task_queue.unfinished_tasks == 1
    assert main.task_queue.q[0].is_serie is True


def test_malformed_wanted_entry_does_not_block_valid_entries():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/episodes/wanted":
            return httpx.Response(200, json={"data": [{"sonarrSeriesId": 1}, _episode(11)]})
        assert request.url.path == "/api/episodes"
        return httpx.Response(200, json={"data": [_episode_metadata(11)]})

    async def scenario():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            await main.scan_and_process_series(client, "http://bazarr", "key")

    asyncio.run(scenario())

    assert main.task_queue.unfinished_tasks == 1
    assert main.task_queue.q[0].video_id == 11
