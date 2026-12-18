import time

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
    monkeypatch.setattr(main, "dry_run", False)
    monkeypatch.setattr(main, "requeue_cooldown", 0)
    monkeypatch.setattr(main, "retry_backoff", 0)
    monkeypatch.setattr(main, "max_retries", 3)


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


def test_dry_run_does_not_queue(monkeypatch):
    monkeypatch.setattr(main, "dry_run", True)
    queued = main.queue_subtitles_for_translation([_task()])
    assert queued == 1
    assert len(main.task_queue.q) == 0


def test_queueing_enqueues_the_task():
    task = _task()
    queued = main.queue_subtitles_for_translation([task])
    assert queued == 1
    assert main.task_queue.q[0] is task
    assert main.task_queue.check_key(_key(task)) is True


def test_recently_completed_translation_is_not_requeued(monkeypatch):
    monkeypatch.setattr(main, "requeue_cooldown", 300)
    task = _task()
    main.recent_completions[_key(task)] = time.monotonic()
    queued = main.queue_subtitles_for_translation([task])
    assert queued == 0
    assert main.task_queue.unfinished_tasks == 0


def test_exceeded_retries_skip_the_task():
    task = _task()
    main.failure_counts[_key(task)] = 3
    queued = main.queue_subtitles_for_translation([task])
    assert queued == 0
    assert main.task_queue.unfinished_tasks == 0


def test_retry_backoff_delays_requeueing(monkeypatch):
    monkeypatch.setattr(main, "retry_backoff", 300)
    task = _task()
    key = _key(task)
    main.failure_counts[key] = 2
    main.failure_times[key] = time.monotonic() - 301
    assert main.queue_subtitles_for_translation([task]) == 0

    main.failure_times[key] = time.monotonic() - 601
    assert main.queue_subtitles_for_translation([task]) == 1


def test_retry_backoff_can_be_disabled(monkeypatch):
    monkeypatch.setattr(main, "retry_backoff", 0)
    task = _task()
    key = _key(task)
    main.failure_counts[key] = 1
    main.failure_times[key] = time.monotonic()
    assert main.queue_subtitles_for_translation([task]) == 1


def test_budget_caps_the_number_of_queued_translations():
    budget = main.ScanBudget(1)
    queued = main.queue_subtitles_for_translation([_task(10), _task(11)], budget)
    assert queued == 1
    assert budget.used == 1
    assert main.task_queue.unfinished_tasks == 1
    assert main.task_queue.q[0].video_id == 10


def test_exhausted_budget_defers_all_matches():
    budget = main.ScanBudget(1)
    budget.consume(1)
    assert main.queue_subtitles_for_translation([_task()], budget) == 0
    assert main.task_queue.unfinished_tasks == 0


def test_filtered_task_does_not_consume_budget(monkeypatch):
    monkeypatch.setattr(main, "requeue_cooldown", 300)
    cooling_down = _task(10)
    eligible = _task(11)
    main.recent_completions[_key(cooling_down)] = time.monotonic()
    budget = main.ScanBudget(1)

    queued = main.queue_subtitles_for_translation([cooling_down, eligible], budget)

    assert queued == 1
    assert budget.used == 1
    assert main.task_queue.q[0] is eligible


def test_deduplicated_task_is_not_counted_or_charged_to_budget():
    task = _task()
    main.task_queue.put(task)
    budget = main.ScanBudget(1)

    queued = main.queue_subtitles_for_translation([task], budget)

    assert queued == 0
    assert budget.used == 0
    assert main.task_queue.unfinished_tasks == 1
