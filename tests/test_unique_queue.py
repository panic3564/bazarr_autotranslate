from unique_queue import UniqueQueue


def test_put_deduplicates_until_done():
    queue = UniqueQueue(key_fn=lambda item: item)
    assert queue.put("a") is True
    assert queue.put("a") is False
    assert len(queue.q) == 1

    assert queue.get() == "a"
    queue.done("a")
    assert queue.put("a") is True
    assert len(queue.q) == 1


def test_none_bypasses_deduplication():
    queue = UniqueQueue(key_fn=lambda item: str(item))
    queue.put(None)
    queue.put(None)
    assert len(queue.q) == 2
    assert queue.get() is None
    assert queue.get() is None
    assert queue.join(timeout=0) is True


def test_done_is_idempotent_for_unknown_keys():
    queue = UniqueQueue(key_fn=lambda item: item)
    queue.done("never-seen")
    queue.put("a")
    assert queue.get() == "a"
    queue.done("a")
    queue.done("a")
    assert queue.unfinished_tasks == 0


def test_done_before_get_does_not_release_the_item():
    queue = UniqueQueue(key_fn=lambda item: item)
    queue.put("a")
    queue.done("a")
    assert queue.check_key("a") is True
    assert queue.unfinished_tasks == 1
    assert queue.get() == "a"
    queue.done("a")
    assert queue.check_key("a") is False


def test_check_key_reports_queued_and_in_progress_items():
    queue = UniqueQueue(key_fn=lambda item: item)
    assert queue.check_key("a") is False
    queue.put("a")
    assert queue.check_key("a") is True
    assert queue.get() == "a"
    assert queue.check_key("a") is True
    queue.done("a")
    assert queue.check_key("a") is False


def test_join_tracks_queued_and_in_progress_items():
    queue = UniqueQueue(key_fn=lambda item: item)
    assert queue.join(timeout=0) is True
    queue.put("a")
    assert queue.join(timeout=0) is False
    assert queue.get() == "a"
    assert queue.join(timeout=0) is False
    queue.done("a")
    assert queue.join(timeout=0) is True


def test_shutdown_sentinel_overtakes_queued_items():
    queue = UniqueQueue(key_fn=lambda item: item)
    queue.put("a")
    queue.put(None)
    assert queue.get() is None
    assert queue.get() == "a"
    queue.done("a")
    assert queue.join(timeout=0) is True
