from collections import deque
import threading
from typing import Optional


class UniqueQueue:
    """
    A thread-safe FIFO queue that drops duplicate items.

    An item is a duplicate when key_fn(item) was already seen and has not
    been released via done() yet. None is reserved as a shutdown sentinel:
    it bypasses deduplication and is returned by get() as-is so that
    workers can exit cleanly and overtake queued real items. Real items must
    be retrieved with get() before done() releases them.
    """

    def __init__(self, key_fn):
        self.q = deque()
        self.seen = set()
        self.lock = threading.Lock()
        self.not_empty = threading.Condition(self.lock)
        self.key_fn = key_fn
        self._in_progress = set()
        self._unfinished = 0

    def put(self, item) -> bool:
        """Enqueue an item and return False when it was deduplicated."""
        with self.not_empty:
            if item is None:
                self.q.appendleft(item)
                self.not_empty.notify()
                return True
            key = self.key_fn(item)
            if key in self.seen:
                return False
            self.q.append(item)
            self.seen.add(key)
            self._unfinished += 1
            self.not_empty.notify()
            return True

    def get(self):
        with self.not_empty:
            while not self.q:
                self.not_empty.wait()
            item = self.q.popleft()
            if item is not None:
                self._in_progress.add(self.key_fn(item))
            return item

    def done(self, item):
        if item is None:
            return
        key = self.key_fn(item)
        with self.not_empty:
            if key not in self._in_progress:
                return
            self._in_progress.remove(key)
            self.seen.discard(key)
            self._unfinished -= 1
            if self._unfinished == 0:
                self.not_empty.notify_all()

    def check_key(self, key):
        """
        Return True when a task with this key is queued or currently being
        processed (i.e. not yet released via done()).
        """
        with self.lock:
            return key in self.seen

    @property
    def unfinished_tasks(self) -> int:
        with self.lock:
            return self._unfinished

    def join(self, timeout: Optional[float] = None) -> bool:
        """Wait until all real items are done; return False on timeout."""
        with self.not_empty:
            return self.not_empty.wait_for(lambda: self._unfinished == 0, timeout)
