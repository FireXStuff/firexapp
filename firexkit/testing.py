from __future__ import annotations

import contextlib
import dataclasses
import math
import time
from collections.abc import Callable, Iterable, Iterator
from typing import Any, ClassVar, TypeVar
from uuid import uuid4

import celery._state
import celery.states
from celery import Celery

from firexapp.engine.default_celery_config import FxEnvVars
from firexkit.firex_celery import FireXCelery
from firexkit.result import FxAsyncResult

_ResultT = TypeVar("_ResultT")


def ut_celery_app(*args, **kwargs) -> FireXCelery:
    kwargs["set_as_current"] = False
    kwargs.setdefault("fx_env", FxEnvVars.create_no_task_exec_fx_env())
    return FireXCelery(*args, **kwargs)


@contextlib.contextmanager
def ut_isolate_shared_tasks() -> Iterator[None]:
    """
    Stop tasks defined in this context from being recreated on each app finalized later.

    @app.task defaults to shared=True, which registers a process-wide callback that
    recreates the task on each app finalized later, e.g. firexapp.engine.celery.app
    the first time its tasks are read. ut_celery_app's set_as_current=False doesn't
    prevent that. Unless each test's tasks are dropped when it ends, a task one test
    deliberately defines badly raises in whichever unrelated test next finalizes an
    app, and a stand-in a test registers under a real task's name shows up there too.
    """
    saved = set(celery._state._on_app_finalizers)
    try:
        yield
    finally:
        celery._state._on_app_finalizers.clear()
        celery._state._on_app_finalizers.update(saved)


class MockFxAsyncResult(FxAsyncResult):
    def __init__(
        self,
        result: Any = None,
        *,
        state: Any = None,
        successful: bool = True,
        children: Iterable[MockFxAsyncResult] | None = None,
        parent: MockFxAsyncResult | None = None,
        name: str | None = "mock_service",
        id: str | None = None,
        app: Celery | None = None,
    ):
        super().__init__(
            id=id or str(uuid4()), app=app or ut_celery_app(), parent=parent
        )
        self._state = state
        self._result = result
        self._successful = successful
        self._children = list(children or [])
        self._name = name

    @classmethod
    def set_heritage(cls, parent: MockFxAsyncResult, child: MockFxAsyncResult) -> None:
        child.parent = parent
        parent._children.append(child)

    @property
    def state(self):
        return self._state() if callable(self._state) else self._state

    @property
    def result(self):
        return self._result() if callable(self._result) else self._result

    @property
    def name(self):
        return self._name

    def _get_task_meta(self):
        return {"children": self._children}

    def successful(self):
        return self._successful


class UtClient:
    """
    Stand-in for the broker's redis client that keeps everything in memory.

    Only the operations FireX actually issues are implemented, and only for
    string/bytes values, which are stored (and handed back) encoded the way
    redis does. Every operation is counted, so a test can assert on how much
    broker traffic the code under test produced via :meth:`call_count`.
    """

    def __init__(self):
        self._store = {}
        self._expiries = {}
        self._call_counts = {}

    def call_count(self, name):
        return self._call_counts.get(name, 0)

    def _inc_count(self, name):
        try:
            self._call_counts[name] += 1
        except KeyError:
            self._call_counts[name] = 1

    @staticmethod
    def _encode(v):
        # as redis' own client does, minus its errors for other types.
        if isinstance(v, bytes):
            return v
        if isinstance(v, (int, float)) and not isinstance(v, bool):
            return repr(v).encode()
        return v.encode()

    def _drop_if_expired(self, encoded_key):
        """Redis drops an expired key lazily, when something next asks for it."""
        deadline = self._expiries.get(encoded_key)
        if deadline is not None and deadline <= time.monotonic():
            self._store.pop(encoded_key, None)
            del self._expiries[encoded_key]

    def get(self, key):
        self._inc_count("get")
        encoded_key = self._encode(key)
        self._drop_if_expired(encoded_key)
        try:
            return self._store[encoded_key]
        except KeyError:
            return None

    def set(self, key, value, ex=None):
        self._inc_count("set")
        encoded_key = self._encode(key)
        self._store[encoded_key] = self._encode(value)
        # redis discards any time to live the key had when it is set again,
        # unless this set carries one of its own.
        if ex is None:
            self._expiries.pop(encoded_key, None)
        else:
            self._expiries[encoded_key] = time.monotonic() + ex
        return True

    def expire(self, key, seconds):
        """Give a key a time to live, reporting whether there was a key to give it to.

        A time to live that has already run out deletes the key outright,
        as redis does rather than leaving it to be reaped later.
        """
        self._inc_count("expire")
        encoded_key = self._encode(key)
        self._drop_if_expired(encoded_key)
        if encoded_key not in self._store:
            return False
        if seconds <= 0:
            del self._store[encoded_key]
            self._expiries.pop(encoded_key, None)
        else:
            self._expiries[encoded_key] = time.monotonic() + seconds
        return True

    def ttl(self, key):
        """Seconds left on a key, with redis's two sentinels.

        -2 for a key that isn't there (or whose time to live has run out), and
        -1 for one that is there with no time to live set.
        """
        self._inc_count("ttl")
        encoded_key = self._encode(key)
        self._drop_if_expired(encoded_key)
        if encoded_key not in self._store:
            return -2
        deadline = self._expiries.get(encoded_key)
        if deadline is None:
            return -1
        return math.ceil(deadline - time.monotonic())

    def incr(self, key):
        self._inc_count("incr")
        encoded_key = self._encode(key)
        value = int(self._store.get(encoded_key, b"0")) + 1
        self._store[encoded_key] = self._encode(str(value))
        return value

    def mget(self, keys):
        self._inc_count("mget")
        encoded_keys = [self._encode(key) for key in keys]
        for encoded_key in encoded_keys:
            self._drop_if_expired(encoded_key)
        return [self._store.get(encoded_key) for encoded_key in encoded_keys]

    def rpush(self, key, value):
        self._inc_count("rpush")
        values = self._store.setdefault(self._encode(key), [])
        values.append(self._encode(value))
        return len(values)

    def lrange(self, key, start, end):
        self._inc_count("lrange")
        values = self._store.get(self._encode(key), [])
        return values[start:] if end == -1 else values[start : end + 1]

    def sadd(self, key, *members):
        self._inc_count("sadd")
        values = self._store.setdefault(self._encode(key), set())
        encoded = {self._encode(m) for m in members}
        # redis reports how many members this added, so re-adding one counts as none.
        added = len(encoded - values)
        values |= encoded
        return added

    def smembers(self, key):
        self._inc_count("smembers")
        return set(self._store.get(self._encode(key), set()))

    def sismember(self, key, member):
        self._inc_count("sismember")
        return self._encode(member) in self._store.get(self._encode(key), set())

    def hget(self, key, subkey):
        self._inc_count("hget")
        try:
            return self._store[self._encode(key)][self._encode(subkey)]
        except KeyError:
            return None

    def hgetall(self, key):
        self._inc_count("hgetall")
        try:
            return self._store[self._encode(key)]
        except KeyError:
            return None

    def setnx(self, key, value):
        self._inc_count("setnx")
        encoded_key = self._encode(key)
        self._drop_if_expired(encoded_key)
        if encoded_key in self._store:
            return False

        self._store[encoded_key] = self._encode(value)
        return True

    def hmset(self, key, d):
        self._inc_count("hmset")
        d_en = {self._encode(k): self._encode(v) for k, v in d.items()}

        try:
            self._store[self._encode(key)] |= d_en
        except KeyError:
            self._store[self._encode(key)] = d_en

        return True

    def hset(self, key, member, val):
        self._inc_count("hset")
        fields = self._store.setdefault(self._encode(key), {})
        encoded_member = self._encode(member)
        # redis reports how many fields this added, so overwriting one counts as none.
        added = int(encoded_member not in fields)
        fields[encoded_member] = self._encode(val)
        return added

    def hsetnx(self, key, member, val):
        self._inc_count("hsetnx")

        if self._encode(key) not in self._store:
            self._store[self._encode(key)] = {}

        if self._encode(member) in self._store[self._encode(key)]:
            return False

        self._store[self._encode(key)][self._encode(member)] = self._encode(val)
        return True

    def hdel(self, key, *members):
        self._inc_count("hdel")
        fields = self._store.get(self._encode(key), {})
        return sum(
            fields.pop(self._encode(member), None) is not None for member in members
        )

    def delete(self, key):
        self._inc_count("delete")
        encoded_key = self._encode(key)
        self._expiries.pop(encoded_key, None)
        del self._store[encoded_key]

    def reset(self):
        self._store.clear()
        self._expiries.clear()
        self._call_counts.clear()

    @property
    def backend(self):
        return self

    @property
    def client(self):
        return self


@dataclasses.dataclass
class UtBackend:
    """Stand-in for the celery result backend, storing to a :class:`UtClient`."""

    client: UtClient

    thread_safe: bool = True
    max_retries: int = 0

    READY_STATES: ClassVar[frozenset[str]] = celery.states.READY_STATES
    task_keyprefix: ClassVar[str] = "celery-task-meta-"

    def remove_pending_result(self, _):
        pass

    # Mirrors celery.backends.redis.RedisBackend.get()/set(), which delegate
    # to self.client directly (not through self.backend.client.*). Production
    # code (e.g. FireXCelery.set_attr_in_conf_and_backend()) calls
    # self.backend.get()/self.backend.set() the same way.
    def get(self, key):
        return self.client.get(key)

    def set(self, key, value):
        return self.client.set(key, value)

    def incr(self, key):
        return self.client.incr(key)

    def get_key_for_task(self, task_id: str) -> str:
        return self.task_keyprefix + task_id

    def _get_task_meta_for(self, task_id: str) -> dict[str, object]:
        """Expose the state-only store as Celery's result metadata.

        Celery checks this before recording a lost worker as a failure, since
        the task may already have stored SUCCESS. Missing entries are PENDING,
        just as they are in RedisBackend. This stand-in does not store results.
        """
        state = self.client.get(self.get_key_for_task(task_id))
        return {
            "task_id": task_id,
            "status": state.decode() if state is not None else celery.states.PENDING,
            "result": None,
        }

    def _ensure_retryable(
        self,
        func: Callable[..., _ResultT],
        *args: object,
        fallback_exc: Callable[[str | None], Exception] | None = None,
        fallback_msg: str | None = None,
        max_retries: float | None = None,
        **kwargs: object,
    ) -> _ResultT:
        """Run a backend operation, without retrying in-memory store failures.

        Consume Celery's retry-policy options rather than passing them to the
        operation. Like a real backend with retries disabled, return its result
        or propagate its original exception; an error must not look like a
        successful lookup of a missing result.
        """
        return func(*args, **kwargs)

    # Mirror celery.backends.base.Backend's, through which a worker's controlling
    # process records how a task ended when the task's own process couldn't (e.g.
    # because it was killed). Only the state is kept.
    def mark_as_failure(self, task_id: str, *_args, store_result=True, **_kwargs):
        if store_result:
            self.client.set(self.get_key_for_task(task_id), celery.states.FAILURE)

    def mark_as_revoked(self, task_id: str, *_args, store_result=True, **_kwargs):
        if store_result:
            self.client.set(self.get_key_for_task(task_id), celery.states.REVOKED)

    # Mirrors celery.backends.base.BaseKeyValueStoreBackend, whose forget()
    # deletes the task's meta entry: with nothing left to read the task's
    # state back from, it reads as PENDING again.
    def forget(self, task_id: str):
        try:
            self.client.delete(self.get_key_for_task(task_id))
        except KeyError:
            # redis deletes what is there and says how much that was, rather
            # than complaining about a key that was never stored.
            pass


def ut_backed_celery_app(*args, **kwargs) -> FireXCelery:
    """A :func:`ut_celery_app` whose backend stores to memory instead of redis."""
    app = ut_celery_app(*args, **kwargs)
    # the app is built for a single test, so there's nothing to restore afterwards.
    app._backend = UtBackend(UtClient())
    return app
