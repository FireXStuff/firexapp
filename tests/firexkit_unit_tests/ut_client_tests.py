from unittest import TestCase, mock

import pytest
from celery.exceptions import BackendGetMetaError
from celery.states import FAILURE, PENDING, REVOKED, STARTED, SUCCESS
from redis.connection import Encoder

from firexkit.testing import UtBackend, UtClient

# What redis-py sends redis for a value, and so what redis hands back for it.
_REDIS_ENCODER = Encoder(
    encoding="utf-8",
    encoding_errors="strict",
    decode_responses=False,
)


@pytest.mark.parametrize(
    "value",
    [b"36000", "36000", 36000, 2422892.0002548695, "naïve"],
    ids=["bytes", "str", "int", "float", "non-ascii"],
)
def test_set_stores_what_redis_would(value):
    client = UtClient()

    client.set("key", value)

    assert client.get("key") == _REDIS_ENCODER.encode(value)


@pytest.mark.parametrize(
    "stored_state", [None, PENDING, STARTED, SUCCESS, FAILURE, REVOKED]
)
def test_backend_reads_stored_state_as_task_metadata(stored_state: str | None) -> None:
    client = UtClient()
    backend = UtBackend(client)
    if stored_state is not None:
        client.set(backend.get_key_for_task("task-id"), stored_state)

    assert backend._get_task_meta_for("task-id") == {
        "task_id": "task-id",
        "status": stored_state if stored_state is not None else PENDING,
        "result": None,
    }


def test_backend_retry_helper_forwards_only_operation_arguments() -> None:
    backend = UtBackend(UtClient())
    calls: list[tuple[str, int]] = []

    def operation(task_id: str, *, marker: int) -> str:
        calls.append((task_id, marker))
        return task_id

    assert backend.max_retries == 0
    assert (
        backend._ensure_retryable(
            operation,
            "task-id",
            marker=1,
            fallback_exc=ValueError,
            fallback_msg="metadata lookup failed",
            max_retries=3,
        )
        == "task-id"
    )
    assert calls == [("task-id", 1)]


def test_backend_retry_helper_does_not_retry_or_swallow_errors() -> None:
    backend = UtBackend(UtClient())
    calls: list[str] = []

    def operation(*, task_id: str) -> None:
        calls.append(task_id)
        raise RuntimeError("metadata lookup failed")

    with pytest.raises(RuntimeError, match="metadata lookup failed"):
        backend._ensure_retryable(
            operation,
            task_id="task-id",
            fallback_exc=ValueError,
            fallback_msg="replacement error",
            max_retries=3,
        )

    assert calls == ["task-id"]


class UtBackendTests(TestCase):
    def test_lookup_errors_are_not_disguised_as_missing_results(self):
        backend = UtBackend(UtClient())
        failure = RuntimeError("store unavailable")

        with (
            mock.patch.object(backend.client, "get", side_effect=failure) as get,
            self.assertRaises(RuntimeError) as raised,
        ):
            backend._ensure_retryable(
                backend._get_task_meta_for,
                task_id="task-id",
                fallback_exc=BackendGetMetaError,
                fallback_msg="failed to get meta",
                max_retries=3,
            )

        self.assertIs(raised.exception, failure)
        get.assert_called_once_with(backend.get_key_for_task("task-id"))
