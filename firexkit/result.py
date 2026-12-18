from __future__ import annotations

import contextlib
import dataclasses
import time
import uuid
import weakref
from collections import deque, namedtuple
from collections.abc import Callable, Generator, Iterable, Iterator, Sequence
from pprint import pformat
from typing import (
    Any,
    ClassVar,
    Generic,
    TypeVar,
)

import vine
from celery._state import get_current_task
from celery.local import PromiseProxy
from celery.result import AsyncResult
from celery.states import FAILURE, PENDING, RECEIVED, RETRY, REVOKED, STARTED, SUCCESS
from celery.utils.log import get_task_logger

import firexkit.broker
from firexkit import inspect as fx_inspect
from firexkit.firex_worker import FxWorkerHostName
from firexkit.run_time import (
    RunTimeReserve,
    describe_wait,
    resolve_remaining_wait,
)

RETURN_KEYS_KEY = "__task_return_keys"
DYNAMIC_RETURN = "__DYNAMIC_RETURN__"

RUN_RESULTS_NAME = "chain_results"
RUN_UNSUCCESSFUL_NAME = "unsuccessful_services"

logger = get_task_logger(__name__)

_CHECK_TASK_WORKER_FREQ = 600
_ZOMBIE_CHECK_FAILURES_LIMIT = 3
_SLEEP_BETWEEN_ITERATIONS = 0.05
# Somewhat long in case a task does work when revoked, like killing a child run it launched.
_REVOKED_CHAIN_SETTLE_WAIT = 5 * 60

# Each pass of ManyFxAsyncResults.get_as_completed checks every result still waited
# on, so the time between passes backs off faster than a single result's wait does,
# to keep down the broker traffic of waiting on many results.
_AS_COMPLETED_FIRST_POLL_WAIT = 0.1
_AS_COMPLETED_POLL_WAIT_GROWTH = 1.1
_AS_COMPLETED_MAX_POLL_WAIT = 5

# Not a celery state: the terminal state of a result whose results were forgotten
# (see FxAsyncResult.fx_is_ready), since there is nothing left to say how it ended.
FORGOTTEN = "FORGOTTEN"


class ReturnsCodingException(Exception):
    pass


class FireXResults:
    @staticmethod
    def is_prev_task_result(value: Any) -> bool:
        if isinstance(value, dict) and (chain_depth := value.get("chain_depth")):
            return isinstance(chain_depth, int) and chain_depth > 1
        return False

    @classmethod
    def task_returns_to_tuple(
        cls,
        return_keys: tuple[str, ...],
        result: Any,
    ) -> tuple[Any, ...]:
        results_tuple: tuple[Any, ...]
        if not return_keys and result in [None, {}]:
            # FIXME: should print error on no returns keys with returns.
            results_tuple = ()
        elif (
            # handle named tuples, they are a result, not all the results
            (type(result) != tuple and isinstance(result, tuple))
            # handle case of singular result
            or not isinstance(result, tuple)
        ):
            results_tuple = (result,)
        else:
            results_tuple = result

        return results_tuple

    @classmethod
    def convert_result_tuple_to_dict(
        cls,
        return_keys: tuple[str, ...],
        results_tuple: tuple[Any, ...],
    ) -> dict[str, Any]:

        if len(return_keys) != len(results_tuple):
            raise ReturnsCodingException(
                f"Expected return keys {return_keys} (length {len(return_keys)}) in service results, "
                f"but found length: {len(results_tuple)}: {results_tuple}"
            )

        # time to process the multiple return values
        flat_results: dict[str, Any] = {}
        for k, v in zip(return_keys, results_tuple):
            if k == DYNAMIC_RETURN:
                if v:
                    if not isinstance(v, dict):
                        raise TypeError(
                            f"The value of the dynamic returns {k} must be a dictionary."
                            f"Current return value {v} is of type {type(v).__name__}"
                        )
                    flat_results.update(v)
            else:
                flat_results[k] = v

        # Inject into the results the RETURN_KEYS
        if flat_results:
            flat_results[RETURN_KEYS_KEY] = tuple(flat_results.keys())
        return flat_results

    @staticmethod
    def returns(*args):
        """The decorator is used to allow us to specify the keys of the
        dict that the task returns.

        This is used only to signal to the user the inputs and outputs
        of a task, and deduce what arguments are required for a chain.
        """
        if not args:
            raise ReturnsCodingException("@returns cannot be empty")
        if len(args) != len(set(args)):
            raise ReturnsCodingException("@returns cannot contain duplicate keys")

        def decorator(func):
            if type(func) is PromiseProxy:
                raise ReturnsCodingException(
                    "@returns must be applied to a function (before @app.task)"
                )

            # Store the arguments of the decorator as a function attribute
            undecorated = func
            while wrapped := getattr(undecorated, "__wrapped__", None):
                undecorated = wrapped
            undecorated._decorated_return_keys = args

            return func

        return decorator


_DEFAULT_AR_QUERY_TIMEOUT = 15 * 60
_DEFAULT_AR_RETRY_DELAY = 1


WaitLoopCallBack = namedtuple("WaitLoopCallBack", ["func", "frequency", "kwargs"])

ARR = TypeVar("ARR")
R = TypeVar("R")


class FxAsyncResult(AsyncResult, Generic[ARR]):
    # Every live instance, tracked only if enable_ar_tracking is set.
    # Values are weak so that tracking doesn't pin every result for the whole run.
    _TRACKED_ARS: ClassVar[weakref.WeakValueDictionary[int, FxAsyncResult] | None] = (
        None
    )

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)

        self._fx_name: str | None = None
        self._fx_parent: FxAsyncResult | None = None
        self._fx_queue: str | None = None
        self._fx_terminal_state: str | None = None
        self._fx_seen_queue: str | None = None
        self._fx_hostname: str | None = None

        # This is the parent if the AR is part of a chain,
        # it is not the parent task the caused this AR to be created.
        self.parent: FxAsyncResult | None
        self.children: Iterable[FxAsyncResult] | None

        # AsyncResult objects cannot be in memory after the broker (i.e. backend) shutdowns, otherwise errors are
        # produced when they are garbage collected. We therefore track AsyncResults so
        # that disable_all_ar_backends can disable their references to the backend.
        if FxAsyncResult._TRACKED_ARS is not None:
            FxAsyncResult._TRACKED_ARS[id(self)] = self

        from firexkit.firex_celery import FireXCelery

        self.app: FireXCelery

    @classmethod
    def enable_ar_tracking(cls):
        if cls._TRACKED_ARS is None:
            cls._TRACKED_ARS = weakref.WeakValueDictionary()

    @classmethod
    def disable_all_ar_backends(cls):
        # Materialise first: a WeakValueDictionary can shrink mid-iteration whenever a
        # tracked result happens to be collected.
        for ar in list((cls._TRACKED_ARS or {}).values()):
            ar.backend = None

    def fx_get_name(
        self,
        timeout: int = _DEFAULT_AR_QUERY_TIMEOUT,
        retry_delay: int = _DEFAULT_AR_RETRY_DELAY,
    ) -> str | None:
        if self._fx_name is None and (
            b_name := self.fx_backend_get_name(
                default="",
                timeout=timeout,
                retry_delay=retry_delay,
            )
        ):
            self._fx_name = b_name
        return self._fx_name

    def fx_logging_name(self) -> str:
        return f"{self.fx_backend_get_name('') or ''}[{self.id}]"

    def fx_get_hostname(self) -> str | None:
        if self._fx_hostname is None:
            info = firexkit.broker.handle_broker_timeout(lambda r: r.info, args=(self,))
            try:
                # NOTE: if the task completes after the check for state right above but before the call
                # to handle_broker_timeout(), the type of 'info' is whatever the task returned, not the internal
                # Celery dictionary we want. It can be an exception, or even a dictionary with a random 'hostname'.
                # In the latter case _is_worker_alive() will return False, but since we retry _is_worker_alive() that
                # should be fine -- this timing issue cannot happen twice for the same task.
                self._fx_hostname = info.get("hostname")
            except AttributeError:
                pass
        return self._fx_hostname

    def firex_serializable(self) -> str:
        if self.failed() and (task_name := self.fx_get_name()):
            if isinstance(self.result, Exception):
                failure = first_non_chain_interrupted_exception(self.result)
            else:
                failure = self.result
            return f"{task_name.split('.')[-1]} failed: {failure}"
        return repr(self)

    def _fx_get_backend_attr(
        self,
        key_name: str,
        timeout: int,
        retry_delay: int,
        default: str = "",
    ) -> str:
        try:
            return self.app.backend_hget_task_attr(
                self.id,
                key_name,
                timeout=timeout,
                retry_delay=retry_delay,
            )
        except AttributeError:
            return default

    def fx_backend_get_name(
        self,
        default=None,
        timeout: int = _DEFAULT_AR_QUERY_TIMEOUT,
        retry_delay: int = _DEFAULT_AR_RETRY_DELAY,
    ) -> str:
        # we have bugs around task names and its
        # tough to know what part is the workaround
        # and what part is the bug
        if default is None:
            default = self.id
        backend_name = self._fx_get_backend_attr(
            "name",
            default=default,
            timeout=timeout,
            retry_delay=retry_delay,
        )
        if not self._fx_name and backend_name != self.id:
            self._fx_name = backend_name
        return backend_name

    def fx_get_queue(self) -> str:
        if self._fx_queue is None:
            try:
                for r in self.get_chain_ancestors():
                    if queue := r._fx_get_backend_attr(
                        "queue",
                        timeout=_DEFAULT_AR_QUERY_TIMEOUT,
                        retry_delay=_DEFAULT_AR_RETRY_DELAY,
                    ):
                        self._fx_queue = queue
                        return self._fx_queue
            except AttributeError:
                logger.exception("Task queue info not supported for this broker")

        return self._fx_queue or ""

    def get_chain_head(self) -> FxAsyncResult:
        return list(self.get_chain_ancestors())[-1]

    def fx_seen_queue(self) -> bool:
        # use this when checking alive, including RECEIVED
        if not (task_queue := self.fx_get_queue()):
            logger.debug(
                f"Cannot get task queue for {self.fx_logging_name()}; assuming task is alive."
            )
            return False

        if not self.app.backend.client.sismember(
            firexkit.broker.FX_QUEUES_KEY,
            task_queue,
        ):
            logger.debug(
                f'Queue "{task_queue}" for {self.fx_logging_name()} not seen yet; assuming task is alive.'
            )
            return False
        return True

    def fx_get_parent(
        self,
        timeout: int = _DEFAULT_AR_QUERY_TIMEOUT,
        retry_delay: int = _DEFAULT_AR_RETRY_DELAY,
    ) -> FxAsyncResult | None:
        if self._fx_parent is None:
            self._fx_parent = firexkit.broker.handle_broker_timeout(
                getattr,
                args=(self, "parent"),
                timeout=timeout,
                retry_delay=retry_delay,
            )
        return self._fx_parent

    def fx_is_running(self, timeout: float = _DEFAULT_AR_QUERY_TIMEOUT) -> bool:
        return self.app.task_id_has_prerun(
            self.id, timeout=timeout
        ) and not self.app.task_id_has_postrun(self.id, timeout=timeout)

    def _fx_has_settled(self) -> bool:
        # A revoked task's postrun can come before or after the worker stores
        # REVOKED, so a task that started has settled only once both are visible.
        if not self.app.task_id_has_prerun(self.id):
            return True
        return self.app.task_id_has_postrun(self.id) and self.fx_is_ready()

    def fx_chain_has_settled(self) -> bool:
        """Whether every task in this result's chain that started has stopped running
        and stored how it ended."""
        return all(ar._fx_has_settled() for ar in self.get_chain_ancestors())

    def fx_get_state(
        self,
        timeout: int = _DEFAULT_AR_QUERY_TIMEOUT,
        retry_delay: int = _DEFAULT_AR_RETRY_DELAY,
    ) -> str:
        return (
            self._fx_terminal_state
            or firexkit.broker.handle_broker_timeout(
                getattr,
                args=(self, "state"),
                timeout=timeout,
                retry_delay=retry_delay,
            )
            or ""
        )

    def fx_is_revoked(self) -> bool:
        return self.fx_get_state() == REVOKED

    def fx_is_ready(
        self,
        timeout: int = _DEFAULT_AR_QUERY_TIMEOUT,
    ) -> bool:
        if self._fx_terminal_state is not None:
            return True
        state = self.fx_get_state(timeout=timeout)
        if state in self.backend.READY_STATES:
            self._fx_terminal_state = state
            return True
        # Forgetting deletes the entry the state is read back from, so a forgotten
        # result reads as PENDING for good and would otherwise never become ready.
        # Only PENDING is checked, sparing results that are still running the query.
        if state == PENDING and self.fx_is_forgotten():
            self._fx_terminal_state = FORGOTTEN
            return True
        return False

    @contextlib.contextmanager
    def update_parent_task_blocked_states(self):
        # The blocked task is the one doing the waiting: the currently executing
        # task. Sending through it keeps the uuid and hostname consistent with the
        # events celery itself emits for that worker, instead of guessing the
        # waiter from this result's stored parent and labelling the event with
        # either the child's worker or a bare machine hostname.
        current_task = get_current_task()
        if current_task is None or not current_task.request.id or self.fx_is_ready():
            yield
            return

        current_task.send_event("task-blocked")
        try:
            yield
        finally:
            try:
                current_task.send_event("task-unblocked")
            # Unblocking is cleanup and must not replace the original exception.
            except Exception:
                logger.debug(
                    "Failed to send task-unblocked cleanup event", exc_info=True
                )

    def _handle_broker_timeout(
        self,
        callable_func: Callable[..., R],
        args: tuple[Any, ...] = (),
        timeout=_DEFAULT_AR_QUERY_TIMEOUT,
        retry_delay=_DEFAULT_AR_RETRY_DELAY,
    ) -> R:
        return firexkit.broker.handle_broker_timeout(
            callable_func,
            args=args,
            timeout=timeout,
            retry_delay=retry_delay,
        )

    def get_chain_ancestors(
        self,
        max_parent_id: str | None = None,
    ) -> Generator[FxAsyncResult, None, None]:
        parent: FxAsyncResult | None = self
        seen_ids: set[str] = set()
        while (
            parent
            and parent.id not in seen_ids
            and (max_parent_id is None or parent.id != max_parent_id)
        ):
            yield parent
            seen_ids.add(parent.id)
            parent = parent.fx_get_parent()

    def get_chain_ancestors_as_many(
        self,
        max_parent_id: str | None = None,
    ) -> ManyFxAsyncResults:
        return ManyFxAsyncResults.fx_ars_from_list(
            list(self.get_chain_ancestors(max_parent_id))
        )

    def fx_is_failed(self) -> bool:
        if self._fx_terminal_state:
            return self._fx_terminal_state == FAILURE
        return (
            self._handle_broker_timeout(
                self.failed,
            )
            or False
        )

    def fx_is_successful(self) -> bool:
        if self._fx_terminal_state:
            return self._fx_terminal_state == SUCCESS
        return (
            self._handle_broker_timeout(
                self.successful,
            )
            or False
        )

    def _fx_raw_result(self) -> Exception | dict[str, Any]:
        return self._handle_broker_timeout(
            getattr,
            args=(self, "result"),
        )

    def fx_get_success_result(self) -> dict[str, Any]:
        if not self.fx_is_successful():
            raise ValueError(
                f"Cannot get success result of {self.fx_logging_name()} with state {self.fx_get_state()}"
            )
        r = self._fx_raw_result()
        assert not isinstance(r, Exception), (
            f"{self.fx_logging_name()} with state {self.fx_get_state()} unexpectedly had result: {r}"
        )
        return r

    def fx_exception_result(self) -> Exception | None:
        ex = self._fx_raw_result()
        return ex if isinstance(ex, Exception) else None

    def fx_forget(self):
        logger.debug(f"Forgetting result: {self.fx_logging_name()}")
        self._cache = None
        self.backend.client.sadd(firexkit.broker.FX_FORGOTTEN_AR_IDS_KEY, self.id)
        self.backend.forget(self.id)

    def fx_is_forgotten(self) -> bool:
        return bool(
            self.app.backend.client.sismember(
                firexkit.broker.FX_FORGOTTEN_AR_IDS_KEY,
                self.id,
            )
        )

    def _handle_fx_ready(self) -> str:
        # If failure happened in a chain, raise from the failing task within the chain
        _check_for_failure_in_parents(self)

        result_state = self.fx_get_state()
        if result_state == REVOKED:
            _wait_for_revoked_chain_to_settle(self)
            # A root revoked before it ran has no postrun handler to shut down
            # a synchronous submission. Preserve that distinction using the
            # execution marker, not a PENDING state inferred from inspection.
            revoked_exception = (
                ChainRevokedException
                if self.app.task_id_has_prerun(self.id)
                else ChainRevokedPreRunException
            )
            raise revoked_exception(
                task_id=self.id,
                task_name=self.fx_get_name(),
            )
        if result_state == FAILURE:
            raise _chain_interrupted_ex(self)
        return result_state

    def fx_wait_no_state_update(
        self,
        max_wait: float | RunTimeReserve | None = None,
        callbacks: Iterable[WaitLoopCallBack] = (),
        log_msg: bool = True,
        start_time: float | None = None,
        max_sleep: float = _SLEEP_BETWEEN_ITERATIONS * 20 * 15,  # Somewhat arbitrary,
        last_callback_time: dict[Callable, float] | None = None,
        raise_on_failure=True,
    ) -> str:
        """
        Expected to only be called by infra, e.g. when multiple
        FxARs are waited on via ManyFxAsyncResults
        """
        if log_msg:
            logger.debug(f"-> Waiting for {self.fx_logging_name()} to complete")

        if start_time is None:
            start_time = time.monotonic()
        if last_callback_time is None:
            last_callback_time = {c.func: start_time for c in callbacks}

        result_state: str | None = None
        try:
            _poll_for_ar_complete(
                self,
                start_time=start_time,
                max_wait=max_wait,
                max_sleep=max_sleep,
                callbacks=callbacks,
                last_callback_time=last_callback_time,
            )
            result_state = self._handle_fx_ready()
        except ChainInterruptedException as e:
            if raise_on_failure:
                raise
            if log_msg:
                logger.warning(
                    f"Task {self.fx_logging_name()} failure caused by {first_non_chain_interrupted_exception(e)}"
                )
        finally:
            if log_msg and max_wait is None and result_state:
                logger.debug(
                    f"-> Completed waiting for {self.fx_logging_name()} with state {result_state}"
                )

        return result_state or self.fx_get_state()

    def fx_wait(
        self,
        max_wait: float | RunTimeReserve | None = None,
        callbacks: Iterable[WaitLoopCallBack] = (),
        log_msg: bool = True,
        start_time: float | None = None,
        max_sleep: float = _SLEEP_BETWEEN_ITERATIONS * 20 * 15,  # Somewhat arbitrary,
        last_callback_time: dict[Callable, float] | None = None,
        raise_on_failure: bool = True,
    ) -> str:
        with self.update_parent_task_blocked_states():
            return self.fx_wait_no_state_update(
                max_wait=max_wait,
                callbacks=callbacks,
                log_msg=log_msg,
                start_time=start_time,
                max_sleep=max_sleep,
                last_callback_time=last_callback_time,
                raise_on_failure=raise_on_failure,
            )

    def get_many_results(
        self,
        return_keys: Sequence[str],
        raise_on_failure=True,
    ) -> tuple[Any, ...]:
        assert return_keys, "No return_keys supplied"
        assert not _is_dict_results_return(return_keys), (
            f"Cannot get tuple for dict result keys: {return_keys}"
        )

        return _results2tuple(
            self.get_results(
                raise_on_failure=raise_on_failure,
            ),
            tuple(return_keys),
        )

    def get_results(self, raise_on_failure=True) -> dict[str, Any]:
        if not self.fx_is_ready():
            self.fx_wait(raise_on_failure=raise_on_failure)
        else:
            try:
                self._handle_fx_ready()
            except ChainInterruptedException:
                if raise_on_failure:
                    raise
        return _get_results_dict(self)

    def get_result_key(
        self,
        return_key: str,
        raise_on_failure=True,
    ) -> Any:
        # FIXME: fail if key not present and success!
        return self.get_many_results(
            [return_key],
            raise_on_failure=raise_on_failure,
        )[0]

    def legacy_extract_results(
        self,
        return_keys: str | Sequence[str],
        return_keys_only: bool = False,
        merge_children_results: bool = True,
        parent_id: str | None = None,
        extract_from_parents=True,
    ) -> dict[str, Any]:  # FIXME: split return types
        return get_results(
            self,
            return_keys=return_keys,
            return_keys_only=return_keys_only,
            merge_children_results=merge_children_results,
            parent_id=parent_id,
            extract_from_parents=extract_from_parents,
        )

    def set_fx_forget(self):
        self.app.backend_hset_task_attr(self.id, "_fx_forget", "True")


class FxEagerResult(FxAsyncResult):
    """Taken from Celery EagerResult"""

    def __init__(
        self,
        id: str | None = None,
        ret_value: Any = None,
        state: str | None = None,
        app=None,
        traceback=None,
        fx_ar: FxAsyncResult | None = None,
    ):
        if fx_ar is not None:
            self.id = fx_ar.id
            self._result = fx_ar._fx_raw_result()
            self._state = fx_ar.fx_get_state()
            self._traceback = fx_ar.traceback
            self.app = fx_ar.app

            self._fx_hostname = fx_ar._fx_hostname
            self._fx_name = fx_ar._fx_name
            self._fx_terminal_state = fx_ar._fx_terminal_state
        else:
            self.id = id or str(uuid.uuid4())
            self._result = ret_value
            assert state, "state must be supplied when fx_ar is not"
            self._state = state
            self._traceback = traceback
            from firexkit.firex_celery import FireXCelery

            fx_app: FireXCelery | None = app
            assert fx_app, "app must be supplied when fx_ar is not"
            self.app = fx_app

        self.on_ready = vine.promise()
        self.on_ready(self)
        super().__init__(
            self.id,
            backend=self.app.backend,
            app=self.app,
            # parent=None,
        )
        self._cache = {
            "task_id": self.id,
            "result": self._result,
            "status": self._state,
            "traceback": self._traceback,
        }

    def _get_task_meta(self):
        return self._cache

    def __reduce__(self):
        return self.__class__, self.__reduce_args__()

    def __reduce_args__(self):
        return (self.id, self._result, self._state, self._traceback)

    def __copy__(self):
        cls, args = self.__reduce__()
        return cls(*args)

    def ready(self):
        return True

    def forget(self):
        pass

    def revoke(self, *args, **kwargs):
        self._state = REVOKED

    def __repr__(self):
        return f"<FxEagerResult: {self.id}>"

    @property
    def result(self):
        return self._result

    @property
    def state(self):
        return self._state

    @property
    def traceback(self):
        return self._traceback


K = TypeVar("K")


@dataclasses.dataclass
class ManyFxAsyncResults(Generic[K]):
    _fx_ars_by_key: dict[K, FxAsyncResult]

    @classmethod
    def create_fx_ars(
        cls,
        results: FxAsyncResult | list[FxAsyncResult] | None,
    ):
        if isinstance(results, FxAsyncResult):
            results = [results]
        return cls.fx_ars_from_list(results or [])

    @classmethod
    def fx_ars_from_list(
        cls, fx_ars: Iterable[FxAsyncResult]
    ) -> ManyFxAsyncResults[int]:
        return ManyFxAsyncResults({i: ar for i, ar in enumerate(fx_ars)})

    @classmethod
    def fx_ars_from_dict(
        cls, fx_ars_by_key: dict[K, FxAsyncResult]
    ) -> ManyFxAsyncResults[K]:
        return ManyFxAsyncResults(dict(fx_ars_by_key))

    @classmethod
    def fx_ars_from_single(cls, fx_ar: FxAsyncResult) -> ManyFxAsyncResults[int]:
        return ManyFxAsyncResults({0: fx_ar})

    def __str__(self):
        return ", ".join(r.fx_logging_name() for r in self)

    def _filter(self, keep: Callable[[FxAsyncResult], bool]) -> ManyFxAsyncResults:
        return ManyFxAsyncResults(
            {k: ar for k, ar in self._fx_ars_by_key.items() if keep(ar)}
        )

    def __bool__(self):
        return bool(self._fx_ars_by_key)

    def __iter__(self) -> Iterator[FxAsyncResult]:
        return iter(self._fx_ars_by_key.values())

    def __len__(self):
        return len(self._fx_ars_by_key)

    def __getitem__(self, key):
        return self._fx_ars_by_key[key]

    def as_dict(self) -> dict[K, FxAsyncResult]:
        return dict(self._fx_ars_by_key)

    def add(self, key: K, ar: FxAsyncResult) -> None:
        """
        Add a result under a key not already used.

        A get_as_completed iteration over these results waits on it too, unless the
        iteration has already ended, e.g. when added while handling a result it
        yielded. Not while iterating over these results themselves, as wait_for_all
        does, e.g. from one of its callbacks.
        """
        if key in self._fx_ars_by_key:
            raise ValueError(f"Already have a result keyed {key!r}")
        self._fx_ars_by_key[key] = ar

    def revoke_non_ready(self, max_wait: int = 2 * 60) -> ManyFxAsyncResults:
        """
        returns FxAsyncResult that were revoked.
        """
        revoked_ars: list[FxAsyncResult] = []
        for ar in self:
            if not ar.fx_is_ready():
                for chain_entry in ar.get_chain_ancestors():
                    if (
                        is_input_ar := (ar.id == chain_entry.id)
                    ) or not chain_entry.fx_is_ready():
                        chain_entry.revoke(terminate=True)
                        if not is_input_ar:
                            msg_detail = f" (in chain of {ar.fx_logging_name()})"
                        else:
                            msg_detail = ""
                        logger.info(
                            f"Revoked child {chain_entry.fx_logging_name()}{msg_detail}"
                        )
                        revoked_ars.append(chain_entry)
        many_revoked = ManyFxAsyncResults.fx_ars_from_list(revoked_ars)
        # wait for visible revoke completion
        many_revoked.wait_for_settled(max_wait)
        return many_revoked

    def wait_for_any(
        self,
        max_wait: float | RunTimeReserve | None = None,
        callbacks: Iterable[WaitLoopCallBack] = (),
        raise_on_failure: bool = True,
    ) -> FxAsyncResult:
        _key, ar, ex = next(
            self._get_keyed_outcomes_as_completed(
                max_wait=max_wait,
                callbacks=callbacks,
            )
        )
        # A revoke raises even when failures don't, as it does from wait_for_all.
        if ex is not None and (
            raise_on_failure or isinstance(ex, ChainRevokedException)
        ):
            raise ex
        return ar

    def get_keyed_as_completed(
        self,
        max_wait: float | RunTimeReserve | None = None,
        poll_max_wait: float | None = None,
        callbacks: Iterable[WaitLoopCallBack] = (),
        raise_on_failure: bool = True,
    ) -> Generator[
        tuple[K, FxAsyncResult],
        None,
        None,
    ]:
        """
        Yield each result with its key, as it completes.

        With raise_on_failure, the first result to end unsuccessfully (failed,
        revoked, or a zombie) raises, which ends the iteration. Without it, every
        result is yielded however it ended, revokes included: unlike wait_for_all,
        an iteration can't raise and then carry on waiting for the rest.

        A revoked result completes once its chain has stopped running, waiting up
        to 5 minutes; fx_chain_has_settled() tells whether it did.

        poll_max_wait caps the time between checks for completed results.

        Results added to these while iterating are waited on too (see add()).
        """
        for k, ar, ex in self._get_keyed_outcomes_as_completed(
            max_wait=max_wait,
            poll_max_wait=poll_max_wait,
            callbacks=callbacks,
        ):
            if ex is not None and raise_on_failure:
                raise ex
            yield k, ar

    def _get_keyed_outcomes_as_completed(
        self,
        max_wait: float | RunTimeReserve | None = None,
        poll_max_wait: float | None = None,
        callbacks: Iterable[WaitLoopCallBack] = (),
    ) -> Generator[
        tuple[K, FxAsyncResult, ChainException | None],
        None,
        None,
    ]:
        """
        As get_keyed_as_completed without raise_on_failure, but also yielding the
        exception that waiting on each result alone would have raised, which is
        None for a result that succeeded.
        """
        if not self:
            return

        logger.debug(
            "Waiting for any of the following tasks to complete:\n"
            + "\n".join([f"-> {r.fx_logging_name()}" for r in self])
        )
        max_poll_wait = poll_max_wait or _AS_COMPLETED_MAX_POLL_WAIT
        poll_wait = min(_AS_COMPLETED_FIRST_POLL_WAIT, max_poll_wait)
        start_time = time.monotonic()
        last_callback_time = {c.func: start_time for c in callbacks}
        zombie_check: _ZombieCheck | None = None
        # Kept rather than removing what's yielded, so that the caller's results are
        # left intact, and so that any the caller adds in the meantime are seen.
        yielded: set[K] = set()
        while remaining_ars := {
            k: ar for k, ar in self._fx_ars_by_key.items() if k not in yielded
        }:
            # Only the first result still waited on is checked for being a zombie,
            # which is the one wait_for_all would be blocked on at this point. Each
            # check can take minutes, so checking every result doesn't scale.
            first_ar = next(iter(remaining_ars.values()))
            if zombie_check is None or zombie_check.result is not first_ar:
                zombie_check = _ZombieCheck(first_ar, time.monotonic())

            completed: list[tuple[K, FxAsyncResult, ChainException | None]] = []
            # Blocked only while polling, not while the caller handles what's yielded.
            with first_ar.update_parent_task_blocked_states():
                while not completed:
                    current_time = time.monotonic()
                    # Re-resolved every pass rather than once up front, so a
                    # RunTimeReserve tracks a run budget raised while we were blocked.
                    remaining_wait = resolve_remaining_wait(
                        max_wait,
                        start_time,
                        current_time,
                        app=first_ar.app,
                    )
                    if remaining_wait is not None and remaining_wait <= 0:
                        # The reason first: there can be too many results for a
                        # truncated message to show both.
                        raise WaitOnChainTimeoutError(
                            f"Still not ready after {describe_wait(max_wait)}:"
                            f" {ManyFxAsyncResults(remaining_ars)}"
                        )
                    _run_due_callbacks(callbacks, last_callback_time, current_time)
                    completed = _get_completed_outcomes(
                        remaining_ars, zombie_check, current_time
                    )
                    if not completed:
                        poll_wait = _sleep_exponential_backoff(
                            poll_wait,
                            max_poll_wait,
                            growth=_AS_COMPLETED_POLL_WAIT_GROWTH,
                        )

            for k, ar, ex in completed:
                yielded.add(k)
                logger.debug(
                    f"--> {ar.fx_logging_name()} completed with state {ar.fx_get_state()}"
                    + (f" ({type(ex).__name__}: {ex})" if ex else "")
                )
                yield k, ar, ex

    def get_as_completed(
        self,
        max_wait: float | RunTimeReserve | None = None,
        poll_max_wait: float | None = None,
        callbacks: Iterable[WaitLoopCallBack] = (),
        raise_on_failure: bool = True,
    ) -> Generator[FxAsyncResult, None, None]:
        for k, ar in self.get_keyed_as_completed(
            max_wait=max_wait,
            poll_max_wait=poll_max_wait,
            callbacks=callbacks,
            raise_on_failure=raise_on_failure,
        ):
            yield ar

    def wait_for_all(
        self,
        max_wait: float | RunTimeReserve | None = None,
        callbacks: Iterable[WaitLoopCallBack] = (),
        log_msg: bool = True,
        raise_on_failure: bool = True,
    ) -> ManyFxAsyncResults[K]:
        failures: list[Exception] = []
        revokes: list[Exception] = []
        start_time = time.monotonic()
        last_callback_time = {c.func: start_time for c in callbacks}
        if first_ar := next(iter(self), None):
            # assume all ars have same parent.
            with first_ar.update_parent_task_blocked_states():
                for ar in self:
                    try:
                        ar.fx_wait_no_state_update(
                            log_msg=log_msg,
                            start_time=start_time,
                            max_wait=max_wait,
                            callbacks=callbacks,
                            last_callback_time=last_callback_time,
                            # this level always raises, input raise_on_failure
                            # processed below.
                            raise_on_failure=True,
                        )
                    except ChainRevokedException as e:
                        revokes.append(e)
                    except ChainInterruptedException as e:
                        failures.append(e)

        if revokes:
            raise revokes[0]

        if failures and raise_on_failure:
            if len(failures) == 1:
                raise failures[0]
            elif failures:
                raise MultipleFailuresException(
                    task_ids=tuple(
                        str(task_id)
                        for e in failures
                        if (task_id := getattr(e, "task_id", None))
                    ),
                    failures=tuple(failures),
                )

        return self

    def wait_for_running(
        self,
        max_wait: float = 2 * 60,
        *,
        query_timeout: float = _DEFAULT_AR_QUERY_TIMEOUT,
    ) -> bool:
        """Wait for postrun without loading task results."""
        return self._wait_while_any(
            lambda ar: ar.fx_is_running(timeout=query_timeout),
            "running",
            max_wait,
        )

    def wait_for_settled(self, max_wait: int = 2 * 60) -> bool:
        """Waits until every task that started has stopped running and stored how it ended."""
        return self._wait_while_any(
            lambda ar: not ar._fx_has_settled(), "unsettled", max_wait
        )

    def _wait_while_any(
        self,
        is_waited_on: Callable[[FxAsyncResult], bool],
        description: str,
        max_wait: float,
    ) -> bool:
        sleep_between_iterations = _SLEEP_BETWEEN_ITERATIONS
        max_sleep = _SLEEP_BETWEEN_ITERATIONS * 60  # Somewhat arbitrary

        waited_on = self._filter(is_waited_on)
        start_time = last_debug_output = time.monotonic()
        while waited_on:
            time_now = time.monotonic()
            if time_now - last_debug_output >= 30:
                logger.debug(f"Waiting for {description} task(s): {waited_on}")
                last_debug_output = time_now

            if (time_now - start_time) >= max_wait:
                break

            sleep_between_iterations = _sleep_exponential_backoff(
                sleep_between_iterations, max_sleep
            )
            waited_on = waited_on._filter(is_waited_on)

        if waited_on:
            logger.error(
                f"The following tasks may still be {description} after task-wait timeout has expired:\n"
                f"{waited_on}"
            )
            return False
        return True


S = TypeVar("S")


def create_unsuccessful_result(
    failures: Iterable[S],
    did_not_run: Iterable[S],
) -> dict[str, list[S]]:
    res = {}
    if failures_list := list(failures):
        res["failed"] = failures_list
    if did_not_run_list := list(did_not_run):
        res["not_run"] = did_not_run_list
    return res


def find_unsuccessful_in_chain(
    result: FxAsyncResult,
) -> dict[str, list[FxAsyncResult]]:
    failures: list[FxAsyncResult] = []
    did_not_run: list[FxAsyncResult] = []
    for chain_ar in result.get_chain_ancestors():
        if (state := chain_ar.fx_get_state()) == SUCCESS:
            pass  # only reporting unsuccessful
        elif state == FAILURE:
            failures.append(chain_ar)
        else:
            # catchall
            did_not_run.append(chain_ar)

    # Should reverse the items since we're traversing the chain from RTL
    return create_unsuccessful_result(
        reversed(failures),
        reversed(did_not_run),
    )


def _check_for_failure_in_parents(result: FxAsyncResult):
    failed_ancestor: FxAsyncResult | None = None
    ancestors = result.get_chain_ancestors()
    next(
        ancestors, None
    )  # get_chain_ancestors() yields result itself first; we only want its parents here.
    for ancestor in ancestors:
        if ancestor.fx_backend_get_name() is not None:
            ancestor_state = ancestor.fx_get_state()
            if ancestor_state == FAILURE:
                failed_ancestor = ancestor
                # continue in case we find a failed ancestor higher
                # in the chain, since that's what we want to report.

            if failed_ancestor is None and ancestor_state == REVOKED:
                _wait_for_revoked_chain_to_settle(result)
                raise ChainRevokedException(
                    task_id=ancestor.id,
                    task_name=ancestor.fx_backend_get_name(),
                )

    if failed_ancestor:
        raise _chain_interrupted_ex(failed_ancestor)


def _wait_for_revoked_chain_to_settle(result: FxAsyncResult) -> None:
    # Revoking a chain can leave any of its tasks running past its REVOKED state.
    # A lost worker never settles its tasks, so REVOKED alone suffices after the wait.
    result.get_chain_ancestors_as_many().wait_for_settled(
        max_wait=_REVOKED_CHAIN_SETTLE_WAIT
    )


def _chain_interrupted_ex(ar: FxAsyncResult):
    return ChainInterruptedException(
        task_id=ar.id,
        task_name=ar.fx_get_name(),
        cause=ar.fx_exception_result(),
    )


def _is_worker_alive(result: FxAsyncResult) -> bool:
    retries = 1
    tries = 0

    # NOTE: Retries for possible false negative in the case where task changes host in the small timing window
    # between getting task state / info and checking for aliveness. Retries for broker issues are handled downstream
    while tries <= retries:
        if not (state := result.fx_get_state()):
            logger.debug(
                f"Cannot get state for {result.fx_logging_name()}; assuming task is alive"
            )
            return True

        if state in [STARTED, RECEIVED]:
            if state == RECEIVED and not result.fx_seen_queue():
                return True

            # Query the worker to see if it knows about this task
            if not (hostname := result.fx_get_hostname()):
                logger.debug(
                    f"Cannot get run info for {result.fx_logging_name()}; assuming task is alive. hostname: {hostname}"
                )
                return True

            inspected_task: fx_inspect.InspectedTask | None = (
                fx_inspect.InspectedTask.inspect_query_single_task(
                    celery_app=result.app,
                    query_task_id=result.id,
                    destinations=[hostname],
                    timeout=180,
                )
            )
            if not inspected_task:
                # Try get_active and get_reserved, since we suspect query_task (the api used by get_task above)
                # may be broken sometimes.
                hostname_active_tasks: list[fx_inspect.InspectedTask] = (
                    fx_inspect.InspectedTask.inspect_active_single_destination(
                        celery_app=result.app,
                        destination=hostname,
                        timeout=180,
                    )
                )
                inspected_task = next(
                    (t for t in hostname_active_tasks if t.id == result.id),
                    None,
                )
                hostname_reserved_tasks: list[fx_inspect.InspectedTask] | None
                if not inspected_task:
                    hostname_reserved_tasks = (
                        fx_inspect.InspectedTask.inspect_reserved_single_destination(
                            celery_app=result.app,
                            destination=hostname,
                            timeout=180,
                        )
                    )
                    inspected_task = next(
                        (t for t in hostname_reserved_tasks if t.id == result.id),
                        None,
                    )
                else:
                    hostname_reserved_tasks = None
                logger.debug(
                    f"Task inspection for {result.fx_logging_name()} on {hostname} with id "
                    f"of {result.id} could not find the task.\n"
                    f"Active tasks:\n{pformat(hostname_active_tasks)}\n"
                    f"Reserved tasks:\n{pformat(hostname_reserved_tasks)}"
                )
            if inspected_task:
                if inspected_task.is_dead_active_localhost_proc():
                    logger.warning(
                        f"Found task {inspected_task.id} on localhost {inspected_task.hostname} "
                        f"with pid {inspected_task.worker_pid} is dead, worker task is not alive."
                    )
                    return False
                else:
                    return True

        elif state in [PENDING, RETRY]:
            # Check if task queue is alive
            if not ((task_queue := result.fx_get_queue()) and result.fx_seen_queue()):
                return True

            queues_by_dest: dict[FxWorkerHostName, list[fx_inspect.InspectedQueue]] = (
                fx_inspect.InspectedQueue.inspect_active_queues(
                    celery_app=result.app, timeout=180
                )
            )
            active_queues: set[str] = {
                q.name for queues in queues_by_dest.values() for q in queues
            }
            if task_queue in active_queues:
                return True

            logger.debug(
                f"Active queues inspection for {result.fx_logging_name()} on queue {task_queue} returned:\n"
                f"{pformat(queues_by_dest)}\n"
                f"Active queues: {pformat(active_queues)}"
            )
        elif state == SUCCESS:
            return True  # Timing; possible if task state changed after we waited on it but before we got here
        else:
            logger.debug(
                f"Unknown state ({state} for task {result.fx_logging_name()}; assuming task is alive."
            )
            return True

        tries += 1
        logger.info(
            f"Task {result.fx_logging_name()} is not responding to queries. Tries: {tries}"
        )

    return False


def _poll_for_ar_complete(
    result: FxAsyncResult,
    start_time: float,
    max_wait: float | RunTimeReserve | None,
    max_sleep: float,
    callbacks: Iterable[WaitLoopCallBack],
    last_callback_time: dict[Callable, float],
) -> None:
    """Poll until 'result' is ready, which includes being forgotten mid-wait."""
    sleep_between_iterations = _SLEEP_BETWEEN_ITERATIONS
    zombie_check = _ZombieCheck(result, time.monotonic())
    while not result.fx_is_ready():
        _check_for_failure_in_parents(result)

        current_time = time.monotonic()

        # Re-resolved every iteration; see get_as_completed.
        remaining_wait = resolve_remaining_wait(
            max_wait,
            start_time,
            current_time,
            app=result.app,
        )
        if remaining_wait is not None and remaining_wait <= 0:
            raise WaitOnChainTimeoutError(
                f"Result ID {result.fx_logging_name()} was not ready in"
                f" {describe_wait(max_wait)}"
            )

        _run_due_callbacks(callbacks, last_callback_time, current_time)
        zombie_check.check_if_due(current_time)

        sleep_between_iterations = _sleep_exponential_backoff(
            sleep_between_iterations, max_sleep
        )


def _get_completed_outcomes(
    ars: dict[K, FxAsyncResult],
    zombie_check: _ZombieCheck,
    current_time: float,
) -> list[tuple[K, FxAsyncResult, ChainException | None]]:
    """
    Check each result once, returning those that have completed along with the
    exception waiting on each alone would have raised, if any.
    """
    completed: list[tuple[K, FxAsyncResult, ChainException | None]] = []
    for k, ar in ars.items():
        try:
            if ar.fx_is_ready():
                ar._handle_fx_ready()
            else:
                _check_for_failure_in_parents(ar)
                if ar is zombie_check.result:
                    zombie_check.check_if_due(current_time)
                continue
        except ChainException as e:
            completed.append((k, ar, e))
            # The caller may be about to raise this, so leave the rest for the next
            # pass rather than do work on their behalf that may never be used.
            break
        completed.append((k, ar, None))
    return completed


def _run_due_callbacks(
    callbacks: Iterable[WaitLoopCallBack],
    last_callback_time: dict[Callable, float],
    current_time: float,
) -> None:
    for callback in callbacks:
        if (current_time - last_callback_time[callback.func]) > callback.frequency:
            callback.func(**callback.kwargs)
            last_callback_time[callback.func] = current_time


@dataclasses.dataclass
class _ZombieCheck:
    """
    Periodically checks that the worker of 'result' is alive, raising once it has
    failed enough consecutive checks for 'result' to be considered a zombie.
    """

    result: FxAsyncResult
    last_check_time: float
    failures: int = 0

    def check_if_due(self, current_time: float) -> None:
        if (current_time - self.last_check_time) <= _CHECK_TASK_WORKER_FREQ:
            return
        self.last_check_time = current_time
        if _is_worker_alive(self.result):
            self.failures = 0
            return

        self.failures += 1
        logger.warning(
            f"Task {self.result.fx_logging_name()} appears to be a zombie."
            f"Failures: {self.failures}",
        )
        if self.failures >= _ZOMBIE_CHECK_FAILURES_LIMIT:
            raise ChainInterruptedByZombieTaskException(
                task_id=self.result.id,
                task_name=self.result.fx_get_name(),
            )


def _sleep_exponential_backoff(
    sleep_between_iterations: float,
    max_sleep: float,
    growth: float = 1.01,
) -> float:
    time.sleep(sleep_between_iterations)
    # Exponential backoff
    if sleep_between_iterations * growth < max_sleep:
        return sleep_between_iterations * growth
    else:
        return max_sleep


def wait_on_async_results(
    # FIXME: crazy type sig
    results: FxAsyncResult | list[FxAsyncResult] | None,
    max_wait: float | RunTimeReserve | None = None,
    callbacks: Iterable[WaitLoopCallBack] = (),
    log_msg: bool = True,
    raise_exception_on_failure: bool = True,
    **_kwargs,
):
    if _kwargs:
        logger.warning(f"unexpected args: {_kwargs}")

    ManyFxAsyncResults.create_fx_ars(results).wait_for_all(
        max_wait=max_wait,
        callbacks=callbacks,
        log_msg=log_msg,
        raise_on_failure=raise_exception_on_failure,
    )


class WaitOnChainTimeoutError(Exception):
    pass


class ChainException(Exception):
    pass


class ChainRevokedException(ChainException):
    MESSAGE = "The chain has been interrupted by the revocation of microservice "

    def __init__(self, task_id=None, task_name=None):
        self.task_id = task_id
        self.task_name = task_name
        super().__init__(task_id, task_name)

    def __str__(self):
        message = self.MESSAGE
        if self.task_name:
            message += self.task_name
        if self.task_id:
            message += f"[{self.task_id}]"
        return message


class ChainRevokedPreRunException(ChainRevokedException):
    pass


class ChainInterruptedException(ChainException):
    MESSAGE = "The chain has been interrupted by a failure in microservice "

    def __init__(self, task_id=None, task_name=None, cause=None):
        self.task_id = task_id
        self.task_name = task_name
        self.__cause__ = cause
        super().__init__(task_id, task_name, cause)

    def __str__(self):
        message = self.MESSAGE
        if self.task_name:
            message += self.task_name
        if self.task_id:
            message += f"[{self.task_id}]"
        return message


class ChainInterruptedByZombieTaskException(ChainInterruptedException):
    def __str__(self):
        return super().__str__() + ": (zombie task)"


class MultipleFailuresException(ChainInterruptedException):
    MESSAGE = "The chain has been interrupted by multiple failing microservices: %s"

    def __init__(
        self,
        task_ids: tuple[str, ...] = ("UNKNOWN",),
        failures: tuple[Exception, ...] = (),
    ):
        self.task_ids = task_ids
        self.failures = failures
        super(ChainInterruptedException, self).__init__()

    def __str__(self):
        return self.MESSAGE % ",".join(self.task_ids)


def _get_task_results(results: dict) -> dict:
    try:
        return_keys = results[RETURN_KEYS_KEY]
    except KeyError:
        return {}
    else:
        return (
            {k: results[k] for k in return_keys if k in results} if return_keys else {}
        )


def _get_tasks_inputs_from_result(results: dict) -> dict:
    # Returns a dict of key-value pairs of inputs passed down in the async result object
    try:
        return_keys = list(results[RETURN_KEYS_KEY])
    except KeyError:
        return results
    else:
        return_keys.append(RETURN_KEYS_KEY)
        return {k: v for k, v in results.items() if k not in return_keys}


def _get_all_results(
    result: FxAsyncResult,
    all_results: dict,  # MUTATES!!!!
    return_keys_only=True,
    merge_children_results=False,
    exclude_id=None,
):

    if not result:
        return  # <-- Nothing to do

    if result.fx_is_successful():
        ret = getattr(result, "result", {}) or {}
    else:
        ret = {}

    if not return_keys_only and ret:
        # Inputs from child win, below
        all_results.update(_get_tasks_inputs_from_result(ret))

    children = getattr(result, "children", []) or [] if merge_children_results else []

    for child in children:
        if exclude_id and child and child.id == exclude_id:
            continue
        # Beware, recursion
        _get_all_results(
            child,
            all_results=all_results,
            return_keys_only=return_keys_only,
            merge_children_results=merge_children_results,
            # Unnecessary; exclude_id is usually a first-level child
            exclude_id=exclude_id,
        )

    if ret:
        # Returns from the parent win
        all_results.update(_get_task_results(ret))


def _results2tuple(
    results: dict[str, Any],
    return_keys: str | Sequence[str],
) -> tuple[Any, ...]:
    if isinstance(return_keys, str):
        return_keys = (return_keys,)
    results_to_return: list[Any] = []
    for key in return_keys:
        if key == DYNAMIC_RETURN:
            results_to_return.append(results)
        else:
            results_to_return.append(results.get(key))
    return tuple(results_to_return)


def _get_results_dict(
    result: FxAsyncResult,
    parent_id: str | None = None,
    #
    # these are the "good" default for bool-soup get_result args
    return_keys_only=True,
    merge_children_results=False,
    extract_from_parents=True,
) -> dict[str, Any]:
    all_results: dict[str, Any] = {}

    if extract_from_parents:
        chain_members = list(result.get_chain_ancestors(max_parent_id=parent_id))
        while len(chain_members) > 1:
            # This means we have at least one parent to walk. Parents need to be walked first
            # because we want the latter services in a chain to override the earlier services
            # results. But we don't want to walk the child which is a member of the chain,
            # since this will be walked explicitly, so we exclude that.
            _get_all_results(
                result=chain_members.pop(),
                all_results=all_results,
                return_keys_only=return_keys_only,
                merge_children_results=merge_children_results,
                exclude_id=chain_members[-1].id,
            )

    # After possibly walking parents, we get our results for "result" (and possibly all children)
    _get_all_results(
        result=result,
        all_results=all_results,
        return_keys_only=return_keys_only,
        merge_children_results=merge_children_results,
    )

    from firexkit.bag_of_goodies import AutoInjectRegistry

    all_results.pop(AutoInjectRegistry.AUTO_IN_REG_ABOG_KEY, None)
    return all_results


def _is_dict_results_return(return_keys: Sequence[str]) -> bool:
    return bool(
        not return_keys
        or return_keys == DYNAMIC_RETURN
        or return_keys == (DYNAMIC_RETURN,)
    )


def get_results(
    result: FxAsyncResult,
    return_keys: str | Sequence[str] = (),
    parent_id: str | None = None,
    return_keys_only=True,
    merge_children_results=False,
    extract_from_parents=True,
) -> dict[str, Any] | tuple[Any, ...]:
    """
    Extract and return task results

    Args:
        result: The AsyncResult to extract actual returned results from
        return_keys: A single return key string, or a tuple of keys to extract from the AsyncResult.
            The default value of :const:`None` will return a dictionary of key/value pairs for the returned results.
        return_keys_only: If :const:`True` (default), only return results for keys specified by the task's
            `@returns` decorator or :attr:`returns` attribute. If :const:`False`, returns will include key/value pairs
            from the `bag of goodies`.
        parent_id: If :attr:`extract_from_parents` is set, extract results up to this parent_id, or until we can no
            longer traverse up the parent hierarchy
        merge_children_results: If :const:`True`, traverse children of `result`, and merge results produced by them.
            The default value of :const:`False` will not collect results from the children.
        extract_from_parents: If :const:`True` (default), will consider all results returned from tasks of the given
            chain (parents of the last task). Else will consider only results returned by the last task of the chain.

    Returns:
        If `return_keys` parameter was specified, returns a tuple of the results in the same order of the return_keys.
        If `return_keys` parameter wasn't specified, return a dictionary of the key/value pairs of the returned results.
    """
    all_results = _get_results_dict(
        result=result,
        parent_id=parent_id,
        return_keys_only=return_keys_only,
        merge_children_results=merge_children_results,
        extract_from_parents=extract_from_parents,
    )
    if _is_dict_results_return(return_keys):
        return all_results
    else:
        return _results2tuple(all_results, return_keys)


def get_results_with_default(
    result: AsyncResult,
    default=None,
    error_msg: str | None = None,
    **kwargs,
):
    if result.successful():
        return get_results(result, **kwargs)
    else:
        if isinstance(result.result, Exception):
            exc_info = result.result
        else:
            exc_info = None
        error_msg = error_msg or f"Unable to get result from {result}"
        logger.error(error_msg, exc_info=exc_info)
        return default


#
# Returns the first exception that is not a "ChainInterruptedException"
# in the exceptions stack.
#
def first_non_chain_interrupted_exception(ex: BaseException) -> BaseException:
    e = ex
    while e and e.__cause__ is not None and isinstance(e, ChainInterruptedException):
        e = e.__cause__
    return e


#
# Returns the last exception in the cause chain that is a "ChainInterruptedException"
#
def last_causing_chain_interrupted_exception(ex):
    e = ex
    while e.__cause__ is not None and isinstance(
        e.__cause__, ChainInterruptedException
    ):
        e = e.__cause__
    return e


def _get_all_descendants(
    ar: FxAsyncResult,
    skip_subtree_nodes: set[str],
) -> set[FxAsyncResult]:
    stack = deque([ar])
    result_ars = set()
    while stack:
        ar = stack.popleft()
        if ar.id not in skip_subtree_nodes:
            # we waited already for readiness, so just add them here.
            result_ars.add(ar)
            stack.extend([ar for ar in (ar.children or [])])
    return result_ars


def _forget_subtree_results(
    head_node_result: FxAsyncResult,
    skip_subtree_nodes: set[str],
    do_not_forget_nodes: set[str],
):
    """
    Forget results of the subtree rooted at head_node_result, while skipping subtrees in skip_subtree_nodes,
    as well as nodes in do_not_forget_nodes
    """

    # Must get all the elements from the _get_all_descendants() generator first!
    # We can't process the forgetting of one element at a time per iteration because the parent/children relationship
    # might be lost once we forget a node
    #
    subtree_ars = _get_all_descendants(head_node_result, skip_subtree_nodes)
    nodes_to_forget = {n for n in subtree_ars if n.id not in do_not_forget_nodes}
    logger.debug(
        f"Forgetting {len(nodes_to_forget)} results for tree root {head_node_result.fx_logging_name()}"
    )
    for ar in nodes_to_forget:
        ar.fx_forget()


def forget_chain_results(
    result: FxAsyncResult,
    do_not_forget_nodes: Iterable[str],
    skip_subtree_nodes: Iterable[str],
):
    """
    Forget results of the tree rooted at the "chain-head" of result, while skipping subtrees in skip_subtree_nodes,
    as well as nodes in do_not_forget_nodes.
    """
    try:
        result.fx_wait(max_wait=120, raise_on_failure=False)
    except WaitOnChainTimeoutError:
        logger.error(
            f"Timed out waiting for {result.fx_logging_name()} to complete, will not forget."
        )
        return
    except ChainRevokedException:
        # Raised even without raise_on_failure, but the revoked chain is done too.
        pass
    for ar in result.get_chain_ancestors():
        _forget_subtree_results(
            head_node_result=ar,
            do_not_forget_nodes=set(do_not_forget_nodes),
            skip_subtree_nodes=set(skip_subtree_nodes),
        )
