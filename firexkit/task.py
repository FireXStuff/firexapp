import dataclasses
import enum
import inspect
import json
import logging
import os
import re
import sys
import textwrap
import time
import typing
from collections import OrderedDict
from collections.abc import Callable, Generator, Iterable, Mapping, Sequence
from contextlib import contextmanager
from copy import deepcopy
from datetime import datetime
from enum import Enum
from logging.handlers import WatchedFileHandler
from types import MappingProxyType, MethodType
from typing import Any, Optional
from urllib.parse import urljoin

import celery.states
import pydantic
from billiard.einfo import ExceptionWithTraceback
from celery.app.task import Task
from celery.backends.redis import RedisBackend
from celery.exceptions import Terminated, WorkerLostError
from celery.local import PromiseProxy
from celery.utils.log import get_logger, get_task_logger
from celery.worker import state as worker_state
from celery.worker.request import Request

from firexkit.argument_conversion import ConverterRegister
from firexkit.bag_of_goodies import (
    AutoInject,
    AutoInjectRegistry,
    AutoInjectSpec,
    BagOfGoodies,
    ValidateArgs,
    log_unvalidatable_annotations,
)
from firexkit.chain import AUTO_QUEUE, InjectArgs, SignatureX
from firexkit.firex_worker import FxBuiltinQueues, FxWorkerTypes
from firexkit.firexkit_common import (
    JINJA_ENV,
    REPLACEMENT_TASK_NAME_POSTFIX,
    sec2hms,
)
from firexkit.resources import get_firex_css_filepath, get_firex_logo_filepath
from firexkit.result import (
    DYNAMIC_RETURN,
    ChainInterruptedException,
    ChainRevokedException,
    FireXResults,
    FxAsyncResult,
    FxEagerResult,
    ManyFxAsyncResults,
    ReturnsCodingException,
    WaitLoopCallBack,
    WaitOnChainTimeoutError,
    forget_chain_results,
    last_causing_chain_interrupted_exception,
)
from firexkit.run_time import RunTimeReserve, get_run_start_time

ADDITIONAL_CHILDREN_KEY = "additional_children"
_REVOKE_CHILDREN_SETTLEMENT_TIMEOUT = 4 * 60

REDIS_DB_KEY_FOR_RESULTS_WITH_REPORTS = "FIREX_RESULTS_WITH_REPORTS"
REDIS_DB_KEY_FOR_ENQUEUE_ONCE_UIDS = "FIREX_ENQUEUE_CHILD_ONCE_UIDS"
REDIS_DB_KEY_FOR_CACHE_ENABLED_UIDS = "FIREX_CACHE_ENABLED_UIDS"
REDIS_DB_KEY_PREFIX_FOR_ENQUEUE_ONCE_UID = "ENQUEUE_CHILD_ONCE_UID_"
REDIS_DB_KEY_PREFIX_FOR_ENQUEUE_ONCE_COUNT = "ENQUEUE_CHILD_ONCE_COUNT_"
REDIS_DB_KEY_PREFIX_FOR_CACHE_ENABLED_UID = "CACHE_ENABLED"

logger = get_task_logger(__name__)

K = typing.TypeVar("K")


class SchedulingDeadlockException(Exception):
    pass


@dataclasses.dataclass
class TaskEnqueueSpec:
    signature: SignatureX
    inject_abog: bool = True
    enqueue_opts: dict[str, Any] | None = None


@dataclasses.dataclass
class TaskAttempt:
    name: str
    task_uuid: str | None = None
    retries: int | None = 0

    def __str__(self):
        if self.task_uuid:
            attempt_str = f"_{self.retries}" if self.retries else ""
            uuid_and_retries = f"[[{self.task_uuid}{attempt_str}]]"
        else:
            uuid_and_retries = ""
        return f"{self.name}{uuid_and_retries}"

    def short_display(self) -> str:
        if self.name:
            return FireXTask.get_short_name(self.name)
        return self.task_uuid or str(self)

    @classmethod
    def task_attempt_from_str(cls, attempt_str: str) -> "TaskAttempt":
        parts = attempt_str.split("[")

        name = parts[0]
        uuid_part: str | None = None
        attempt_num: int | None = None
        if len(parts) > 1:
            uuid_part = parts[-1].removesuffix("]")
            attempt_num: int | None = None
            if len(maybe_attempt_parts := uuid_part.split("_")) == 2:
                uuid_part = maybe_attempt_parts[0]
                try:
                    attempt_num = int(maybe_attempt_parts[-1])
                except ValueError:
                    pass
        return TaskAttempt(
            name=name,
            task_uuid=uuid_part,
            retries=attempt_num,
        )


class NotInCache(Exception):
    pass


class CacheResultNotPopulatedYetInRedis(NotInCache):
    pass


def _nop():
    pass


def _empty_bog() -> BagOfGoodies:
    return BagOfGoodies(
        inspect.signature(_nop),
        (),
        {},
        root_orig_task_sig=None,
        pydantic_validate=ValidateArgs.DISABLED,
    )


def _get_signature_with_resolved_annotations(run_func) -> inspect.Signature:
    """
    Get a task's signature with its annotations evaluated to real types.

    Modules using 'from __future__ import annotations' (PEP 563) keep their
    annotations as strings. Strings are useless for arg validation, since
    resolving them needs the namespace of the module that defined the task.
    """
    try:
        return inspect.signature(run_func, eval_str=True)
    except (NameError, TypeError, ValueError) as e:
        # Annotations that only exist under typing.TYPE_CHECKING can't be resolved.
        # Un-evaluated annotations are never validated, but everything else about
        # the signature still works.
        logger.debug(f"Could not resolve annotations of {run_func}: {e!r}")
        return inspect.signature(run_func)


@dataclasses.dataclass
class TaskContext:
    bog: BagOfGoodies = dataclasses.field(default_factory=_empty_bog)
    flame_configs: dict = dataclasses.field(default_factory=dict)
    enqueued_children: dict[FxAsyncResult, str] = dataclasses.field(
        default_factory=dict
    )

    _auto_in_reg: AutoInjectRegistry | None = None
    _pause_tasks: Optional["PauseTasks"] = None

    def auto_inject_reg(self) -> AutoInjectRegistry:
        if self._auto_in_reg is None:
            self._auto_in_reg = self.bog.get_auto_inject_registry()
        return self._auto_in_reg

    def pause_tasks(self) -> "PauseTasks":
        if self._pause_tasks is None:
            self._pause_tasks: PauseTasks = self.auto_inject_reg().get(
                PauseTasks.PAUSE_TASKS_ABOG_KEY,
                PauseTasks({}, False),
            )
        return self._pause_tasks


class PendingChildStrategy(Enum):
    """How a parent handles unfinished children when its task body exits.

    BLOCK waits for completion on success, then cancels any remaining children.
    CANCEL skips that completion wait and immediately starts cancellation.
    Both cancel on failure too, using the bounded revocation/settlement wait.
    CONTINUE neither waits nor cancels, including when the parent fails.
    """

    BLOCK = 0
    CONTINUE = 1
    CANCEL = 2


class IllegalTaskNameException(Exception):
    pass


def create_collapse_ops(flex_collapse_ops_spec):
    from re import Pattern

    if isinstance(flex_collapse_ops_spec, list):
        return flex_collapse_ops_spec

    result_ops = []
    if isinstance(flex_collapse_ops_spec, dict):
        for k, v in flex_collapse_ops_spec.items():
            op = {}
            if isinstance(k, str):
                op["relative_to_nodes"] = {"type": "task_name", "value": k}
            elif issubclass(type(k), Pattern):  # can't use isinstance till 3.6
                op["relative_to_nodes"] = {
                    "type": "task_name_regex",
                    "value": k.pattern,
                }

            if isinstance(v, str):
                op["targets"] = [v]
            elif isinstance(v, list):
                op["targets"] = v
            elif isinstance(v, dict):
                # take targets, operation from value.
                op.update(v)

            if "targets" in op:
                result_ops.append(op)
            else:
                # TODO: fail or ignore malformed specs?
                pass
    elif isinstance(flex_collapse_ops_spec, str):
        result_ops.append({"targets": [flex_collapse_ops_spec]})

    return result_ops


def expand_self_op():
    return {"operation": "expand", "targets": ["self"]}


FLAME_COLLAPSE_KEY = "_default_display"


def flame_collapse_formatter(ops, task):
    filled_ops = []
    for op in ops:
        if "targets" not in op or not isinstance(op["targets"], list):
            # Ignore malformed operations.
            continue
        filled_op = {
            # defaults.
            "relative_to_nodes": {"type": "task_uuid", "value": task.request.id},
            "source_node": {"type": "task_uuid", "value": task.request.id},
            "operation": "collapse",
        }
        filled_op.update(op)
        filled_ops.append(filled_op)
    return filled_ops


def flame_collapse(flex_collapse_ops):
    static_ops = create_collapse_ops(flex_collapse_ops)
    return flame(
        FLAME_COLLAPSE_KEY,
        flame_collapse_formatter,
        data_type="object",
        bind=True,
        on_next=True,
        on_next_args=[static_ops],
        decorator_name=flame_collapse.__name__,
    )


def _default_flame_formatter(data):
    if data is None:
        return None
    if not isinstance(data, str):
        try:
            return json.dumps(data)
        except TypeError:
            return str(data)
    return data


def create_flame_config(
    existing_configs,
    formatter=_default_flame_formatter,
    data_type="html",
    bind=False,
    on_next=False,
    on_next_args=(),
):
    return {
        "formatter": formatter,
        "data_type": data_type,
        "bind": bind,
        "on_next": on_next,
        "on_next_args": on_next_args,
        "order": max([c["order"] for c in existing_configs], default=-1) + 1,
    }


def flame(
    flame_key=None,
    formatter=_default_flame_formatter,
    data_type="html",
    bind=False,
    on_next=False,
    on_next_args=(),
    decorator_name="flame",
):
    def decorator(func):
        if type(func) is PromiseProxy:
            raise TypeError(
                f"@{decorator_name} must be applied to a function (after @app.task) on {func.__name__}"
            )

        undecorated = undecorate_func(func)
        if not hasattr(undecorated, "flame_data_configs"):
            undecorated.flame_data_configs = OrderedDict()
        undecorated.flame_data_configs[flame_key] = create_flame_config(
            undecorated.flame_data_configs.values(),
            formatter,
            data_type,
            bind,
            on_next,
            on_next_args,
        )
        return func

    return decorator


def get_cache_enabled_uid_dbkey(cache_key_info: str) -> str:
    return f"{REDIS_DB_KEY_PREFIX_FOR_CACHE_ENABLED_UID}{cache_key_info}"


def get_enqueue_child_once_uid_dbkey(enqueue_once_key: str) -> str:
    return f"{REDIS_DB_KEY_PREFIX_FOR_ENQUEUE_ONCE_UID}{enqueue_once_key}"


def get_enqueue_child_once_count_dbkey(enqueue_once_key: str) -> str:
    return f"{REDIS_DB_KEY_PREFIX_FOR_ENQUEUE_ONCE_COUNT}{enqueue_once_key}"


def add_enqueue_child_once_uid_to_db(db, result_id: str):
    """Add task id to the set of tasks that were enqueued with enqueue_once"""
    db.client.sadd(REDIS_DB_KEY_FOR_ENQUEUE_ONCE_UIDS, result_id)


def get_current_enqueue_child_once_uids(db) -> set[str]:
    """Returns a set of all task/result ids that were executed with enqueue_once"""

    # The per-key entries written alongside these (see
    # get_enqueue_child_once_uid_dbkey) are keyed by enqueue-once key rather than by
    # task id, so answering this from them means scanning the whole keyspace for the
    # prefix. This set is maintained purely so the answer costs one read of one key.
    return {v.decode() for v in db.client.smembers(REDIS_DB_KEY_FOR_ENQUEUE_ONCE_UIDS)}


def add_cache_enabled_uid_to_db(db, result_id: str):
    """Add task id to the set of tasks whose results were stored for caching"""
    db.client.sadd(REDIS_DB_KEY_FOR_CACHE_ENABLED_UIDS, result_id)


def get_current_cache_enabled_uids(db) -> set[str]:
    """Returns a set of all task/result ids whose tasks were cache-enabled"""

    # Keyed by task id, unlike the per-key entries written alongside these; see the
    # comment in get_current_enqueue_child_once_uids.
    return {v.decode() for v in db.client.smembers(REDIS_DB_KEY_FOR_CACHE_ENABLED_UIDS)}


def add_task_result_with_report_to_db(db, result_id: str):
    """Append task id to the list of tasks with reports (e.g. tasks decorated with @email)"""
    db.client.rpush(REDIS_DB_KEY_FOR_RESULTS_WITH_REPORTS, result_id)


def get_current_reports_uids(db) -> set[str]:
    """Return the list of task/results ids for all tasks with reports (e.g. @email) executed so far"""
    return {
        v.decode()
        for v in db.client.lrange(REDIS_DB_KEY_FOR_RESULTS_WITH_REPORTS, 0, -1)
    }


class FireXTaskRequest(Request):
    """
    The worker's controlling process' handle on a FireXTask it has handed to its pool.

    A task whose process dies without running any Python cleanup (e.g. SIGKILL, the OOM
    killer, or a revoke's SIGTERM landing after an earlier one used up the process'
    handler) never reaches task_postrun, so nothing records that it stopped running and
    anyone waiting for it to stop (e.g. ManyFxAsyncResults.wait_for_running) waits until
    they time out, and event listeners (e.g. Flame) never hear it's complete. This does
    what its task_postrun would have instead, once the pool reports the task's process is
    gone, unless its process got that far after all (e.g. one revoked with a first
    SIGTERM).
    """

    # The controlling process' event loop is blocked while this waits on the backend.
    _BACKEND_TIMEOUT = 30

    def on_failure(self, exc_info, send_failed_event=True, return_ok=False):
        try:
            return super().on_failure(
                exc_info, send_failed_event=send_failed_event, return_ok=return_ok
            )
        finally:
            # After super(), as on a task's own process, where postrun follows the
            # result being stored.
            if self._ended_without_postrun(exc_info.exception):
                self._stand_in_for_postrun()

    def _stand_in_for_postrun(self) -> None:
        app = self.task.app
        try:
            if app.task_id_has_postrun(self.id, timeout=self._BACKEND_TIMEOUT):
                return
            try:
                app.send_task_completion_events(
                    self.id,
                    self.send_event,
                    # Use this request's local revoke flags after its process exits.
                    revoked=self._already_revoked or self.id in worker_state.revoked,
                    actual_runtime=self.task.duration(
                        self.id, timeout=self._BACKEND_TIMEOUT
                    ),
                )
            finally:
                app.mark_task_postrun(self.id, timeout=self._BACKEND_TIMEOUT)
        # Best effort; there's nothing more the controlling process can do.
        except Exception as e:  # noqa: BLE001
            logger.warning(f"Failed to stand in for postrun of task {self.id}: {e}")

    def _ended_without_postrun(self, exc: BaseException) -> bool:
        if isinstance(exc, ExceptionWithTraceback):
            exc = exc.exc
        # The pool only reports these once the task's process has exited, or when the
        # task never made it to one. It reports TimeLimitExceeded *before* killing the
        # process, so that isn't one of them.
        if isinstance(exc, WorkerLostError):
            # Unless celery requeues the task, to run again under the same id.
            return not (self.task.acks_late and self.task.reject_on_worker_lost)
        return isinstance(exc, Terminated)


class FireXTask(Task):
    """
    Task object that facilitates passing of arguments and return values from one task to another, to be used in chains
    """

    DYNAMIC_RETURN = DYNAMIC_RETURN
    AUTO_QUEUE = AUTO_QUEUE

    Request = FireXTaskRequest

    # Celery 5.7 binds app time-limit defaults onto each task. Keep them as worker
    # defaults instead: FireX uses None to distinguish those from explicit limits
    # when resolving run-relative reserves and extending a run's time budget.
    # Otherwise the inherited number also overrides --soft_time_limit at dispatch.
    from_config = tuple(
        (attr, setting)
        for attr, setting in Task.from_config
        if attr not in {"time_limit", "soft_time_limit"}
    )

    # prevent clients from needing to know about bag_of_goodes module.
    AutoInject = AutoInject
    Validate: typing.ClassVar[type[ValidateArgs]] = ValidateArgs

    # This class is nuts. Class operations are conflated with instance operations,
    # so have a fake "orig" value at the class level in case anything operates before
    # tasks are loaded via Celery. This is crazy.
    orig: typing.ClassVar[typing.Optional["FireXTask"]] = None

    # Seconds this task wants left of the run after it finishes. Set it via
    # @app.task(run_time_limit_reserve=60*60) to say "run for the whole rest of the run,
    # less an hour", instead of soft_time_limit's fixed duration. Unlike soft_time_limit
    # it is resolved when the task is published, so it tracks a run budget that grew
    # after this module was imported, and a later increase re-arms it mid-run.
    run_time_limit_reserve: typing.ClassVar[float | None] = None

    # Whether this task's results are dropped from the backend once the task that
    # enqueued it is done with them. Set it via @app.task(forget=True) for tasks whose
    # results are big and of no interest once they've been consumed. It only supplies
    # the default, and only where the enqueuing task waits for the results: the enqueuer
    # has the final say, so passing forget=False to enqueue_child keeps the results of
    # even a task declared this way, and forget=True drops those of one that isn't.
    forget: typing.ClassVar[bool] = False

    def __init__(self):

        check_name_for_override_posfix = getattr(
            self, "check_name_for_override_posfix", True
        )
        if (
            check_name_for_override_posfix
            and self.name
            and self.name.endswith(REPLACEMENT_TASK_NAME_POSTFIX)
        ):
            raise IllegalTaskNameException(
                f"Task names should never end with {REPLACEMENT_TASK_NAME_POSTFIX!r}"
            )

        self.undecorated = undecorate(self)
        self.sig: inspect.Signature = _get_signature_with_resolved_annotations(self.run)

        _task_return_keys = self._get_task_return_keys()
        _decorated_return_keys = getattr(
            self.undecorated, "_decorated_return_keys", None
        )
        if _decorated_return_keys and _task_return_keys:
            raise ReturnsCodingException(
                f"You can't specify both a @returns decorator and a returns in the app task for {self.name}"
            )
        self._return_keys: tuple[str, ...] | None = (
            _decorated_return_keys or _task_return_keys
        )

        self._lagging_children_strategy = get_attr_unwrapped(
            self, "pending_child_strategy", PendingChildStrategy.BLOCK
        )

        super().__init__()

        self._in_required: set[str] | None = None
        self._in_optional: dict[str, Any] | None = None

        self._logs_dir_for_worker = None
        self._file_logging_dir_path = None
        self._task_logging_dirpath = None
        self._temp_loghandlers = None
        self.code_filepath = self.get_module_file_location()

        self.from_plugin = False
        self.context: TaskContext = self.initialize_context()
        self.name: str

        from firexkit.firex_celery import FireXCelery

        self.app: FireXCelery

        # when this task is overriden, this is the most immediately preceding overridden task,
        # or None when the current task is not an override.
        self.orig: FireXTask | None = None
        self.backend: RedisBackend

        # Only a task that validates ever consults its annotations, so don't pay for
        # classifying the rest. An override that inherits validation from the task it
        # overrides can't know that yet (orig is set later), so its annotations are
        # classified on first use instead.
        if self.get_pydantic_validate() != ValidateArgs.DISABLED:
            log_unvalidatable_annotations(self.name, self.sig)

    @property
    def return_keys(self) -> tuple[str, ...]:
        return self._return_keys or ()

    def get_overridden_task(self) -> "FireXTask":
        if not self.is_overriding_task():
            raise TypeError(f"{self.name} does not override a task")
        assert self.orig
        return self.orig

    @property
    def root_orig(self) -> "FireXTask":
        """Return the very original `Task` that this `Task` had overridden.
        If this task has been overridden multiple times, this will return the very first/original task.
        Return `self` if the task was not overridden"""
        if self.orig:
            return self.orig.root_orig
        return self

    def is_overriding_task(self) -> bool:
        return self.root_orig != self

    def apply_async(self, *args, **kwargs):
        original_name = self.name
        if self.from_plugin and not original_name.endswith(
            REPLACEMENT_TASK_NAME_POSTFIX
        ):
            # If the task is overridden, and is not an intermediate override, then
            # let's use the original name for serialization, in case that
            # override name isn't available in the execution context.
            # This can obviously be dangerous (but a risk we're deliberately taking)
            # since we bind the args/kwargs/runtime options with the overriden service
            # but might end up executing in a context that doesn't have it.
            self.name = self.root_orig.name_without_orig

        try:
            res: FxAsyncResult = super().apply_async(*args, **kwargs)
        finally:
            # Restore the original name
            self.name = original_name
        return res

    def signature(self, *args, **kwargs):
        # We need to lookup the task, in case it was over-ridden by a plugin
        new_self: FireXTask
        try:
            new_self = self.app.tasks[self.name]
        # Celery can surface unrelated pending-task finalization errors on this lookup;
        # retrying is the existing isolation workaround used by the unit-test app.
        except Exception:  # noqa: BLE001
            # TODO: WTH
            # Some caching issue prevent tests from running
            # These tests should really run in forked processes (or use Celery PyTest fixtures)
            # Otherwise, seems that everything is global
            new_self = self.app.tasks[self.name]
        kwargs.setdefault("app", new_self.app)
        return SignatureX(new_self, *args, **kwargs)

    @contextmanager
    def _task_context(self, args: tuple[Any, ...], kwargs: dict[str, Any]):
        try:
            self.context = self.initialize_context(
                # Flame configs need to be on self.context b/c they write to flame_data_configs[k]['on_next'] for collapse ops.
                # Might make more sense to rework that to avoid flame data on context.
                flame_configs=self._get_task_flame_configs(),
                # Organise the input args by creating a BagOfGoodies
                bog=self._create_bog(args, kwargs),
            )
            yield
        finally:
            # restore empty context to avoid pointless defensive coding.
            self.context = self.initialize_context()

    def get_attempt(self) -> TaskAttempt:
        return TaskAttempt(
            name=self.name,
            task_uuid=self.request.id,
            retries=self.request.retries,
        )

    @property
    def task_label(self) -> str:
        """Returns a label for this task

        Examples:
            8345379a-e536-4566-b5c9-3d515ec5936a
            8345379a-e536-4566-b5c9-3d515ec5936a_2 (if it was the second retry)
            microservices.testsuites_tasks.CreateWorkerConfigFromTestsuites (if there was no request id yet)
        """
        label = str(self.request.id or self.name)
        label += f"_{self.request.retries:d}" if self.request.retries >= 1 else ""
        return label

    @property
    def request_soft_time_limit(self):
        return self.request.timelimit[1]

    def get_run_time_remaining(self, reserve: float = 0) -> float:
        """
        Seconds of run time left, less `reserve`.

        Never returns zero or less: see
        :const:`firexkit.run_time.DEFAULT_MINIMUM_RUN_TIME_REMAINING`.
        """
        return RunTimeReserve(reserve).resolve(self.app)

    def ensure_run_time_remaining(self, need: float, reserve: float = 0) -> float:
        """
        Guarantees at least `need` seconds of run time remain from now, with
        `reserve` seconds left over afterwards for cleanup and post-processing.

        Call this when a task discovers the real runtime is larger than the run was
        submitted for -- a scheduler estimate, say. It raises the run's total time
        budget if it isn't already large enough, extends this task and every other
        running task that was following the run budget -- including the ancestors
        blocked waiting on this one -- and raises the default limit of tasks
        enqueued from here on. The increase is a monotonic max, so calling this
        unconditionally, or again on a retry, is safe: a budget that is already
        sufficient makes it a no-op.

        `need` is a floor, not a margin: asking for exactly as long as the work
        takes leaves this task's own limit landing exactly on its last second. Pad
        the estimate.

        When the work being waited for is a blocking wait with a RunTimeReserve,
        pass that same reserve here. The wait subtracts it from what remains, so
        asking for `need` alone buys time the wait then refuses to use, and the wait
        can expire on its first poll even though the increase was granted.

        Returns the run time remaining, less `reserve`, once the call has taken
        effect. Blocks only as long as this task's own worker takes to acknowledge
        the new limit, so the time it costs does not come out of `need`.

            estimate = query_scheduler_estimate(...)
            self.ensure_run_time_remaining(estimate, reserve=60*60)
        """
        # remaining(), not get_run_time_remaining(): resolve()'s floor exists to keep a
        # resolved soft time limit usable, and applying it to this decision would credit
        # the run with up to DEFAULT_MINIMUM_RUN_TIME_REMAINING seconds it does not have,
        # silently skipping the increase for any task asking for less than that.
        remaining = RunTimeReserve(reserve).remaining(self.app)
        if remaining >= need:
            # The run has the time; make sure this task itself does too, since it may
            # have been given a fixed limit smaller than what it now knows it needs.
            self.ensure_own_soft_time_limit(need)
            return self.get_run_time_remaining(reserve)

        required_total = (time.time() - get_run_start_time(self.app)) + need + reserve
        logger.warning(
            f"Increasing the run time limit to {sec2hms(required_total)}:"
            f" this task needs {sec2hms(need)} more (leaving {sec2hms(reserve)}),"
            f" but only {sec2hms(remaining)} of the run remain."
        )
        self.app.increase_run_soft_time_limit(required_total)
        # The broadcast above is fire-and-forget, so returning now would hand control
        # back to a task whose own soft time limit may still be the old one. This waits
        # on our own worker only, and since a worker handles its pidbox messages in
        # order, its reply also says the run-relative extension above has landed.
        self.ensure_own_soft_time_limit(need)
        return self.get_run_time_remaining(reserve)

    def ensure_own_soft_time_limit(self, need: float):
        """
        Extends this task's own soft time limit to cover `need` more seconds.

        A budget raise does not cover a task published with an explicit limit, on
        the grounds that the number was chosen for the task rather than derived from
        the run. That deference is wrong for the one task that just said out loud
        how much longer it needs, which is why it asks separately here.
        """
        elapsed = self.duration() or 0
        own_limit = self.request_soft_time_limit
        if own_limit is not None and (own_limit - elapsed) >= need:
            return

        # A limit of None is not "unlimited": billiard falls back to the pool's default
        # soft_timeout, which FireX seeds from the run's time budget. A pool child cannot
        # read that default, so ask for the limit this task needs and let increase_only
        # discard the request at the worker if the task already has more.
        #
        # Naming our own worker is what keeps this cheap: it is the only one that can
        # answer, and it lets the reply collector stop as soon as it does instead of
        # waiting out the timeout.
        self.app.set_task_soft_time_limit(
            self.request.id,
            elapsed + need,
            destination=[self.request.hostname] if self.request.hostname else None,
            increase_only=True,
        )

    def s(self, *args, **kwargs) -> SignatureX:
        return super().s(*args, **kwargs)

    def initialize_context(
        self,
        flame_configs: dict | None = None,
        bog: BagOfGoodies | None = None,
    ) -> TaskContext:
        return TaskContext(
            flame_configs=flame_configs or {},
            bog=bog or self._create_bog(),
        )

    def _create_bog(
        self, args: tuple[Any, ...] = (), kwargs: dict | None = None
    ) -> BagOfGoodies:
        if kwargs is None:
            kwargs = {}
        return BagOfGoodies(
            self.sig,
            args,
            kwargs,
            root_orig_task_sig=self.root_orig.sig
            if self.is_overriding_task()
            else None,
            pydantic_validate=self.get_pydantic_validate(),
        )

    def get_pydantic_validate(self) -> ValidateArgs:
        # get_attr_unwrapped is super busted
        configed_validate = get_attr_unwrapped(self, "pydantic_validate", "UNSET")
        if configed_validate == "UNSET" and self.orig:
            configed_validate = self.orig.get_pydantic_validate()
        if configed_validate == "UNSET":
            return ValidateArgs.DISABLED
        return configed_validate

    def get_module_file_location(self):
        return sys.modules[self.__module__].__file__

    @classmethod
    def is_dynamic_return(cls, value: str) -> bool:
        return hasattr(value, "startswith") and value.startswith(cls.DYNAMIC_RETURN)

    def _get_task_return_keys(self) -> tuple[str, ...] | None:
        task_return_keys = get_attr_unwrapped(self, "returns", None)
        if task_return_keys is not None:
            if isinstance(task_return_keys, str):
                task_return_keys = (task_return_keys,)

            explicit_keys = [
                k for k in task_return_keys if not self.is_dynamic_return(k)
            ]
            if len(explicit_keys) != len(set(explicit_keys)):
                raise ReturnsCodingException(
                    f"{self.name} has duplicate explicit return keys"
                )

            if not isinstance(task_return_keys, tuple):
                task_return_keys = tuple(task_return_keys)

        return task_return_keys

    def run(self, *args, **kwargs):
        """The body of the task executed by workers."""
        raise NotImplementedError("Tasks must define the run method.")

    @staticmethod
    def strip_orig_from_name(task_name):
        return re.sub(f"({REPLACEMENT_TASK_NAME_POSTFIX})*$", "", task_name)

    @staticmethod
    def get_short_name(task_name: str) -> str:
        # Task name of first task in chain. (I.E. 'task1' in module1.task1|module2.task2)
        return task_name.split("|")[0].split(".")[-1]

    @classmethod
    def get_short_name_without_orig(cls, task_name):
        return cls.strip_orig_from_name(cls.get_short_name(task_name))

    @property
    def name_without_orig(self):
        return self.strip_orig_from_name(self.name)

    @property
    def short_name(self):
        return self.get_short_name(self.name)

    @property
    def short_name_without_orig(self):
        return self.get_short_name_without_orig(self.name)

    @property
    def called_as_orig(self):
        return bool(self.name.endswith(REPLACEMENT_TASK_NAME_POSTFIX))

    def has_report_meta(self) -> bool:
        """Does this task generate a report (e.g. decorated with @email)?"""
        return hasattr(self, "report_meta")

    def add_task_result_with_report_to_db(self):
        """Maintain a list in the backend of all executed tasks that will generate reports"""
        return add_task_result_with_report_to_db(self.app.backend, self.request.id)

    def pre_task_run(self, extra_events: dict | None = None):
        """
        Overrideable method to allow subclasses to do something with the
        BagOfGoodies before returning the results
        """

        # Send a custom task-started-info event with essential meta-data
        # and a task-args event with the args
        if not self.request.called_directly:
            if self.has_report_meta():
                # If the task generates a report, append the task id
                # to the list in the backend of all executed tasks that  generate reports
                self.add_task_result_with_report_to_db()

            self.send_event(
                "task-started-info",
                called_as_orig=self.called_as_orig,
                long_name=self.name_without_orig,
                log_filepath=self.task_log_url,
                from_plugin=self.from_plugin,
                code_filepath=self.code_filepath,
                retries=self.request.retries,
                task_parent_id=self.request.parent_id,
                **(extra_events or {}),
            )

            self.send_event(
                "task-args",
                firex_bound_args=convert_to_serializable(self.bound_args),
                firex_default_bound_args=convert_to_serializable(
                    self.default_bound_args
                ),
            )
            self.send_flame(self.abog)

        # Print the pre-call header
        self._print_precall_header()
        self._log_soft_time_limit_override_if_applicable()

    def _log_soft_time_limit_override_if_applicable(self):
        if not self.request.called_directly:
            if self.soft_time_limit != self.request_soft_time_limit:
                logger.debug(
                    f"This task default soft_time_limit of "
                    f"{self.soft_time_limit}{'s' if self.soft_time_limit is not None else ''} "
                    f"was over-ridden to {self.request_soft_time_limit}s"
                )
            elif self.soft_time_limit is not None:
                logger.debug(f"This task soft_time_limit is {self.soft_time_limit}s")

    def _print_precall_header(self):
        n = 1
        content = ""
        args_list = []
        for postfix, args in zip(
            ["", " (default)"], [self.bound_args, self.default_bound_args]
        ):
            for k, v in (args or {}).items():
                args_list.append(f"  {n:d}. {k}: {v!r}{postfix}")
                n += 1
        if args_list:
            content = "ARGUMENTS\n" + "\n".join(args_list)

        task_name = self.name
        if self.from_plugin:
            task_name += " (PLUGIN)"

        logger.debug(
            banner(f"STARTED: {task_name}", content=content, length=100),
            extra={"label": self.task_label, "span_class": "task_started"},
        )

    def _print_postcall_header(self, result):
        content = ""
        results_list = []
        if result:
            if isinstance(result, dict):
                n = 1
                for k, v in result.items():
                    results_list.append(f"  {n:d}. {k}: {v!r}")
                    n += 1
            else:
                results_list.append(f"  {result!r}")
        if results_list:
            content = "RETURNS\n" + "\n".join(results_list)
        logger.debug(
            banner(f"COMPLETED: {self.name}", ch="*", content=content, length=100),
            extra={"span_class": "task_completed"},
        )

    def __call__(self, *args, **kwargs) -> dict[str, Any]:
        """
        This method should not be overridden since it provides the context (i.e., run state).
        Classes extending FireX should override the _call.
        """
        with self._task_context(args, kwargs):
            return self._call(*args, **kwargs)

    def _call(self, *args, **kwargs) -> dict[str, Any]:
        if not self.request.called_directly:
            self.add_task_logfile_handler()

        try:
            converted_result = self._process_arguments_and_run(*args, **kwargs)

            if self._lagging_children_strategy is PendingChildStrategy.BLOCK:
                try:
                    # Bounded by the run's own deadline: an implicit wait that
                    # never completes would otherwise hold this task, and the
                    # worker slot it occupies, until the whole run is killed.
                    self.wait_for_children(max_wait=RunTimeReserve())
                except WaitOnChainTimeoutError as e:
                    logger.warning(
                        "Giving up waiting for this task's children, which are "
                        "still not complete with no run time left:\n" + str(e),
                    )
                # Child failures are deliberately deferred to explicit result handling.
                except Exception as e:  # noqa: BLE001
                    logger.debug(
                        "The following exception was thrown (and caught) when wait_for_children was "
                        "implicitly called by this task's base class:\n" + str(e),
                    )
            return converted_result
        # Task functions may raise arbitrary user exceptions that require FireX bookkeeping.
        except Exception as e:  # noqa: BLE001
            self.handle_exception(e)
        finally:
            try:
                # CANCEL reaches here directly after the body exits; BLOCK
                # first waits for completion on success. Never skip cancellation
                # merely because the parent raised instead of returning.
                if self._lagging_children_strategy is not PendingChildStrategy.CONTINUE:
                    self.revoke_nonready_children()
            finally:
                self.remove_task_logfile_handler()

    def handle_exception(self, e, logging_extra: dict | None = None):
        extra = {"span_class": "exception"} | (logging_extra or {})

        if isinstance(e, (ChainInterruptedException, ChainRevokedException)):
            try:
                causing_e = last_causing_chain_interrupted_exception(e)
                exception_cause_uuid = causing_e.task_id
            except AttributeError:
                pass
            else:
                if exception_cause_uuid:
                    self.send_event(
                        "task-exception-cause",
                        exception_cause_uuid=exception_cause_uuid,
                    )
        mssg = f"{type(e).__name__}"
        exception_string = str(e)
        if exception_string:
            mssg += f": {exception_string}"
        logger.error(mssg, exc_info=e, extra=extra)
        raise e

    def _process_result(
        self,
        result: dict[str, Any],
        extra_events: dict | None = None,
    ) -> dict[str, Any]:

        post_run_return_args = self.context.bog.all_supplied_args() | result

        # run any post converters attached to this task
        converted_return_args = ConverterRegister.task_convert(
            self.name,
            pre_task=False,
            **BagOfGoodies.resolve_indirect(post_run_return_args),
        )
        indirect_resolved_converted_return_args = BagOfGoodies.resolve_indirect(
            converted_return_args
        )

        converted_task_results = {
            k: v
            for k, v in indirect_resolved_converted_return_args.items()
            if (
                k in result  # only results for service, not all supplied arg +
                and k not in BagOfGoodies.infra_return_keys()  # hide infra keys
            )
        }

        # Print the post-call header
        self._print_postcall_header(converted_task_results)

        # Send a custom task-succeeded event with the results
        if not self.request.called_directly:
            self.send_event(
                "task-results",
                firex_result=convert_to_serializable(converted_task_results),
                **(extra_events or {}),
            )
            self.send_flame(indirect_resolved_converted_return_args)

        return indirect_resolved_converted_return_args

    def _get_cache_key(self):
        # Need a sting hash of name + all_args
        return get_cache_enabled_uid_dbkey(
            str((self.name,) + tuple(sorted(self.all_args.items())))
        )

    def _cache_get(self, cache_key):
        cached_uuid = self.backend.get(cache_key)
        if cached_uuid is None:
            raise NotInCache()
        cached_uuid = cached_uuid.decode()
        logger.info(f"[Caching] found entry for key {cache_key!r} at {cached_uuid!r}")
        return cached_uuid

    def _cache_set(self, cache_key, uuid):
        # We need to just store a reference  to the uuid (no need to store the result again)
        logger.debug(f"[Caching] storing entry for key {cache_key!r} -> {uuid!r}")
        self.backend.set(cache_key, uuid)
        add_cache_enabled_uid_to_db(self.backend, uuid)

    def _retrieve_result_from_backend(
        self,
        cached_uuid,
        secs_to_wait_for_cached_result: int = 3,
    ) -> dict[str, Any]:
        # Retrieve the result of the original cached uuid from the backend
        logger.info(
            f"Retrieving result for {cached_uuid}; might take up to {secs_to_wait_for_cached_result} seconds."
        )
        loop_start_time = current_time = time.time()
        while (current_time - loop_start_time) < secs_to_wait_for_cached_result:
            result: dict[str, Any] = self.app.backend.get_result(cached_uuid)
            if set(result.keys()) != {"hostname", "pid"}:
                # When the result is not populated, we get a dict back with these two keys
                break  # --< We're done
            else:
                logger.debug("Result not populated yet!")
                time.sleep(0.1)
                current_time = time.time()
        else:
            raise CacheResultNotPopulatedYetInRedis(
                f"result for {cached_uuid} not populated "
                f"in redis after {secs_to_wait_for_cached_result}s"
            )
        return result

    def _run_from_cache(self, cached_uuid) -> dict[str, Any]:
        result = self._retrieve_result_from_backend(cached_uuid)
        cached_result_return_keys = result.get("__task_return_keys", ()) + (
            "__task_return_keys",
        )
        return {k: v for k, v in result.items() if k in cached_result_return_keys}

    @property
    def default_use_cache(self):
        return getattr(self, "use_cache", None)

    def is_cache_enabled(self):
        use_cache_value = self.default_use_cache
        if not self.request.called_directly:
            try:
                request_use_cache = self.request.properties["use_cache"]
            except KeyError:
                pass
            else:
                if request_use_cache is not None:
                    if request_use_cache != self.default_use_cache:
                        logger.debug(
                            f"use_cache default value of {self.default_use_cache!r} for task {self.name!r} "
                            f"was overridden by enqueue to {request_use_cache!r}"
                        )
                    use_cache_value = request_use_cache
        return bool(use_cache_value)

    def _real_call_and_cache_set(self, cache_key):
        result = self.real_call()
        self._cache_set(cache_key, self.request.id)
        return result

    def cache_call(self) -> dict[str, Any]:
        cache_key = self._get_cache_key()
        try:
            cached_uuid = self._cache_get(cache_key)
        except NotInCache:
            logger.debug(f"[Caching] No entry found for key {cache_key!r}")
            return self._real_call_and_cache_set(cache_key)
        else:
            try:
                result = self._run_from_cache(cached_uuid)
            except CacheResultNotPopulatedYetInRedis:
                logger.debug(
                    "[Caching] Cache result not populated yet in Redis. "
                    "Reverting to a real call"
                )
                return self._real_call_and_cache_set(cache_key)
            else:
                return self._process_result(
                    result, extra_events={"cached_result_from": cached_uuid}
                )

    def _find_applicable_overriding_return_keys(
        self,
        results_tuple: tuple[Any, ...],
    ) -> tuple[str, ...]:
        result_count = len(results_tuple)
        if (
            # integration tests rely on no validation for implicit dynamic returns :/
            # so assume DYNAMIC_RETURN if it looks like it
            self._return_keys is None
            and result_count == 1
            and isinstance(results_tuple[0], dict)
        ):
            return (DYNAMIC_RETURN,)

        if (
            not self.is_overriding_task()  # base case in recursion
            # lots of IT have plugins that violate overriden task returns contract
            # by returning nothing, which is bad but needs needs to be accomodated.
            # TODO: "strict" should disallow this.
            or result_count == len(self._return_keys or [])
        ):
            return self.return_keys

        # return overridden result.
        return self.get_overridden_task()._find_applicable_overriding_return_keys(
            results_tuple
        )

    def real_call(self) -> dict[str, Any]:
        # this is the raw result from the service's .run method,
        # prior to all FireX processing.
        _call_run_result: Any = super().__call__(
            *self.context.bog.args, **self.context.bog.kwargs
        )

        results_tuple = FireXResults.task_returns_to_tuple(
            self.return_keys, _call_run_result
        )
        applicable_return_keys = self._find_applicable_overriding_return_keys(
            results_tuple
        )

        return self._process_result(
            FireXResults.convert_result_tuple_to_dict(
                applicable_return_keys, results_tuple
            )
        )

    def final_call(self) -> dict[str, Any]:
        if self.is_cache_enabled():
            return self.cache_call()
        else:
            return self.real_call()

    def _process_arguments_and_run(self, *args, **kwargs) -> dict[str, Any]:
        self.context.bog.update_validated_args()

        # run any "pre" converters attached to this task
        self.context.bog.update(
            ConverterRegister.task_convert(
                task_name=self.name,
                pre_task=True,
                **self.context.bog.get_public_supplied_args(),
            )
        )

        if not self.request.called_directly:
            self._pause_if_point_requested(_PausePoints.PAUSE_BEFORE)

        # give sub-classes a chance to do something with the args
        self.pre_task_run()
        try:
            return self.final_call()
        except Exception:
            self._pause_if_point_requested(_PausePoints.PAUSE_ON_FAILURE)
            raise
        finally:
            self._pause_if_point_requested(_PausePoints.PAUSE_AFTER)

    def _pause_if_point_requested(self, p: "_PausePoints"):
        pause_req = self.context.pause_tasks().pause_point_requested(self.short_name, p)
        if pause_req:
            pause_task_name = (
                self.app.conf.get("pause_task") or "firexapp.tasks.core_tasks.Pause"
            )
            pause_task = self.app.tasks[pause_task_name]
            self.enqueue_child(
                pause_task.s(
                    **(
                        {
                            "pause_hours": pause_req.pause_hours,
                            "pause_point": pause_req.pause_point,
                            "send_pause_email_notification": self.context.pause_tasks().send_pause_email_notification,
                        }
                        | self.abog
                    )
                ),
                block=True,
                raise_exception_on_failure=False,
            )
            self.set_backend_task_start_time(self.request.id, force=True)

    def set_backend_task_start_time(self, task_uuid: str | None, force=False):
        if task_uuid:
            self.app.backend_hset_task_attr(
                task_uuid,
                "_fx_start_time",
                attr_val=time.time(),
                hsetnx=not force,
            )

    def retry(self, *args, **kwargs):
        # Adds some logging to the original task retry

        if not self.request.called_directly:
            if self.request.retries == self.max_retries:
                logger.error(
                    f"{self.short_name} failed all {self.max_retries} retry attempts"
                )
            else:
                logger.warning(
                    f"{self.short_name} failed and retrying {self.request.retries + 1}/{self.max_retries}"
                )
        super().retry(*args, **kwargs)

    @property
    def required_args(self) -> list[str]:
        """
        :return: list of required arguments to the microservice.
        """
        if self._in_required is None:
            self._in_required = self.context.bog.get_required_arg_names()
        return list(self._in_required)

    @property
    def optional_args(self) -> dict:
        """
        :return: dict of optional arguments to the microservice, and their values.
        """
        if self._in_optional is None:
            self._in_optional = self.context.bog.get_optional_args_to_default_values()
        return dict(self._in_optional)

    @property
    def args(self) -> tuple[Any, ...]:
        return self.context.bog.args

    @property
    def kwargs(self) -> dict[str, Any]:
        return self.context.bog.kwargs

    @property
    def bound_args(self) -> dict[str, Any]:
        return self.sig.bind_partial(
            *self.context.bog.args,
            **self.context.bog.kwargs,
        ).arguments

    @property
    def default_bound_args(self) -> dict[str, Any]:
        return self.context.bog.get_unsupplied_default_args()

    def map_args(self, *args, **kwargs) -> dict:
        return self._create_bog(
            args,
            kwargs,
        ).get_accepted_supplied_and_default_args()

    @property
    def all_args(self) -> MappingProxyType:
        return MappingProxyType(self.bound_args | self.default_bound_args)

    @property
    def abog(self) -> MappingProxyType[str, Any]:
        # TODO: actually change to MappingProxyType? DictWillNotAllowWrites was in place for years.
        return self.default_bound_args | self.context.bog.get_public_supplied_args()

    def _get_infra_abog(self) -> MappingProxyType[str, Any]:
        return self.default_bound_args | self.context.bog.all_supplied_args()

    def _get_auto_injected_arg(self, arg_name: str):
        return self.context.auto_inject_reg().get(arg_name)

    @property
    def uid(self):
        # services should always declare "uid: AutoInject[Uid]" as an arg to automatically receive
        # a Uid, but since we have this legacy mechanism, use auto_inject_reg
        # to always supply the Uid
        return self._get_auto_injected_arg("uid")

    #######################
    # Enqueuing child tasks

    _PENDING = "pending"
    _UNBLOCKED = "unblocked"

    @property
    def pending_enqueued_children(self) -> list[FxAsyncResult]:
        return [
            child_ar
            for child_ar, child_ar_state in self.context.enqueued_children.items()
            if child_ar_state == self._PENDING
        ]

    def _remove_enqueued_child(self, child_result: FxAsyncResult):
        if child_result in self.context.enqueued_children:
            del self.context.enqueued_children[child_result]

    def _update_child_state(self, child_result: FxAsyncResult, state: str):
        self.context.enqueued_children[child_result] = state

    def wait_for_any_children(
        self,
        max_wait: float | RunTimeReserve | None = None,
        poll_max_wait: float | None = None,
        callbacks: Iterable[WaitLoopCallBack] = (),
    ) -> Generator[FxAsyncResult, None, None]:
        """Wait for any of the enqueued child tasks to run and complete"""
        for completed_child_result in ManyFxAsyncResults.fx_ars_from_list(
            self.pending_enqueued_children
        ).get_as_completed(
            max_wait=max_wait,
            poll_max_wait=poll_max_wait,
            callbacks=callbacks,
        ):
            self._update_child_state(completed_child_result, self._UNBLOCKED)
            yield completed_child_result

    def wait_for_children(
        self,
        pending_only=True,
        forget: bool = False,
        raise_exception_on_failure: bool = True,
        max_wait: float | RunTimeReserve | None = None,
        callbacks: Iterable[WaitLoopCallBack] = (),
        **kwargs,
    ):
        """Wait for all enqueued child tasks to run and complete"""
        if pending_only:
            wait_child_ars = self.pending_enqueued_children
        else:
            wait_child_ars = list(self.context.enqueued_children.keys())

        self.wait_for_specific_children(
            child_results=wait_child_ars,
            forget=forget,
            raise_exception_on_failure=raise_exception_on_failure,
            max_wait=max_wait,
            callbacks=callbacks,
        )

    def _forget_child_result(self, child_result: FxAsyncResult):
        """Forget results of the tree rooted at the "chain-head" of child_result, while skipping subtrees in
        skip_subtree_nodes, as well as nodes in do_not_forget_nodes.

        """
        logger.debug("Forgetting results")

        skip_subtree_nodes: set[str] = set()

        enqueue_once_subtree_nodes = get_current_enqueue_child_once_uids(self.backend)
        if enqueue_once_subtree_nodes:
            skip_subtree_nodes.update(enqueue_once_subtree_nodes)
            logger.debug(f"Enqueue once subtree nodes: {enqueue_once_subtree_nodes}")

        cache_enabled_subtree_nodes = get_current_cache_enabled_uids(self.backend)
        if cache_enabled_subtree_nodes:
            skip_subtree_nodes.update(cache_enabled_subtree_nodes)
            logger.debug(f"Cache-enabled  subtree nodes: {cache_enabled_subtree_nodes}")

        if report_nodes := get_current_reports_uids(self.backend):
            logger.debug(f"Report nodes: {report_nodes}")

        forget_chain_results(
            child_result,
            skip_subtree_nodes=skip_subtree_nodes,
            do_not_forget_nodes=report_nodes,
        )
        # Since we forget the child, we need to also remove it from the list of enqueued_children
        self._remove_enqueued_child(child_result)

    def forget_specific_children_results(self, child_results: list[FxAsyncResult]):
        """Forget results for the explicitly provided child_results"""
        for child in child_results:
            self._forget_child_result(child)

    def wait_for_specific_children(
        self,
        child_results: FxAsyncResult | list[FxAsyncResult],
        forget: bool = False,
        raise_exception_on_failure: bool = True,
        max_wait: float | RunTimeReserve | None = None,
        callbacks: Iterable[WaitLoopCallBack] = (),
    ):
        """Wait for the explicitly provided child_results to run and complete"""

        async_results = ManyFxAsyncResults.create_fx_ars(child_results)
        if async_results:
            logger.debug(f"Waiting for enqueued children: {async_results}")
            try:
                async_results.wait_for_all(
                    raise_on_failure=raise_exception_on_failure,
                    max_wait=max_wait,
                    callbacks=callbacks,
                )
            finally:
                for r in async_results:
                    self._update_child_state(r, self._UNBLOCKED)
                if forget:
                    self.forget_specific_children_results([r for r in async_results])

    @staticmethod
    def is_mc_queue(queue: str | None) -> bool:
        # There is only ever one mc in a run, never one per spawn group, so
        # its queue is never suffixed and nothing but an exact match is it.
        return queue == FxBuiltinQueues.MC.value

    def get_worker_queue(self) -> str | None:
        hostname = self.request.hostname
        workername = hostname and FxWorkerTypes.get_subworker_name(hostname)
        if workername == self.request.hostname:
            return self.get_request_queue()
        else:
            return workername

    def get_request_queue(self) -> str | None:
        # noinspection PyBroadException
        try:
            return self.request.delivery_info["routing_key"]
        except (AttributeError, KeyError, TypeError):
            return None

    def _resolve_queue(self, queue: str | None) -> str | None:
        if queue == AUTO_QUEUE:
            current_queue = self.get_request_queue()
            if current_queue and self.is_mc_queue(current_queue):
                queue = current_queue
            else:
                queue = self.get_worker_queue()

        # This is not fool proof, since a "master" can have multiple queue names, still causing a deadlock
        if queue and queue.startswith("master") and queue == self.get_request_queue():
            raise SchedulingDeadlockException(
                "Microservices running on 'master' cannot schedule on master. This results in a deadlock"
            )

        return queue

    def enqueue_child(
        self,
        chain: SignatureX,
        queue: str | None = None,
        priority: int | None = None,
        soft_time_limit: int | RunTimeReserve | None = None,
        add_to_enqueued_children: bool = True,
        block: bool = False,
        raise_exception_on_failure: bool | None = None,
        forget: bool | None = None,
        max_wait: float | RunTimeReserve | None = None,
        callbacks: Iterable[WaitLoopCallBack] = (),
        enqueue_once_key: str | None = None,
        **kwargs,
    ) -> FxAsyncResult:
        """Schedule a child task to run"""

        if raise_exception_on_failure is not None:
            if not block:
                raise ValueError(
                    "Cannot control exceptions on child failure if we don't block"
                )
            # Only set it if not None, otherwise we want to leave the downstream default
            raise_on_failure = raise_exception_on_failure
        else:
            raise_on_failure = block

        if isinstance(chain, InjectArgs):
            return FxEagerResult(
                ret_value=chain.kwargs,
                state=celery.states.SUCCESS,
                app=self.app,
            )

        if forget is None:
            # Nothing was asked for either way, so fall back to what the enqueued tasks
            # declared via @app.task(forget=True) -- but only when this call waits for the
            # results, and so can snapshot them before dropping them. A non-blocking
            # enqueue makes the child drop its own results at its postrun instead, which
            # would pull them out from under a caller that never asked to give them up.
            forget = forget_declared_by_task = block and chain.declares_forget()
        else:
            forget_declared_by_task = False

        if resolved_queue := self._resolve_queue(queue):
            chain.set_queue(resolved_queue)

        if priority is not None:
            chain.set_priority(priority)

        if soft_time_limit is not None:
            # `is not None`, not truthiness: RunTimeReserve(0) means "all the run time
            # that's left", which is a real limit rather than an absent one.
            chain.set_soft_time_limit(soft_time_limit)

        enqueue_once_spec = _setup_enqueue_once(self, enqueue_once_key)
        apply = enqueue_once_spec is None or enqueue_once_spec[0] == 1
        if apply:
            child_result = chain.apply_async_x(
                self.context.bog.get_auto_inject_registry()
            )
            if enqueue_once_spec:
                self.backend.set(enqueue_once_spec[1], child_result.id)
                add_enqueue_child_once_uid_to_db(self.backend, child_result.id)
                logger.debug(f"Key {enqueue_once_spec[1]} set to {child_result.id}")
            if add_to_enqueued_children:
                self._update_child_state(child_result, self._PENDING)
        else:
            assert enqueue_once_key and enqueue_once_spec
            child_result = _get_already_enqueued_once_result(
                self,
                enqueue_once_key,
                enqueue_once_spec[1],
            )

        if block:
            try:
                child_result.fx_wait(
                    raise_on_failure=raise_on_failure,
                    max_wait=max_wait,
                    callbacks=callbacks,
                )
            finally:
                if apply and add_to_enqueued_children:
                    self._update_child_state(child_result, self._UNBLOCKED)
                if forget:
                    if enqueue_once_spec is None:
                        eager_fx_ar = FxEagerResult(fx_ar=child_result)
                        self.forget_specific_children_results([child_result])
                        child_result = eager_fx_ar
                    else:
                        # only worth an error when forgetting was actually asked for;
                        # a task declaring it gets enqueued this way all the time.
                        log = logger.debug if forget_declared_by_task else logger.error
                        log(
                            f"Since {chain.get_label()} is being enqueued once, it cannot be forgotten."
                        )
        elif forget:
            child_result.set_fx_forget()

        return child_result

    def enqueue_child_and_get_results(
        self,
        chain: SignatureX,
        queue: str | None = AUTO_QUEUE,
        priority: int | None = None,
        soft_time_limit: int | RunTimeReserve | None = None,
        return_keys: str | tuple[str, ...] = (),
        return_keys_only: bool = True,
        merge_children_results: bool = False,
        extract_from_parents: bool = True,
        forget: bool | None = None,
        raise_exception_on_failure: bool = True,
        max_wait: float | RunTimeReserve | None = None,
        callbacks: Iterable[WaitLoopCallBack] = (),
        block: bool = True,
        enqueue_once_key: str | None = None,
    ) -> dict[str, Any]:
        """Apply a ``chain``, and extract results from it.

        This is a better version of `enqueue_child_and_extract` where the defaults for
        `extract_from_children` and `extract_task_returns_only` defaults are more intuitive.

        Note:
            This is shorthand for :meth:`enqueue_child` followed with :meth:`get_results`.

        Args:
            *args: Tuple of args required by  :meth:`enqueue_child`
            return_keys: A single return key string, or a tuple of keys to extract from the task results.
                The default value of :const:`None` will return a dictionary of key/value pairs for the returned results.
            return_keys_only: If set, only return results for keys specified by the tasks' `@returns`
                decorator or :attr:`returns` attribute, otherwise, returns will include key/value pairs from the BoG.
            merge_children_results: If set, extract and merge results from the children tasks as well.

            extract_from_parents: If set, will consider all results returned from tasks of the given chain (parents
                of the last task). Else will consider only results returned by the last task of the chain.
            **kwargs: Other options to :meth:`enqueue_child`

        Returns:
            The returns of `get_results`.

        See Also:
            get_results
        """
        chain_result = self.enqueue_child_and_extract(
            chain=chain,
            queue=queue,
            priority=priority,
            soft_time_limit=soft_time_limit,
            return_keys=return_keys,
            extract_from_children=merge_children_results,
            extract_task_returns_only=return_keys_only,
            extract_from_parents=extract_from_parents,
            forget=forget,
            raise_exception_on_failure=raise_exception_on_failure,
            max_wait=max_wait,
            callbacks=callbacks,
            block=block,
            enqueue_once_key=enqueue_once_key,
        )
        return chain_result

    def AsyncResult(self, task_id, **kwargs) -> FxAsyncResult:
        return super().AsyncResult(task_id, **kwargs)

    def enqueue_child_and_extract(
        self,
        chain: SignatureX,
        queue: str | None = AUTO_QUEUE,
        priority: int | None = None,
        soft_time_limit: int | RunTimeReserve | None = None,
        return_keys: str | tuple[str, ...] = (),
        extract_from_children: bool = True,
        extract_task_returns_only: bool = False,
        enqueue_once_key: str | None = None,
        extract_from_parents: bool | None = None,
        forget: bool | None = None,
        raise_exception_on_failure: bool = True,
        max_wait: float | RunTimeReserve | None = None,
        callbacks: Iterable[WaitLoopCallBack] = (),
        block=True,
    ) -> tuple | dict:
        """Apply a ``chain``, and extract results from it.

        Args:
            *args: Tuple of args required by  :meth:`enqueue_child`
            return_keys: A single return key string, or a tuple of keys to extract from the task results.
                The default value of :const:`None` will return a dictionary of key/value pairs for the returned results.
            extract_from_children: If set, extract and merge results from the children tasks as well.
            extract_task_returns_only: If set, only return results for keys specified by the tasks' `@returns`
                decorator or :attr:`returns` attribute, otherwise, returns will include key/value pairs from the BoG.
            enqueue_once_key: a string key, which, if set will be used to check if this task needs to be run,
            extract_from_parents: If set, will consider all results returned from tasks of the given chain (parents
                of the last task). Else will consider only results returned by the last task of the chain.
                NOTE: Will not work on reconstituted AsyncResult objects, such as those sometimes created by
                the enqueue_once API.
            **kwargs: Other options to :meth:`enqueue_child`

        Returns:
            The returns of `extract_and_filter`.

        """

        if enqueue_once_key:
            if extract_from_parents is None:
                extract_from_parents = False
            if extract_from_parents and chain.is_multi_chain():
                raise ValueError(
                    "Unable to extract returns from parents when using enqueue_once_key."
                )

        if extract_from_parents is None:
            extract_from_parents = True

        if not block:
            logger.warning(
                f"enqueue_child_and_extract ignored block={block}, "
                "since it needs to block in order to extract results"
            )
            block = True

        result_promise = self.enqueue_child(
            chain=chain,
            queue=queue,
            priority=priority,
            soft_time_limit=soft_time_limit,
            block=block,
            forget=forget,
            raise_exception_on_failure=raise_exception_on_failure,
            max_wait=max_wait,
            callbacks=callbacks,
            enqueue_once_key=enqueue_once_key,
        )

        if result_promise:  # FIXME: inject arg bugs.
            results = result_promise.legacy_extract_results(
                return_keys=return_keys,
                merge_children_results=extract_from_children,
                return_keys_only=extract_task_returns_only,
                extract_from_parents=extract_from_parents,
            )
        else:
            results = {}

        return results

    def _send_flame_additional_child(self, additional_child_uuid):
        self.send_firex_event_raw({ADDITIONAL_CHILDREN_KEY: [additional_child_uuid]})

    @typing.overload
    def enqueue_many(
        self,
        chains: Sequence[SignatureX],
        max_parallel_chains=15,
        block=False,
        raise_on_failure=False,
        forget: bool | None = None,
        max_wait: float | RunTimeReserve | None = None,
        callbacks: Iterable[WaitLoopCallBack] = (),
    ) -> ManyFxAsyncResults[int]: ...

    @typing.overload
    def enqueue_many(
        self,
        chains: Mapping[K, SignatureX],
        max_parallel_chains=15,
        block=False,
        raise_on_failure=False,
        forget: bool | None = None,
        max_wait: float | RunTimeReserve | None = None,
        callbacks: Iterable[WaitLoopCallBack] = (),
    ) -> ManyFxAsyncResults[K]: ...

    def enqueue_many(
        self,
        chains: Sequence[SignatureX] | Mapping[K, SignatureX],
        max_parallel_chains=15,
        block=False,
        raise_on_failure=False,
        forget: bool | None = None,
        max_wait: float | RunTimeReserve | None = None,
        callbacks: Iterable[WaitLoopCallBack] = (),
    ) -> ManyFxAsyncResults[Any]:
        """
        Execute the provided Signatures/Chains in parallel and return their results.
        Sequence inputs use positional integer keys; mapping inputs preserve their keys.
        """
        start = time.monotonic()
        keyed_chains = (
            chains if isinstance(chains, Mapping) else dict(enumerate(chains))
        )
        will_wait = block or raise_on_failure
        promises_by_key: dict[Any, FxAsyncResult] = {}
        scheduled: list[FxAsyncResult] = []
        for key, c in keyed_chains.items():
            if len(scheduled) >= max_parallel_chains:
                # Reach the max allowed parallel chains, wait for one to complete before scheduling the next one.
                completed_ar = ManyFxAsyncResults.fx_ars_from_list(
                    scheduled
                ).wait_for_any(
                    raise_on_failure=False,  # handled below
                )
                scheduled.remove(completed_ar)

            # Schedule the next child
            logger.debug(f"Enqueueing: {c.get_label()}")
            promise = self.enqueue_child(
                c,
                # Chains are always enqueued non-blocking so that they run in parallel,
                # which leaves enqueue_child no chance to wait for and snapshot results
                # it was asked to forget. Where this call waits below, it forgets them
                # itself afterwards rather than let each child drop its own results at
                # postrun while the wait is still reading them.
                forget=False if will_wait else forget,
                callbacks=callbacks,
                block=False,
            )
            scheduled.append(promise)
            promises_by_key[key] = promise

        many_ars = ManyFxAsyncResults.fx_ars_from_dict(promises_by_key)

        if will_wait:
            if isinstance(max_wait, RunTimeReserve):
                # Already absolute -- it resolves against the run's deadline, so the time
                # spent enqueueing above is accounted for without subtracting anything.
                remaining_max_wait = max_wait
            elif max_wait is not None:
                remaining_max_wait = max(
                    0,
                    (start + max_wait) - time.monotonic(),
                )
            else:
                remaining_max_wait = None
            many_ars.wait_for_all(
                raise_on_failure=raise_on_failure,
                max_wait=remaining_max_wait,
            )
            many_ars = self._forget_waited_chains(keyed_chains, promises_by_key, forget)
        return many_ars

    def _forget_waited_chains(
        self,
        keyed_chains: Mapping[Any, SignatureX],
        promises_by_key: dict[Any, FxAsyncResult],
        forget: bool | None,
    ) -> ManyFxAsyncResults[Any]:
        """
        Drop the results of the chains that asked to be forgotten, now that they
        have been waited on, and report every chain's results either way.

        Each forgotten promise is replaced by a snapshot of what it resolved to, so
        that the caller still receives the results it waited for.
        """
        for key, chain in keyed_chains.items():
            # each chain declares forget independently, so it resolves per chain.
            if not (chain.declares_forget() if forget is None else forget):
                continue

            promise = promises_by_key[key]
            promises_by_key[key] = FxEagerResult(fx_ar=promise)
            self.forget_specific_children_results([promise])

        return ManyFxAsyncResults.fx_ars_from_dict(promises_by_key)

    def enqueue_in_parallel(
        self,
        chains: Sequence[SignatureX],
        max_parallel_chains=15,
        wait_for_completion=True,
        raise_exception_on_failure=False,
        forget: bool | None = None,
        max_wait: float | RunTimeReserve | None = None,
        callbacks: Iterable[WaitLoopCallBack] = (),
        **_kwargs,
    ) -> list[FxAsyncResult]:
        """
        This method executes the provided list of Signatures/Chains in parallel
        and returns the associated list of "async_result" objects.
        The results are returned in the same order as the input Signatures/Chains.
        """
        if _kwargs:
            logger.error(f"Ignoring unexpected arguments: {_kwargs}")

        many_ars = self.enqueue_many(
            chains=chains,
            max_parallel_chains=max_parallel_chains,
            block=wait_for_completion,
            raise_on_failure=raise_exception_on_failure,
            forget=forget,
            max_wait=max_wait,
            callbacks=callbacks,
        )
        return [r for r in many_ars]

    def enqueue_child_from_spec(
        self,
        task_spec: TaskEnqueueSpec,
        inject_args: dict | None = None,
    ):
        args_to_inject = self.abog.copy() if task_spec.inject_abog else {}
        args_to_inject.update(inject_args or {})
        if args_to_inject:
            chain = InjectArgs(**args_to_inject) | task_spec.signature
        else:
            chain = task_spec.signature
        logger.debug(f"Enqueuing {task_spec}")
        self.enqueue_child(chain, **(task_spec.enqueue_opts or {}))

    def revoke_nonready_children(self) -> None:
        if nonready_children := [
            c for c in self.context.enqueued_children if not c.fx_is_ready()
        ]:
            logger.info("Nonready children of current task exist.")
            for child_ar in nonready_children:
                logger.debug(f"Revoking child {child_ar.fx_get_name()}")

            # Signal every child before waiting so multiple unresponsive children
            # consume one bounded settlement wait instead of one wait each. Settled
            # includes postrun, so this single wait also confirms the tasks stopped
            # running. Preserve the former two 2-minute phases as one shared budget.
            ManyFxAsyncResults.fx_ars_from_list(nonready_children).revoke_non_ready(
                max_wait=_REVOKE_CHILDREN_SETTLEMENT_TIMEOUT
            )

            for child_ar in nonready_children:
                self._update_child_state(child_ar, self._UNBLOCKED)

    def revoke_child(self, result: FxAsyncResult) -> list[FxAsyncResult]:
        logger.debug(f"Revoking child {result.fx_get_name()}")
        revoked_results = result.get_chain_ancestors_as_many().revoke_non_ready()
        self._update_child_state(result, self._UNBLOCKED)
        return list(revoked_results)

    @property
    def root_logger_file_handler(self) -> WatchedFileHandler:
        return next(
            handler
            for handler in logger.root.handlers
            if isinstance(handler, WatchedFileHandler)
        )

    @property
    def worker_log_file(self):
        return self.root_logger_file_handler.baseFilename

    @property
    def file_logging_dirpath(self):
        if self._file_logging_dir_path:
            return self._file_logging_dir_path
        else:
            self._file_logging_dir_path = os.path.dirname(self.worker_log_file)
            return self._file_logging_dir_path

    @property
    def logs_dir_for_worker(self):
        if self._logs_dir_for_worker:
            return self._logs_dir_for_worker
        else:
            self._logs_dir_for_worker = os.path.dirname(self.file_logging_dirpath)
            return self._logs_dir_for_worker

    def get_task_logging_dirpath_from_request(self, request):
        # Sometimes self.request isn't populated correctly, so we need to use this version instead of the property
        if self._task_logging_dirpath:
            return self._task_logging_dirpath
        else:
            _task_logging_dirpath = os.path.join(
                self.file_logging_dirpath, request.hostname
            )
            if not os.path.exists(_task_logging_dirpath):
                os.makedirs(_task_logging_dirpath, exist_ok=True)
            self._task_logging_dirpath = _task_logging_dirpath
            return self._task_logging_dirpath

    @property
    def task_logging_dirpath(self):
        return self.get_task_logging_dirpath_from_request(request=self.request)

    @property
    def task_log_url(self):
        if self.app.conf.install_config.has_viewer():
            # FIXME: there must be a more direct way of getting this relative path.
            log_entry_rel_run_root = os.path.relpath(
                self.task_logfile, self.app.conf.logs_dir
            )
            return self.app.conf.install_config.get_log_entry_url(
                log_entry_rel_run_root
            )
        else:
            return self.task_logfile

    def get_task_logfile_from_request(self, request):
        # Sometimes self.request isn't populated correctly, so we need to use this version instead of the property
        return self.get_task_logfile(
            self.get_task_logging_dirpath_from_request(request=request),
            self.name,
            request.id,
        )

    @property
    def task_logfile(self):
        return self.get_task_logfile_from_request(request=self.request)

    @classmethod
    def get_task_logfile(cls, task_logging_dirpath, task_name, uuid):
        return os.path.join(
            task_logging_dirpath, cls.get_task_logfilename(task_name, uuid)
        )

    @staticmethod
    def get_task_logfilename(task_name, uuid) -> str:
        return f"{task_name}_{uuid}.html"

    @property
    def worker_log_url(self):
        worker_log_url = self.worker_log_file
        task_label = self.task_label
        if task_label:
            worker_log_url = urljoin(worker_log_url, f"#{task_label}")
        return worker_log_url

    def write_task_log_html_header(self):
        base_dir = self.task_logging_dirpath
        worker_name = self.request.hostname
        worker_hostname = worker_name.split("@", 1)[-1]
        html_header = JINJA_ENV.get_template("log_template.html").render(
            firex_stylesheet=get_firex_css_filepath(
                self.app.conf.resources_dir, relative_from=base_dir
            ),
            logo=get_firex_logo_filepath(
                self.app.conf.resources_dir, relative_from=base_dir
            ),
            firex_id=self.app.conf.uid,
            link_for_logo=self.app.conf.link_for_logo,
            header_main_title=self.name_without_orig,
            worker_log_url=os.path.relpath(self.worker_log_url, base_dir),
            worker_name=worker_name,
            worker_hostname=worker_hostname,
        )

        with open(self.task_logfile, "w") as f:
            f.write(html_header)

    def add_task_logfile_handler(self):
        task_logfile = self.task_logfile

        if not os.path.isfile(task_logfile):
            self.write_task_log_html_header()

        self._temp_loghandlers = {}
        fh_root = WatchedFileHandler(task_logfile, mode="a+")
        fh_root.setFormatter(self.root_logger_file_handler.formatter)
        logger.root.addHandler(fh_root)
        self._temp_loghandlers[logger.root] = fh_root

        task_logger = get_logger("celery.task")
        fh_task = logging.FileHandler(task_logfile, mode="a+")
        original_file_handler = next(
            handler
            for handler in task_logger.handlers
            if isinstance(handler, WatchedFileHandler)
        )
        fh_task.setFormatter(original_file_handler.formatter)
        task_logger.addHandler(fh_task)
        self._temp_loghandlers[task_logger] = fh_task

    def remove_task_logfile_handler(self):
        if self._temp_loghandlers:
            for _logger, _handler in self._temp_loghandlers.items():
                _logger.removeHandler(_handler)

    def send_event(self, *args, **kwargs):
        if not self.request.called_directly:
            super().send_event(*args, **kwargs)

    def duration(self, task_id: str | None = None, timeout=15 * 60) -> float | None:
        """How long task_id (by default, the current request's) has been running."""
        if start_time := self.start_time(task_id, timeout=timeout):
            return time.time() - start_time
        return None

    def start_time(self, task_id: str | None = None, timeout=15 * 60) -> float | None:
        if task_id := task_id or self.request.id:
            try:
                return float(
                    self.app.backend_hget_task_attr(
                        task_id, "_fx_start_time", timeout=timeout
                    )
                )
            # Timing is optional diagnostic data and backend implementations vary.
            except Exception:
                logger.debug("Failed to read task start time", exc_info=True)
        return None

    def _get_task_flame_configs(self) -> dict:
        decorator_flame_configs = deepcopy(
            getattr(self.undecorated, "flame_data_configs", {})
        )

        flame_value = get_attr_unwrapped(self, "flame", None)
        task_flame_config = OrderedDict()
        if flame_value:
            if isinstance(flame_value, str):
                # Config is only a key name, fill in default config.
                task_flame_config = OrderedDict(
                    [(flame_value, create_flame_config([]))]
                )
            elif isinstance(flame_value, list):
                # Config is a list of key names, each of which should get a default config.
                # Create list of default configs so that their order is set properly.
                default_flame_configs = []
                for _ in flame_value:
                    default_flame_configs.append(
                        create_flame_config(default_flame_configs)
                    )
                # associated ordered default configs with key names from flame decorator.
                task_flame_config = OrderedDict(
                    [
                        (key_name, default_flame_configs[i])
                        for i, key_name in enumerate(flame_value)
                    ]
                )
            elif isinstance(flame_value, dict):
                task_flame_config = OrderedDict(flame_value)

        return decorator_flame_configs | task_flame_config

    def send_flame(self, data: Mapping[str, Any]):
        if self.request.called_directly:
            return

        if getattr(self.context, "flame_configs", False):

            def safe_format(formatter, fromatter_args, formatter_kwargs):
                try:
                    return formatter(*fromatter_args, **formatter_kwargs)
                except Exception:
                    logger.exception("Failed to format Flame data")
                    return None

            formatted_data = {}
            for flame_key, flame_config in self.context.flame_configs.items():
                # Data can be sent either because it is supplied in the input or if data was registered to be sent
                # 'on_next' during flame_data_config registration.
                if (
                    flame_key in data
                    or flame_config["on_next"]
                    or (flame_key is None or flame_key == "*")
                ):
                    formatter_kwargs = {"task": self} if flame_config["bind"] else {}
                    if flame_key in data:
                        formatter_args = [data[flame_key]]
                    elif flame_config["on_next"]:
                        formatter_args = flame_config["on_next_args"]
                    elif flame_key is None or flame_key == "*":
                        # None means execute formatter with all data.
                        formatter_args = [data]
                    else:
                        formatter_args = []

                    format_result = safe_format(
                        flame_config["formatter"], formatter_args, formatter_kwargs
                    )
                    if format_result is not None:
                        formatted_data[flame_key] = {
                            "value": format_result,
                            "type": flame_config["data_type"],
                            "order": flame_config["order"],
                        }

            if formatted_data:
                self.send_firex_event_raw({"flame_data": formatted_data})
                sent_on_next_keys = [
                    k
                    for k, v in self.context.flame_configs.items()
                    if v["on_next"] and k in formatted_data
                ]
                for k in sent_on_next_keys:
                    self.context.flame_configs[k]["on_next"] = False

    def send_firex_event_raw(self, data: dict[str, Any]):
        self.send_event("task-send-flame", **data)

    def send_firex_html(self, **kwargs):
        formatted_data = {
            flame_key: {"value": html_data, "type": "html", "order": time.time()}
            for flame_key, html_data in kwargs.items()
        }
        self.send_firex_event_raw({"flame_data": formatted_data})

    def send_display_collapse(self, task_uuid: str | None = None):
        """
        Collapse the current task (default), or collapse the task with the supplied UUID.
        """
        if task_uuid is None:
            task_uuid = self.request.id
        formatted_data = {
            FLAME_COLLAPSE_KEY: {
                "value": flame_collapse_formatter(
                    [
                        {
                            "targets": ["self"],
                            "relative_to_nodes": {
                                "type": "task_uuid",
                                "value": task_uuid,
                            },
                        }
                    ],
                    self,
                ),
                "type": "object",
                "order": time.time(),
            }
        }
        self.send_firex_event_raw({"flame_data": formatted_data})

    def init_auto_inject_registry(self, auto_inject_args: list[AutoInjectSpec]):
        """
        Expected to only be called once per run, by the root task. The registry
        created there then propagates to all tasks via the BoG.
        """
        # auto inject pause args, if any.
        pauses = PauseTasks.create_from_abog(self.abog)
        if pauses.pause_tasks_by_name:
            auto_inject_args = auto_inject_args + [
                AutoInjectSpec(PauseTasks, PauseTasks.PAUSE_TASKS_ABOG_KEY, pauses)
            ]

        self.context.bog.init_auto_inject_registry(auto_inject_args)

    def has_dynamic_returns(self) -> bool:
        # If any of the previous keys has a dynamic return, then we can't do any validation
        return any(FireXTask.is_dynamic_return(k) for k in self.return_keys)

    def get_pydantic_convertible_arg_names(self) -> set[str]:
        arg_names = self.context.bog.get_pydantic_convertible_arg_names()
        if self.orig:
            arg_names.update(self.orig.get_pydantic_convertible_arg_names())
        return arg_names


def _setup_enqueue_once(
    task: FireXTask,
    enqueue_once_key: str | None,
) -> tuple[int, str] | None:
    if enqueue_once_key is not None:
        if task.request.retries > 0:
            # NOTE: We presume previous run of the enqueue service failed and needs to rerun, so we use a new key.
            # There is danger here: If we are retrying before originally enqueueing this service, it's possible that
            # a regular enqueue of this service from elsewhere is still running and the new enqueue with the new
            # key will clash with that one
            enqueue_once_key = f"{enqueue_once_key}_{task.request.retries}"
            logger.info(
                f"Enqueue once: set new enqueue key, since this is a retry ({enqueue_once_key})"
            )

        enqueue_child_once_uid_dbkey = get_enqueue_child_once_uid_dbkey(
            enqueue_once_key
        )
        enqueue_child_once_count_dbkey = get_enqueue_child_once_count_dbkey(
            enqueue_once_key
        )
        num_runs_attempted = task.backend.client.incr(enqueue_child_once_count_dbkey)
        return int(num_runs_attempted), enqueue_child_once_uid_dbkey
    else:
        return None


def _get_already_enqueued_once_result(
    task: FireXTask, enqueue_once_key: str, enqueued_once_db_key: str
) -> FxAsyncResult:
    # Someone else is running this; wait for uuid to be set in the backend
    logger.info(
        f"Skipping enqueue of task with enqueue-once key {enqueue_once_key}; "
        f"It's being enqueued by a different owner."
    )

    # Wait for task-id to show up in the backend
    if not (
        task_uuid := _wait_for_backend_key(
            task.backend,
            backend_key=enqueued_once_db_key,
        )
    ):
        # This is unexpected, since we expect uuid to be set by whoever is enqueueing this
        raise WaitOnChainTimeoutError(
            f"Timed out waiting for task-id to be set."
            f" (enqueue-once key: {enqueue_once_key})"
        )

    logger.info(f"{enqueue_once_key} is enqueued with task-id: {task_uuid}")
    task._send_flame_additional_child(task_uuid)
    return FxAsyncResult(task_uuid, app=task.app)


def _wait_for_backend_key(
    backend,
    backend_key: str,
) -> str | None:
    sec_to_wait = 60
    logger.info(f"Checking for task-id; might take up to {sec_to_wait} seconds.")
    loop_start_time = current_time = time.time()
    while (current_time - loop_start_time) < sec_to_wait:
        uid_of_enqueued_task = backend.get(backend_key)
        if uid_of_enqueued_task:
            return uid_of_enqueued_task.decode()
        time.sleep(0.1)
        current_time = time.time()
    return None


def undecorate_func(func):
    undecorated_func = func
    while True:
        try:
            undecorated_func = undecorated_func.__wrapped__
        except AttributeError:
            break
    return undecorated_func


def undecorate(task):
    """:return: the original function that was used to create a microservice"""
    undecorated_func = undecorate_func(task.run)
    if not inspect.ismethod(task.run) or inspect.ismethod(undecorated_func):
        return undecorated_func
    else:
        return MethodType(undecorated_func, task)


def get_attr_unwrapped(fun: Callable | None, attr_name: str, *default_value):
    """
    Unwraps a function and returns an attribute of the root function
    """
    while fun:
        try:
            return getattr(fun, attr_name)
        except AttributeError:
            fun = getattr(fun, "__wrapped__", None)
    if default_value:
        return default_value[0]
    raise AttributeError(attr_name)


def is_jsonable(obj) -> bool:
    """Returns :const:`True` if the `obj` can be serialized via Json,
    otherwise returns :const:`False`
    """
    try:
        json.dumps(obj)
    except TypeError:
        return False
    else:
        return True


def convert_to_serializable(obj, max_recursive_depth=10, _depth=0):

    if obj is None or isinstance(obj, (int, float, str, bool)):
        return obj

    if hasattr(obj, "firex_serializable") and not isinstance(obj, type):
        return obj.firex_serializable()

    if isinstance(obj, datetime):
        obj = obj.isoformat()

    if isinstance(obj, type) and issubclass(obj, enum.Enum):
        return obj.__name__

    if isinstance(obj, pydantic.BaseModel):
        return obj.model_dump(mode="json")
    elif dataclasses.is_dataclass(obj):
        try:
            obj = dataclasses.asdict(obj)
        except TypeError:
            pass  # e.g. enums

    if is_jsonable(obj):
        return obj

    # recursive reference guard.
    if _depth < max_recursive_depth:
        # Full object isn't jsonable, but some contents might be. Try walking the structure to get jsonable parts.
        if isinstance(obj, dict):
            jsonable_dict = {}
            for k, v in obj.items():
                serializable_key = convert_to_serializable(
                    k, max_recursive_depth, _depth + 1
                )
                if isinstance(serializable_key, list):
                    serializable_key = json.dumps(serializable_key)
                jsonable_dict[serializable_key] = convert_to_serializable(
                    v, max_recursive_depth, _depth + 1
                )
            return jsonable_dict

        # Note that it's important this DOES NOT catch strings, and it won't since strings are jsonable.
        if isinstance(obj, Iterable):
            return [
                convert_to_serializable(e, max_recursive_depth, _depth + 1) for e in obj
            ]

    return repr(obj)


def banner(text, ch="=", length=78, content=""):
    if content:
        content = "\n".join(
            [
                "\n".join(textwrap.wrap(line, width=length))
                for line in content.split("\n")
            ]
        )
        content += "\n"
    spaced_text = "\n".join(
        [
            "\n".join(textwrap.wrap(line, width=length, drop_whitespace=False))
            for line in text.split("\n")
        ]
    )
    return (
        "\n"
        + ch * length
        + "\n"
        + spaced_text.center(length, ch)
        + "\n"
        + content
        + ch * length
        + "\n"
    )


class _PausePoints(str, enum.Enum):
    PAUSE_BEFORE = "PAUSE_BEFORE"
    PAUSE_AFTER = "PAUSE_AFTER"
    PAUSE_ON_FAILURE = "PAUSE_ON_FAILURE"


@dataclasses.dataclass
class _TaskPauseRequest:
    task_name: str
    pause_point: _PausePoints
    pause_hours: float


def _listy(val: Any) -> list[str]:
    if isinstance(val, str):
        l = [e.strip() for e in val.split(",") if e.strip()]
    elif isinstance(val, list):
        l = [str(e) for e in val]
    else:
        l = [str(val)]
    return l


DEFAULT_PAUSE = 4


@dataclasses.dataclass
class PauseTasks:
    pause_tasks_by_name: dict[str, list[_TaskPauseRequest]]
    send_pause_email_notification: bool

    PAUSE_TASKS_ABOG_KEY: typing.ClassVar[str] = "pause_tasks_reqs"

    @staticmethod
    def get_cli_opts() -> list[dict]:
        return [
            {
                "task_abog_key": "pause_on",
                "pause_point": _PausePoints.PAUSE_BEFORE,
                "hours_abog_key": "pause_on_hours",
            },
            {
                "task_abog_key": "pause_before",
                "pause_point": _PausePoints.PAUSE_BEFORE,
                "hours_abog_key": "pause_before_hours",
            },
            {
                "task_abog_key": "pause_after",
                "pause_point": _PausePoints.PAUSE_AFTER,
                "hours_abog_key": "pause_after_hours",
            },
            {
                "task_abog_key": "pause_on_failure",
                "pause_point": _PausePoints.PAUSE_ON_FAILURE,
                "hours_abog_key": "pause_on_failure_hours",
            },
        ]

    @staticmethod
    def get_pause_arg_names() -> list[str]:
        args = []
        for o in PauseTasks.get_cli_opts():
            args.append(o["task_abog_key"])
            args.append(o["hours_abog_key"])
        return args

    @staticmethod
    def create_from_abog(abog: typing.Mapping[str, typing.Any]) -> "PauseTasks":
        pause_tasks_by_name: dict[str, list[_TaskPauseRequest]] = {}
        for pause_point_opt in PauseTasks.get_cli_opts():
            if pause_task_val := abog.get(pause_point_opt["task_abog_key"]):
                task_names: list[str] = _listy(pause_task_val)
                pause_duration = float(
                    abog.get(pause_point_opt["hours_abog_key"])
                    or abog.get("pause_duration")
                    or DEFAULT_PAUSE
                )
                for task_name in task_names:
                    if task_name not in pause_tasks_by_name:
                        pause_tasks_by_name[task_name] = []
                    pause_tasks_by_name[task_name].append(
                        _TaskPauseRequest(
                            task_name,
                            pause_point_opt["pause_point"],
                            pause_duration,
                        )
                    )

        if pause_tasks_by_name:
            logger.debug(f"Found pause requests: {pause_tasks_by_name}")

        return PauseTasks(
            pause_tasks_by_name=pause_tasks_by_name,
            send_pause_email_notification=bool(
                abog.get("send_pause_email_notification", True)
            ),
        )

    def pause_point_requested(
        self, task_name: str, point: _PausePoints
    ) -> _TaskPauseRequest | None:
        if pause_specs := self.pause_tasks_by_name.get(task_name):
            return next((ps for ps in pause_specs if ps.pause_point == point), None)
        return None
