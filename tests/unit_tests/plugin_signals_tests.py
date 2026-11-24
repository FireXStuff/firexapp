"""Behavioral coverage for signal handlers inherited by plugin replacements."""

import gc
import weakref
from collections.abc import Callable, Iterator
from functools import partial

import celery.signals
import pytest
from celery.local import PromiseProxy
from celery.utils.dispatch import Signal
from kombu.utils.functional import retry_over_time

from firexapp.plugins import LoadedPlugin
from firexkit.celery_signals import TaskSignalConnections
from firexkit.firex_celery import FireXCelery
from firexkit.task import FireXTask
from firexkit.testing import ut_backed_celery_app


@pytest.fixture
def plugin_app() -> Iterator[FireXCelery]:
    # No workers, broker, or process-wide FireX signal handlers are needed.
    with ut_backed_celery_app(fx_expect_tasks=False) as app:
        yield app


@pytest.fixture
def task_signal(monkeypatch: pytest.MonkeyPatch) -> Signal:
    signal = Signal(name="plugin-signal-copy-test")
    # Discovery sees a real Celery signal, without modifying shared registrations.
    monkeypatch.setattr(celery.signals, "task_postrun", signal)
    return signal


def _task(app: FireXCelery, name: str, *, lazy: bool = False) -> FireXTask:
    @app.task(
        base=FireXTask,
        name=name,
        lazy=lazy,
        shared=False,
        check_name_for_override_posfix=False,
    )
    def task() -> None:
        pass

    assert isinstance(task, FireXTask)
    return task


def _replacement(app: FireXCelery, original: FireXTask) -> FireXTask:
    return app.fx_plugins_reg.create_replacement_task(
        app, original, name_postfix="_orig", sigs=TaskSignalConnections.capture()
    )


def _receiver(calls: list[tuple[str, object]], label: str) -> Callable[..., str]:
    def receive(*, sender: object, **_kwargs: object) -> str:
        calls.append((label, sender))
        return label

    return receive


@pytest.mark.parametrize("lazy", [False, True], ids=["concrete-task", "task-proxy"])
def test_replacement_inherits_only_its_senders_handlers(
    plugin_app: FireXCelery, task_signal: Signal, lazy: bool
) -> None:
    original = _task(plugin_app, "signal_tests.original", lazy=lazy)
    if lazy:
        assert type(original) is PromiseProxy
    unrelated = _task(plugin_app, "signal_tests.unrelated")
    calls: list[tuple[str, object]] = []
    global_receiver = _receiver(calls, "global")
    original_receiver = _receiver(calls, "original")
    unrelated_receiver = _receiver(calls, "unrelated")
    task_signal.connect(global_receiver, weak=False)
    task_signal.connect(original_receiver, sender=original, weak=False)
    task_signal.connect(unrelated_receiver, sender=unrelated, weak=False)
    # Resolve a deferred sender registration as normal plugin discovery does.
    assert original.name == "signal_tests.original"

    replacement = _replacement(plugin_app, original)

    for sender, receiver, label in (
        (replacement, original_receiver, "original"),
        (original, original_receiver, "original"),
        (unrelated, unrelated_receiver, "unrelated"),
    ):
        calls.clear()
        assert task_signal.send(sender=sender) == [
            (global_receiver, "global"),
            (receiver, label),
        ]
        assert calls == [("global", sender), (label, sender)]


def test_replacement_forwards_signal_arguments(
    plugin_app: FireXCelery, task_signal: Signal
) -> None:
    original = _task(plugin_app, "signal_tests.original")
    calls: list[tuple[object, object, object]] = []

    def receive(
        *, signal: object, sender: object, value: object, **_kwargs: object
    ) -> object:
        calls.append((signal, sender, value))
        return value

    task_signal.connect(receive, sender=original)
    replacement = _replacement(plugin_app, original)
    value = object()

    assert task_signal.send(sender=replacement, value=value) == [(receive, value)]
    assert calls == [(task_signal, replacement, value)]


def test_same_receiver_can_have_global_and_sender_specific_registrations(
    plugin_app: FireXCelery, task_signal: Signal
) -> None:
    original = _task(plugin_app, "signal_tests.original")
    calls: list[tuple[str, object]] = []
    receive = _receiver(calls, "both")
    task_signal.connect(receive, weak=False)
    task_signal.connect(receive, sender=original, weak=False)

    replacement = _replacement(plugin_app, original)

    assert task_signal.send(sender=replacement) == [(receive, "both")] * 2
    assert calls == [("both", replacement)] * 2


@pytest.mark.parametrize("weak", [False, True], ids=["strong", "weak"])
@pytest.mark.parametrize("drop_before_copy", [False, True])
def test_copy_preserves_function_receiver_lifetime(
    plugin_app: FireXCelery,
    task_signal: Signal,
    weak: bool,
    drop_before_copy: bool,
) -> None:
    original = _task(plugin_app, "signal_tests.original")
    calls: list[tuple[str, object]] = []
    keepalive = [_receiver(calls, "function")]
    ref = weakref.ref(keepalive[0])
    task_signal.connect(keepalive[0], sender=original, weak=weak)
    if drop_before_copy:
        keepalive.clear()
        gc.collect()

    replacement = _replacement(plugin_app, original)
    task_signal.send(sender=replacement)
    assert calls == ([] if weak and drop_before_copy else [("function", replacement)])
    calls.clear()
    keepalive.clear()
    gc.collect()

    assert (ref() is None) is weak
    task_signal.send(sender=original)
    task_signal.send(sender=replacement)
    assert calls == (
        [] if weak else [("function", original), ("function", replacement)]
    )


@pytest.mark.parametrize("weak", [False, True], ids=["strong", "weak"])
def test_copy_preserves_bound_method_receiver_lifetime(
    plugin_app: FireXCelery, task_signal: Signal, weak: bool
) -> None:
    original = _task(plugin_app, "signal_tests.original")
    calls: list[object] = []

    class Listener:
        def receive(self, *, sender: object, **_kwargs: object) -> None:
            calls.append(sender)

    listener = Listener()
    ref = weakref.ref(listener)
    task_signal.connect(listener.receive, sender=original, weak=weak)
    replacement = _replacement(plugin_app, original)
    task_signal.send(sender=replacement)
    assert calls == [replacement]
    calls.clear()
    del listener
    gc.collect()

    assert (ref() is None) is weak
    task_signal.send(sender=original)
    task_signal.send(sender=replacement)
    assert calls == ([] if weak else [original, replacement])


@pytest.mark.parametrize("weak", [False, True], ids=["strong", "weak"])
def test_snapshot_does_not_promote_weak_receivers_to_strong_references(
    plugin_app: FireXCelery, task_signal: Signal, weak: bool
) -> None:
    original = _task(plugin_app, "signal_tests.original")
    calls: list[tuple[str, object]] = []
    receive = _receiver(calls, "handler")
    ref = weakref.ref(receive)
    task_signal.connect(receive, sender=original, weak=weak)
    snapshot = TaskSignalConnections.capture([task_signal])

    del receive
    gc.collect()
    assert (ref() is None) is weak
    replacement = _task(plugin_app, "signal_tests.original_orig")
    snapshot.copy_to(original, replacement)

    task_signal.send(sender=replacement)
    assert calls == ([] if weak else [("handler", replacement)])


def test_snapshot_keeps_batch_membership_without_changing_source_connections(
    plugin_app: FireXCelery, task_signal: Signal
) -> None:
    original = _task(plugin_app, "signal_tests.original")
    calls: list[tuple[str, object]] = []
    early = _receiver(calls, "early")
    late = _receiver(calls, "late")
    task_signal.connect(early, sender=original, weak=False)
    snapshot = TaskSignalConnections.capture([task_signal])
    task_signal.connect(late, sender=original, weak=False)
    replacement = _task(plugin_app, "signal_tests.original_orig")

    snapshot.copy_to(original, replacement)

    assert task_signal.send(sender=replacement) == [(early, "early")]
    assert task_signal.send(sender=original) == [(early, "early"), (late, "late")]


@pytest.mark.parametrize("weak", [False, True], ids=["strong", "weak"])
def test_snapshot_rejects_non_callable_receiver_data(
    plugin_app: FireXCelery,
    task_signal: Signal,
    monkeypatch: pytest.MonkeyPatch,
    weak: bool,
) -> None:
    original = _task(plugin_app, "signal_tests.original")
    receive = _receiver([], "handler")
    task_signal.connect(receive, sender=original)
    key, _stored = task_signal.receivers[0]

    class NotAReceiver:
        pass

    invalid = NotAReceiver()
    # Simulate malformed third-party data without weakening the declared types.
    monkeypatch.setattr(
        task_signal, "receivers", [(key, weakref.ref(invalid) if weak else invalid)]
    )
    snapshot = TaskSignalConnections.capture([task_signal])
    replacement = _task(plugin_app, "signal_tests.original_orig")

    with pytest.raises(TypeError, match="Unsupported Celery signal receiver"):
        snapshot.copy_to(original, replacement)


def test_dispatch_ids_preserve_distinct_registrations_and_allow_disconnect(
    plugin_app: FireXCelery, task_signal: Signal
) -> None:
    original = _task(plugin_app, "signal_tests.original")
    calls: list[tuple[str, object]] = []
    receive = _receiver(calls, "handler")
    duplicate = _receiver(calls, "must-not-register")
    task_signal.connect(receive, sender=original, dispatch_uid="first", weak=False)
    task_signal.connect(duplicate, sender=original, dispatch_uid="first", weak=False)
    task_signal.connect(receive, sender=original, dispatch_uid="second", weak=False)

    replacement = _replacement(plugin_app, original)

    assert task_signal.send(sender=replacement) == [(receive, "handler")] * 2
    assert calls == [("handler", replacement)] * 2
    assert task_signal.disconnect(sender=replacement, dispatch_uid="first")
    assert task_signal.send(sender=replacement) == [(receive, "handler")]
    assert task_signal.disconnect(sender=replacement, dispatch_uid="second")
    assert task_signal.send(sender=replacement) == []
    assert task_signal.send(sender=original) == [(receive, "handler")] * 2


@pytest.mark.parametrize("dispatch_uid", [None, "retry-handler"])
def test_copy_retains_retry_wrapper_and_its_disconnect_identity(
    plugin_app: FireXCelery,
    task_signal: Signal,
    monkeypatch: pytest.MonkeyPatch,
    dispatch_uid: str | None,
) -> None:
    # Exercise real retry behavior, but never sleep or retry indefinitely.
    monkeypatch.setattr(
        "celery.utils.dispatch.signal.retry_over_time",
        partial(
            retry_over_time,
            max_retries=1,
            interval_start=0,
            interval_step=0,
            interval_max=0,
        ),
    )
    original = _task(plugin_app, "signal_tests.original")
    calls: list[object] = []

    def receive(*, sender: object, **_kwargs: object) -> str:
        calls.append(sender)
        if len(calls) % 2:
            raise RuntimeError("retry once")
        return "recovered"

    if dispatch_uid is None:
        wrapped = task_signal.connect(receive, sender=original, retry=True)
    else:
        wrapped = task_signal.connect(
            receive, sender=original, retry=True, dispatch_uid=dispatch_uid
        )
    replacement = _replacement(plugin_app, original)

    assert task_signal.send(sender=replacement) == [(wrapped, "recovered")]
    assert calls == [replacement, replacement]
    assert task_signal.disconnect(
        receive, sender=replacement, dispatch_uid=dispatch_uid
    )
    assert task_signal.send(sender=replacement) == []
    assert task_signal.send(sender=original) == [(wrapped, "recovered")]
    assert calls == [replacement, replacement, original, original]


def test_override_chain_keeps_each_tasks_handlers_on_its_own_replacement(
    plugin_app: FireXCelery, task_signal: Signal
) -> None:
    core = _task(plugin_app, "signal_core.work")
    middle = _task(plugin_app, "signal_middle.work")
    top = _task(plugin_app, "signal_top.work")
    calls: list[tuple[str, object]] = []
    global_receiver = _receiver(calls, "global")
    core_receiver = _receiver(calls, "core")
    middle_receiver = _receiver(calls, "middle")
    top_receiver = _receiver(calls, "top")
    task_signal.connect(global_receiver, weak=False)
    for sender, receive in (
        (core, core_receiver),
        (middle, middle_receiver),
        (top, top_receiver),
    ):
        task_signal.connect(receive, sender=sender, weak=False)

    # Supply plugin precedence metadata without importing files or running tasks.
    plugin_app.fx_plugins_reg._unregister_duplicate_tasks(
        plugin_app,
        [
            LoadedPlugin("signal_middle.py", "signal_middle"),
            LoadedPlugin("signal_top.py", "signal_top"),
        ],
    )

    assert plugin_app.tasks[core.name] is top
    assert plugin_app.tasks[middle.name] is top
    assert top.orig is not None
    assert top.orig.orig is not None
    assert top.orig.name == "signal_middle.work_orig"
    assert top.orig.orig.name == "signal_core.work_orig_orig"
    for sender, receive, label in (
        (top, top_receiver, "top"),
        (top.orig, middle_receiver, "middle"),
        (top.orig.orig, core_receiver, "core"),
        (middle, middle_receiver, "middle"),
        (core, core_receiver, "core"),
    ):
        calls.clear()
        assert task_signal.send(sender=sender) == [
            (global_receiver, "global"),
            (receive, label),
        ]
        assert calls == [("global", sender), (label, sender)]


def test_copying_to_the_same_replacement_twice_does_not_duplicate_handlers(
    plugin_app: FireXCelery, task_signal: Signal
) -> None:
    # Regression: directly appending registrations used to duplicate this handler.
    original = _task(plugin_app, "signal_tests.original")
    calls: list[tuple[str, object]] = []
    receive = _receiver(calls, "handler")
    task_signal.connect(receive, sender=original, weak=False)
    replacement = _replacement(plugin_app, original)

    again = _replacement(plugin_app, original)

    assert plugin_app.tasks[again.name] is plugin_app.tasks[replacement.name]
    assert task_signal.send(sender=replacement) == [(receive, "handler")]
    assert calls == [("handler", replacement)]


def test_signal_discovery_supports_cached_signals(
    plugin_app: FireXCelery, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Regression: discovery used to query a WeakKeyDictionary with sender=None.
    signal = Signal(name="cached-plugin-signal", use_caching=True)
    monkeypatch.setattr(celery.signals, "task_postrun", signal)
    original = _task(plugin_app, "signal_tests.original")
    receive = _receiver([], "handler")
    signal.connect(receive, sender=original, weak=False)

    replacement = _replacement(plugin_app, original)

    assert signal.send(sender=replacement) == [(receive, "handler")]


@pytest.mark.parametrize(
    "with_global_receiver", [False, True], ids=["empty", "nonempty"]
)
def test_copy_invalidates_an_existing_receiver_cache(
    plugin_app: FireXCelery, with_global_receiver: bool
) -> None:
    signal = Signal(name="cached-plugin-signal", use_caching=True)
    original = _task(plugin_app, "signal_tests.original")
    replacement = _task(plugin_app, "signal_tests.original_orig")
    calls: list[tuple[str, object]] = []
    receive = _receiver(calls, "handler")
    global_receiver = _receiver(calls, "global")
    expected = []
    if with_global_receiver:
        signal.connect(global_receiver, weak=False)
        expected.append((global_receiver, "global"))
    signal.connect(receive, sender=original, weak=False)
    assert signal.send(sender=replacement) == expected
    calls.clear()

    # Isolate registration from discovery of the official Celery signals.
    copied = plugin_app.fx_plugins_reg.create_replacement_task(
        plugin_app,
        original,
        name_postfix="_orig",
        sigs=TaskSignalConnections.capture([signal]),
    )

    assert plugin_app.tasks[copied.name] is replacement
    # Regression: appending receivers left both forms of cached data stale.
    assert signal.send(sender=replacement) == [*expected, (receive, "handler")]
    assert calls == (
        [("global", replacement), ("handler", replacement)]
        if with_global_receiver
        else [("handler", replacement)]
    )
