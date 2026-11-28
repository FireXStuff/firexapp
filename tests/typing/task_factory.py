"""Static-only consumers; do not execute these functions.

Run: .venv/bin/pyrefly check --expectations tests/typing/task_factory.py
E: comments assert rejection of invalid calls; they do not suppress diagnostics.
"""

from collections.abc import Callable

from celery.app.task import Task
from celery.canvas import Signature
from typing_extensions import assert_type

from firexapp.engine.default_celery_config import FxEnvVars
from firexkit.chain import SignatureX
from firexkit.firex_celery import FireXCelery
from firexkit.task import FireXTask


class CustomTask(FireXTask):
    def custom_marker(self) -> str:
        return "custom"


class NativeTask(Task[[int], int]):
    pass


def work(value: int) -> int:
    return value + 1


def default_factory(app: FireXCelery) -> None:
    assert_type(app.Task, type[FireXTask])
    assert_type(app.task(work), FireXTask)
    assert_type(app.task()(work), FireXTask)
    assert_type(app.task(name="typing.named")(work), FireXTask)
    assert_type(app.task(base=None)(work), FireXTask)
    assert_type(app.task(lazy=True, shared=False)(work), FireXTask)

    @app.task
    def bare(value: int) -> int:
        return value

    @app.task()
    def empty(value: int) -> int:
        return value

    @app.task(
        name="typing.configured",
        returns=("value",),
        flame=["value"],
        use_cache=True,
        lazy=False,
        shared=False,
    )
    def configured(value: int) -> int:
        return value

    @app.task(bind=True, returns=("value",))
    def bound(self: FireXTask, value: int) -> int:
        return value

    assert_type(bare, FireXTask)
    assert_type(empty, FireXTask)
    assert_type(configured, FireXTask)
    assert_type(bound, FireXTask)
    assert_type(empty.s(1), SignatureX)
    assert_type(bound.s(value=1), SignatureX)


def explicit_bases(
    app: FireXCelery, base: type[FireXTask], bind: bool, fun: Callable[..., object]
) -> None:
    assert_type(app.task(base=FireXTask)(work), FireXTask)
    assert_type(app.task(base=base, bind=bind)(fun), FireXTask)
    custom = app.task(base=CustomTask)(work)
    assert_type(custom, CustomTask)
    assert_type(custom.custom_marker(), str)

    @app.task(base=CustomTask, bind=True)
    def bound_custom(self: CustomTask, value: int) -> int:
        return value

    assert_type(bound_custom, CustomTask)
    native = app.task(base=NativeTask)(work)
    assert_type(native, NativeTask)
    assert_type(native.s(1), Signature[int])
    native.enqueue_child(native.s(1))  # E: has no attribute `enqueue_child`


def custom_default(app: FireXCelery[CustomTask]) -> None:
    assert_type(app.Task, type[CustomTask])
    assert_type(app.task(work), CustomTask)
    assert_type(app.task()(work), CustomTask)
    assert_type(app.task(base=FireXTask)(work), FireXTask)

    @app.task(bind=True)
    def bound(self: CustomTask, value: int) -> int:
        return value

    assert_type(bound, CustomTask)
    assert_type(bound.custom_marker(), str)


def constructor(env: FxEnvVars) -> None:
    default = FireXCelery(fx_env=env)
    custom = FireXCelery(fx_env=env, task_cls=CustomTask)
    assert_type(default, FireXCelery[FireXTask])
    assert_type(custom, FireXCelery[CustomTask])
    assert_type(custom.task()(work), CustomTask)


def invalid_calls(app: FireXCelery) -> None:
    app.task(42)  # E: No matching overload
    app.task(work, work)  # E: No matching overload
    app.task(name=42)  # E: No matching overload
    app.task()(42)  # E: not assignable

    def wrong_self(self: str) -> str:
        return self

    app.task(bind=True)(wrong_self)  # E: not assignable
