import enum
import inspect
import unittest

import pytest

from firexkit.bag_of_goodies import (
    AutoInject,
    AutoInjectRegistry,
    AutoInjectSpec,
    BagOfGoodies,
)
from firexkit.firex_celery import FireXCelery
from firexkit.task import FireXTask

# loads of these tests encode a bug, and when the
# bug was fixed the test cases with the bug were kept.
CHAIN_DEPTH_KWARGS = {"chain_depth": 1}


class BagTests(unittest.TestCase):
    def test_first_unbound_microservice(self):
        # noinspection PyUnusedLocal
        def func(one, two, three):
            # Should not reach here. We only want the signature
            pass  # pragma: no cover

        sig = inspect.signature(func)

        args = ()  # first task of chain gets empty tuple
        kwargs = {
            "log_level": "debug",
            "chain": "noop",
            "submission_dir": "~",
            "plugins": "",
            "argv": [
                "~/firex7/firex.py",
                "submit",
                "--chain",
                "noop",
                "--no_email",
                "--sync",
            ],
            "unconverted_chain_args": {"disable_blaze": True},
            "concurrent_runs_limit": 6,
            "sync": True,
            "no_email": True,
            "one": "me",
        }
        bog = BagOfGoodies(sig, args, kwargs)

        goodies = bog.return_args
        self.assertDictEqual(goodies, kwargs, "bag of goodies should be same as kwargs")
        new_data = {"random": 0}
        kwargs.update(new_data)
        self.assertNotEqual(
            len(kwargs),
            len(bog.return_args),
            "Updating kwargs should not affect the bog",
        )
        bog.update(new_data)
        self.assertDictEqual(
            bog.return_args,
            kwargs,
            "bag of goodies should be same as kwargs after update",
        )
        mod_value = {"chain": "something"}
        kwargs.update(mod_value)
        bog.update(mod_value)
        self.assertDictEqual(
            bog.return_args,
            kwargs,
            "bag of goodies should be same as kwargs after update to existing key",
        )

    def test_first_with_explicit_args(self):

        # noinspection PyUnusedLocal
        def a_simple_task(value, value2="unimportant"):
            # Should not reach here. We only want the signature
            pass  # pragma: no cover

        sig = inspect.signature(a_simple_task)
        args = ("nope",)
        kwargs = {}
        bog = _in_chain_bog(sig, args, kwargs)
        self.assertDictEqual(bog.return_args, {"value": "nope"})

        bog.update({"value": "yup"})
        self.assertDictEqual(bog.return_args, {"value": "yup"})
        a, _k = split_for_signature(bog)
        self.assertEqual(len(a), 1)
        self.assertEqual(a[0], "yup")

    def test_positional_arg_is_a_dict(self):
        # noinspection PyUnusedLocal
        def func(some_key):
            # Should not reach here. We only want the signature
            pass  # pragma: no cover

        sig = inspect.signature(func)

        with self.subTest("positional dict is first arg, but no previous returns"):
            args = ({"k1": "v1"},)
            kwargs = {}
            bog = BagOfGoodies(sig, args, kwargs)
            self.assertDictEqual(bog.return_args, {"some_key": {"k1": "v1"}})
            a, _ = split_for_signature(bog)
            self.assertEqual(len(a), 1)
            self.assertEqual(a[0], {"k1": "v1"})

        with self.subTest("old value should be trumped by positional dict"):
            old_bog = {"some_key": {"k1": "wrong_value"}, "k2": "other_value"}
            args = (
                old_bog,
                {"k1": "v1"},
            )
            kwargs = {}
            bog = _in_chain_bog(sig, args, kwargs)
            self.assertDictEqual(
                bog.return_args, {"some_key": {"k1": "v1"}, "k2": "other_value"}
            )
            a, _k = split_for_signature(bog)
            self.assertEqual(len(a), 1)
            self.assertEqual(a[0], {"k1": "v1"})

    def test_chained_unbound_microservice(self):
        # noinspection PyUnusedLocal
        def func(one, two, three=0):
            # Should not reach here. We only want the signature
            pass  # pragma: no cover

        sig = inspect.signature(func)

        old_bog = {
            "log_level": "debug",
            "chain": "noop",
            "submission_dir": "~",
            "plugins": "",
            "argv": [
                "~/firex7/firex.py",
                "submit",
                "--chain",
                "noop",
                "--no_email",
                "--sync",
            ],
            "unconverted_chain_args": {"disable_blaze": True},
            "concurrent_runs_limit": 6,
            "sync": True,
            "no_email": True,
            "one": "me",
        }
        args = (old_bog,)
        kwargs = {}
        bog = _in_chain_bog(sig, args, kwargs)

        self.assertDictEqual(
            bog.return_args, old_bog, "bag of goodies should be same as kwargs"
        )
        new_data = {"random": 0}
        old_bog.update(new_data)
        self.assertNotEqual(
            len(old_bog),
            len(bog.return_args),
            "Updating old bog should not affect the bog",
        )
        bog.update(new_data)
        self.assertDictEqual(
            bog.return_args,
            old_bog,
            "bag of goodies should be same as old_bog after update",
        )
        mod_value = {"chain": "something"}
        old_bog.update(mod_value)
        bog.update(mod_value)
        self.assertDictEqual(
            bog.return_args,
            old_bog,
            "bag of goodies should be same as old_bog after update to existing key",
        )

    def test_indirect_from_return(self):

        # noinspection PyUnusedLocal
        def ending(final, missing):
            self.assertTrue(True)

        sig = inspect.signature(ending)

        old_bog = {
            "concurrent_runs_limit": 6,
            "cc_firex": False,
            "log_level": "debug",
            "sync": True,
            "start": "yep",
            "group": "me",
            "plugins": "~/firex7/flow_tests/argument_validation_tests.py",
            "no_email": True,
            "final": "pass",  # <-- This is what we are testing
            "submission_dir": "~/firex7",
            "unconverted_chain_args": {
                "missing": "@final",
                "cc_firex": "False",
                "start": "yep",
                "disable_blaze": True,
                "plugins": "~/firex7/flow_tests/argument_validation_tests.py",
            },
            "chain": "beginning,ending",
            "missing": "@final",  # <-- This is what we are testing
            "argv": [
                "~/firex7/firex.py",
                "submit",
                "--chain",
                "beginning,ending",
                "--start",
                "yep",
                "--missing",
                "@final",
                "--sync",
                "--no_email",
                "--cc_firex",
                "False",
                "--monitor_verbosity",
                "none",
                "--flame_port",
                "54560",
                "--flame_timeout",
                "60",
                "--disable_blaze",
                "True",
                "--external",
                "~/firex7/flow_tests/argument_validation_tests.py",
            ],
        }
        args = (old_bog,)
        kwargs = {}
        bog = _in_chain_bog(sig, args, kwargs)

        self.assertTrue("missing" in bog.return_args)
        self.assertEqual(bog.return_args["missing"], "pass")

        a, k = split_for_signature(bog)
        ending(*a, **k)
        self.assertTrue(len(k), 2)
        self.assertEqual(k["missing"], "pass")

        # noinspection PyUnusedLocal
        def ending_v2(final, missing, **the_kwargs):
            self.assertTrue(True)

        sig_v2 = inspect.signature(ending_v2)
        bog_v2 = _in_chain_bog(sig_v2, args, kwargs)
        a, k = split_for_signature(bog_v2)
        ending_v2(*a, **k)
        self.assertTrue(len(k), 16)

    def test_indirect_from_default(self):
        def fun(
            arg_zero,
            arg_one="@do_not_use",
            arg_two="@first_value",
            arg_three="@second_value",
            arg_four="@do_not_use",
        ):
            self.assertEqual("success", arg_zero)
            self.assertEqual("success", arg_one)
            self.assertEqual("success", arg_two)
            self.assertEqual("success", arg_three)
            self.assertEqual("success", arg_four)

        sig = inspect.signature(fun)

        old_bog = {"first_value": "success"}
        args = (old_bog, "@first_value", "success")
        kwargs = {
            "second_value": "success",
            "do_not_use": "failure",
            "arg_four": "success",
        }
        bog = _in_chain_bog(sig, args, kwargs)
        a, k = split_for_signature(bog)
        fun(*a, **k)

    def test_existing_goodies_and_extra(self):
        old_bog = {"geo_loc": "OTT"}
        args = (old_bog,)
        kwargs = {"expected_module": "additional_for_plugin_propagation.py"}

        # noinspection PyUnusedLocal
        def from_another_test(expected_module):
            # Should not reach here. We only want the signature
            pass  # pragma: no cover

        sig = inspect.signature(from_another_test)
        bog = _in_chain_bog(sig, args, kwargs)

        self.assertDictEqual(bog.return_args, old_bog | kwargs)

    def test_bind_goodies(self):
        old_bog = {"geo_loc": "OTT"}
        args = (old_bog,)
        kwargs = {"expected_module": "additional_for_plugin_propagation.py"}
        a_self = self

        class Thing:
            # noinspection PyMethodMayBeStatic
            def a_func(self, expected_module):
                a_self.assertEqual(
                    expected_module, "additional_for_plugin_propagation.py"
                )

        t = Thing()
        sig = inspect.signature(t.a_func)
        bog = _in_chain_bog(sig, args, kwargs)
        a, k = split_for_signature(bog)
        t.a_func(*a, **k)


# noinspection PyUnusedLocal
def func_a(x):
    pass  # pragma: no cover


# noinspection PyUnusedLocal
def func_b(x=None):
    pass  # pragma: no cover


# noinspection PyUnusedLocal
def func_c(**kwargs):
    pass  # pragma: no cover


# noinspection PyUnusedLocal
def func_d(x, **kwargs):
    pass  # pragma: no cover


# noinspection PyUnusedLocal
def func_e(x=None, **kwargs):
    pass  # pragma: no cover


# noinspection PyUnusedLocal
def func_f(*args, x):
    pass  # pragma: no cover


class BogTests(unittest.TestCase):
    sig_func_a = inspect.signature(func_a)
    sig_func_b = inspect.signature(func_b)
    sig_func_c = inspect.signature(func_c)
    sig_func_d = inspect.signature(func_d)
    sig_func_e = inspect.signature(func_e)
    sig_func_f = inspect.signature(func_f)

    def test_passing_exact_requirement_from_bog(self):
        previous_returns = {"x": 1}
        input_args = (previous_returns,)
        for sig in [
            self.sig_func_a,
            self.sig_func_b,
            self.sig_func_c,
            self.sig_func_d,
            self.sig_func_e,
        ]:
            with self.subTest(sig.__str__()):
                bog = _in_chain_bog(sig, input_args, {})
                args, kwargs = split_for_signature(bog)
                self.assertEqual(kwargs, previous_returns)
                self.assertEqual(args, ())
                self.assertDictEqual(bog.return_args, previous_returns)

    def test_passing_more_than_exact_requirement_from_bog(self):
        useful_return = {"x": 1}
        nonuseful_return = {"y": 1}
        previous_returns = {**useful_return, **nonuseful_return}
        input_args = (previous_returns,)
        for sig in [self.sig_func_a, self.sig_func_b]:
            with self.subTest(sig.__str__()):
                bog = _in_chain_bog(sig, input_args, {})
                args, kwargs = split_for_signature(bog)
                self.assertEqual(kwargs, useful_return)
                self.assertEqual(args, ())
                self.assertDictEqual(bog.return_args, previous_returns)
        for sig in [self.sig_func_c, self.sig_func_d, self.sig_func_e]:
            with self.subTest(sig.__str__()):
                bog = _in_chain_bog(sig, input_args, {})
                args, kwargs = split_for_signature(bog)
                self.assertEqual(kwargs, previous_returns)
                self.assertEqual(args, ())
                self.assertDictEqual(bog.return_args, previous_returns)

    def test_passing_from_bog_with_an_arg_overwrite(self):
        previous_returns = {"x": 1}
        x_user_overwrite = 2
        input_args = (previous_returns, x_user_overwrite)
        for sig in [self.sig_func_a, self.sig_func_b, self.sig_func_d, self.sig_func_e]:
            with self.subTest(sig.__str__()):
                bog = _in_chain_bog(sig, input_args, {})
                args, kwargs = split_for_signature(bog)
                self.assertEqual(kwargs, {})
                self.assertEqual(args, (x_user_overwrite,))
                self.assertDictEqual(bog.return_args, {"x": x_user_overwrite})

    def test_passing_from_bog_with_an_kwarg_overwrite(self):
        previous_returns = {"x": 1}
        input_args = (previous_returns,)
        input_kwargs = {"x": 2}
        for sig in [
            self.sig_func_a,
            self.sig_func_b,
            self.sig_func_c,
            self.sig_func_d,
            self.sig_func_e,
        ]:
            with self.subTest(sig.__str__()):
                bog = _in_chain_bog(sig, input_args, input_kwargs)
                args, kwargs = split_for_signature(bog)
                self.assertEqual(kwargs, input_kwargs)
                self.assertEqual(args, ())
                self.assertDictEqual(bog.return_args, input_kwargs)

    def test_passing_from_bog_with_an_arg_overwrite_indirect_same_var(self):
        previous_returns = {"x": 1}
        x_user_overwrite = "@x"
        input_args = (previous_returns, x_user_overwrite)
        for sig in [self.sig_func_a, self.sig_func_b, self.sig_func_d, self.sig_func_e]:
            with self.subTest(sig.__str__()):
                bog = _in_chain_bog(sig, input_args, {})
                args, kwargs = split_for_signature(bog)
                self.assertEqual(kwargs, {})
                self.assertEqual(args, (1,))
                self.assertDictEqual(bog.return_args, {"x": 1})

    def test_passing_from_bog_with_indirect(self):
        previous_returns = {"y": 2}
        new_inputs = {"x": "@y"}
        new_inputs_after_resolving = {"x": 2}
        expected_returns = {**new_inputs_after_resolving, **previous_returns}
        input_args = (previous_returns,)
        for sig in [self.sig_func_a, self.sig_func_b]:
            with self.subTest(sig.__str__()):
                bog = _in_chain_bog(sig, input_args, new_inputs)
                args, kwargs = split_for_signature(bog)
                self.assertEqual(kwargs, new_inputs_after_resolving)
                self.assertEqual(args, ())
                self.assertDictEqual(bog.return_args, expected_returns)

        for sig in [self.sig_func_c, self.sig_func_d, self.sig_func_e]:
            with self.subTest(sig.__str__()):
                print(sig)
                bog = _in_chain_bog(sig, input_args, new_inputs)
                args, kwargs = split_for_signature(bog)
                self.assertEqual(kwargs, expected_returns)
                self.assertEqual(args, ())
                self.assertDictEqual(bog.return_args, expected_returns)

    def test_passing_from_bog_with_indirect_same_var_name(self):
        previous_returns = {"x": 2}
        new_inputs = {"x": "@x"}
        new_inputs_after_resolving = {"x": 2}
        expected_returns = {**new_inputs_after_resolving, **previous_returns}
        input_args = (previous_returns,)
        for sig in [self.sig_func_a, self.sig_func_b]:
            with self.subTest(sig.__str__()):
                bog = _in_chain_bog(sig, input_args, new_inputs)
                args, kwargs = split_for_signature(bog)
                self.assertEqual(kwargs, new_inputs_after_resolving)
                self.assertEqual(args, ())
                self.assertDictEqual(bog.return_args, expected_returns)
        for sig in [self.sig_func_c, self.sig_func_d, self.sig_func_e]:
            with self.subTest(sig.__str__()):
                bog = _in_chain_bog(sig, input_args, new_inputs)
                args, kwargs = split_for_signature(bog)
                self.assertEqual(kwargs, expected_returns)
                self.assertEqual(args, ())
                self.assertDictEqual(bog.return_args, expected_returns)

    def test_passing_from_bog_with_indirect_positional(self):
        previous_returns = {"y": 2}
        expected_returns = {"x": 2, **previous_returns}
        input_args = (previous_returns, "@y")
        for sig in [self.sig_func_a, self.sig_func_b]:
            with self.subTest(sig.__str__()):
                bog = _in_chain_bog(sig, input_args, {})
                args, kwargs = split_for_signature(bog)
                self.assertEqual(kwargs, {})
                self.assertEqual(args, (2,))
                self.assertDictEqual(bog.return_args, expected_returns)
        for sig in [self.sig_func_d, self.sig_func_e]:
            with self.subTest(sig.__str__()):
                bog = _in_chain_bog(sig, input_args, {})
                args, kwargs = split_for_signature(bog)
                self.assertEqual(kwargs, previous_returns)
                self.assertEqual(args, (2,))
                self.assertDictEqual(bog.return_args, expected_returns)

    def test_passing_from_non_bog(self):
        value = 3
        input_args = (value,)
        for sig in [self.sig_func_a, self.sig_func_b, self.sig_func_d, self.sig_func_e]:
            with self.subTest(sig.__str__()):
                bog = _in_chain_bog(sig, input_args, {})
                args, kwargs = split_for_signature(bog)
                self.assertEqual(kwargs, {})
                self.assertEqual(args, (value,))
                self.assertDictEqual(bog.return_args, {"x": value})

    def test_passing_extra_kwargs(self):
        used_input = {"x": 2}
        input_kwargs = {**used_input, "y": 3}
        for sig in [self.sig_func_a, self.sig_func_b]:
            with self.subTest(sig.__str__()):
                bog = BagOfGoodies(sig, (), input_kwargs)
                args, kwargs = split_for_signature(bog)
                self.assertEqual(kwargs, used_input)
                self.assertEqual(args, ())
                self.assertDictEqual(bog.return_args, input_kwargs)
        for sig in [self.sig_func_c, self.sig_func_d, self.sig_func_e]:
            with self.subTest(sig.__str__()):
                bog = BagOfGoodies(sig, (), input_kwargs)
                args, kwargs = split_for_signature(bog)
                self.assertEqual(kwargs, input_kwargs)
                self.assertEqual(args, ())
                self.assertDictEqual(bog.return_args, input_kwargs)

    def test_bog_update(self):
        value = 3
        input_args = (value,)
        for sig in [self.sig_func_a, self.sig_func_b, self.sig_func_d, self.sig_func_e]:
            with self.subTest(sig.__str__()):
                bog = _in_chain_bog(sig, input_args, {})
                args, kwargs = split_for_signature(bog)
                self.assertEqual(kwargs, {})
                self.assertEqual(args, (value,))
                self.assertDictEqual(bog.return_args, {"x": value})
                new_value = 2
                bog.update({"x": new_value})
                args, kwargs = split_for_signature(bog)
                self.assertEqual(args, (new_value,))
                self.assertEqual(kwargs, {})
                self.assertDictEqual(bog.return_args, {"x": new_value})

    def test_bog_update_var_positional(self):
        value = 3
        input_args = (1,)
        for sig in [self.sig_func_f]:
            with self.subTest(sig.__str__()):
                bog = _in_chain_bog(sig, input_args, {"x": value})
                args, kwargs = split_for_signature(bog)
                self.assertEqual(kwargs, {"x": value})
                self.assertEqual(args, (1,))
                self.assertDictEqual(bog.return_args, {"args": (1,), "x": value})
                new_value = 2
                bog.update({"x": new_value})
                args, kwargs = split_for_signature(bog)
                self.assertEqual(args, (1,))
                self.assertEqual(kwargs, {"x": new_value})
                self.assertDictEqual(bog.return_args, {"args": (1,), "x": new_value})

    def test_update_masks_default(self):
        # noinspection PyUnusedLocal
        def something(argument, parameter="default parameter"):
            pass  # pragma: no cover

        bog = BagOfGoodies(inspect.signature(something), ("provided argument",), {})
        updates = {
            "argument": "converter argument",
            "parameter": "converter parameter",  # initially the default value would have been used
        }
        bog.update(updates)
        self.assertEqual(bog.return_args, updates)
        self.assertEqual(bog.args, ("converter argument",))
        self.assertEqual(bog.kwargs, {"parameter": "converter parameter"})

    def test_update_flattens_var_keyword_in_to_kwargs(self):
        # noinspection PyUnusedLocal
        def something(**kwargs):
            pass  # pragma: no cover

        bog = BagOfGoodies(inspect.signature(something), (), {"a": 1})
        # the VAR_KEYWORD is never a key of kwargs, only its entries are, since
        # kwargs is what gets splatted in to the service.
        bog.update({"kwargs": {"b": 2}})
        self.assertEqual(bog.kwargs, {"a": 1, "b": 2})

    def test_update_rejects_non_mapping_var_keyword(self):
        # noinspection PyUnusedLocal
        def something(**kwargs):
            pass  # pragma: no cover

        bog = BagOfGoodies(inspect.signature(something), (), {})
        with self.assertRaises(ValueError):
            bog.update({"kwargs": True})


def _in_chain_bog(sig, args, kwargs) -> BagOfGoodies:
    bog = BagOfGoodies(sig, args, kwargs | CHAIN_DEPTH_KWARGS)
    bog.get_and_remove_chain_depth()
    return bog


def split_for_signature(bog):
    return bog.args, bog.kwargs


class Nos(str, enum.Enum):
    XR = "XR"
    XE = "XE"


def _registry(network_os: Nos = Nos.XR) -> AutoInjectRegistry:
    return AutoInjectRegistry.create_auto_in_reg(
        [AutoInjectSpec(Nos, "network_os", network_os)]
    )


def _reg_kwargs(network_os: Nos = Nos.XR) -> dict:
    return {AutoInjectRegistry.AUTO_IN_REG_ABOG_KEY: _registry(network_os)}


def _check(network_os: AutoInject[Nos], checks=None, more=None):
    pass  # pragma: no cover


CHECK_SIG = inspect.signature(_check)


@pytest.fixture
def check_task(ut_app: FireXCelery):
    @ut_app.task(base=FireXTask, bind=True, returns=("got_network_os", "got_checks"))
    def check(self, network_os: AutoInject[Nos], checks=None):
        return network_os, checks

    return check


class TestPositionalArgsSkipAutoInjectArgs:
    def test_positional_arg_skips_injectable_arg(self):
        bog = BagOfGoodies(CHECK_SIG, (["c"],), _reg_kwargs())
        assert bog.bound_pos_args == {"network_os": Nos.XR, "checks": ["c"]}
        assert bog.args == (Nos.XR, ["c"])
        assert bog.kwargs == {}

    def test_all_positional_args_shift_past_injectable_arg(self):
        bog = BagOfGoodies(CHECK_SIG, (["c"], "m"), _reg_kwargs())
        assert bog.args == (Nos.XR, ["c"], "m")

    def test_positional_arg_of_injected_type_is_bound_explicitly(self):
        bog = BagOfGoodies(CHECK_SIG, (Nos.XE, ["c"]), _reg_kwargs())
        assert bog.args == (Nos.XE, ["c"])
        # the explicit value is what descendants get injected, as with a kwarg.
        assert bog.get_auto_inject_registry().get("network_os") == Nos.XE

    def test_explicit_kwarg_is_supplied_positionally(self):
        bog = BagOfGoodies(CHECK_SIG, (["c"],), {"network_os": Nos.XE} | _reg_kwargs())
        assert bog.args == (Nos.XE, ["c"])
        assert bog.kwargs == {}

    def test_prev_chain_result_is_supplied_positionally(self):
        bog = BagOfGoodies(
            CHECK_SIG,
            ({"network_os": Nos.XE} | _reg_kwargs(), ["c"]),
            {"chain_depth": 1},
        )
        assert bog.args == (Nos.XE, ["c"])
        assert bog.kwargs == {}

    def test_keyword_args_are_unaffected(self):
        bog = BagOfGoodies(CHECK_SIG, (), {"checks": ["c"]} | _reg_kwargs())
        assert bog.args == ()
        assert bog.kwargs == {"checks": ["c"], "network_os": Nos.XR}

    def test_without_registry_positional_args_bind_in_order(self):
        # nothing can inject the arg, so it's left to python's binding.
        bog = BagOfGoodies(CHECK_SIG, (["c"],), {})
        assert bog.bound_pos_args == {"network_os": ["c"]}

    def test_registry_without_spec_binds_in_order(self):
        def other(other_nos: AutoInject[Nos], checks=None):
            pass  # pragma: no cover

        bog = BagOfGoodies(inspect.signature(other), (["c"],), _reg_kwargs())
        assert bog.bound_pos_args == {"other_nos": ["c"]}

    def test_too_many_positional_args_still_raises(self):
        with pytest.raises(TypeError):
            BagOfGoodies(CHECK_SIG, (1, 2, 3), _reg_kwargs())

    def test_var_positional_after_injectable_arg(self):
        def var_pos(network_os: AutoInject[Nos], *rest):
            pass  # pragma: no cover

        bog = BagOfGoodies(inspect.signature(var_pos), (1, 2), _reg_kwargs())
        assert bog.args == (Nos.XR, 1, 2)


class TestTaskReceivesPositionalArgsPastAutoInjectArgs:
    def test_positional_arg_received_by_following_param(self, check_task):
        results = check_task(["c"], **_reg_kwargs())
        assert results["got_network_os"] == Nos.XR
        assert results["got_checks"] == ["c"]

    def test_explicit_positional_auto_inject_value(self, check_task):
        results = check_task(Nos.XE, ["c"], **_reg_kwargs())
        assert results["got_network_os"] == Nos.XE
        assert results["got_checks"] == ["c"]

    def test_signature_validates(self, check_task):
        # signature validation must agree with how the task will bind its args.
        check_task.s(["c"], **_reg_kwargs()).verify_args()


def test_child_auto_inject_override_is_scoped_to_its_descendants(check_task):
    parent_kwargs = _reg_kwargs()
    child = check_task.s(network_os=Nos.XE, **parent_kwargs)
    child.verify_args()
    assert check_task(**parent_kwargs)["got_network_os"] == Nos.XR

    child_result = check_task(**child.kwargs)
    assert child_result["got_network_os"] == Nos.XE
    registry_key = AutoInjectRegistry.AUTO_IN_REG_ABOG_KEY
    descendant = check_task(**{registry_key: child_result[registry_key]})
    assert descendant["got_network_os"] == Nos.XE
    assert check_task(**parent_kwargs)["got_network_os"] == Nos.XR
