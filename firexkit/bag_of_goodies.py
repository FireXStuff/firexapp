import collections.abc
import dataclasses
import enum
import inspect
import types
import typing
from typing import Any

import pydantic
from celery.utils.log import get_task_logger
from typing_extensions import Self, is_typeddict

from firexkit.result import RETURN_KEYS_KEY

logger = get_task_logger(__name__)


@dataclasses.dataclass
class _FireXArgParameters:
    """this class is just a bunch fo queries on python inspect.Parameter mapping"""

    parameters: types.MappingProxyType[str, inspect.Parameter]

    _has_var_keyword: bool | None = None
    _required_arg_names: set[str] | None = None
    _optional_args_to_default_values: dict[str, Any] | None = None

    def _get_non_var_params(self) -> list[inspect.Parameter]:
        return [
            p
            for p in self.parameters.values()
            if p.kind not in [p.VAR_POSITIONAL, p.VAR_KEYWORD]
        ]

    def get_required_arg_names(self) -> set[str]:
        if self._required_arg_names is None:
            self._required_arg_names = {
                param.name
                for param in self._get_non_var_params()
                if param.default is param.empty
            }
        return self._required_arg_names

    def get_optional_args_to_default_values(self) -> dict[str, Any]:
        if self._optional_args_to_default_values is None:
            self._optional_args_to_default_values = {
                param.name: param.default
                for param in self._get_non_var_params()
                if param.default is not param.empty
            }
        return self._optional_args_to_default_values

    def is_pos_arg_name(self, arg_name: str) -> bool:
        param = self.parameters.get(arg_name)
        return bool(
            param
            and param.kind
            in [
                param.POSITIONAL_ONLY,
                param.VAR_POSITIONAL,
            ]
        )

    def is_var_pos_arg(self, arg_name: str) -> bool:
        return bool(
            arg_name in self.parameters
            and self.parameters[arg_name].kind
            == self.parameters[arg_name].VAR_POSITIONAL
        )

    def accepts_kw_arg_name(self, arg_name: str) -> bool:
        if (
            # auto reg is never supplied as an arg.
            arg_name == AutoInjectRegistry.AUTO_IN_REG_ABOG_KEY
            # the VAR_KEYWORD isn't accepted directly, its
            # contents are.
            or self.is_var_kw_arg_name(arg_name)
        ):
            return False
        if self._accepts_var_keyword():
            return True  # accepts all
        return arg_name in self.parameters

    def is_var_kw_arg_name(self, arg_name: str) -> bool:
        arg_param = self.parameters.get(arg_name)
        return bool(arg_param and arg_param.kind == arg_param.VAR_KEYWORD)

    def _accepts_var_keyword(self) -> bool:
        if self._has_var_keyword is None:
            self._has_var_keyword = any(
                p.kind == p.VAR_KEYWORD for p in self.parameters.values()
            )
        return self._has_var_keyword

    def get_unbound_params(
        self, supplied_arg_names: set[str]
    ) -> dict[str, inspect.Parameter]:
        return {k: v for k, v in self.parameters.items() if k not in supplied_arg_names}


class ValidateArgs(enum.Enum):
    DISABLED = enum.auto()
    ATTEMPT = enum.auto()
    REQUIRE = enum.auto()


def _without_skipped_auto_inject_params(
    sig: inspect.Signature,
    pos_args: tuple[Any, ...],
    auto_in_reg: "AutoInjectRegistry",
) -> inspect.Signature:
    """
    Remove the AutoInject params that positional args skip over, so that given

        def SomeTask(network_os: AutoInject[NosType], checks=None)

    SomeTask.s(checks) binds checks to checks and leaves network_os to be
    auto-injected. A positional arg only skips an AutoInject param the registry
    can inject, and only when the arg isn't an instance of the AutoInject type,
    since then it's an explicit value for the param.
    """
    skipped: set[str] = set()
    arg_index = 0
    for param in sig.parameters.values():
        if arg_index >= len(pos_args) or param.kind not in (
            param.POSITIONAL_ONLY,
            param.POSITIONAL_OR_KEYWORD,
        ):
            break
        if (
            (auto_inject_type := BagOfGoodies.get_auto_inject_type(param.annotation))
            and auto_in_reg.can_auto_inject(param.name, auto_inject_type)
            and not isinstance(pos_args[arg_index], auto_inject_type)
        ):
            skipped.add(param.name)
        else:
            arg_index += 1

    if not skipped:
        return sig
    return sig.replace(
        parameters=[p for p in sig.parameters.values() if p.name not in skipped]
    )


def _bind_pos_args(
    sig: inspect.Signature,
    pos_args: tuple[Any, ...],
    root_orig_task_sig: inspect.Signature | None,
    auto_in_reg: "AutoInjectRegistry | None" = None,
) -> tuple[
    dict[str, Any],  # bound
    dict[str, Any],  # extras
]:
    if auto_in_reg:
        sig = _without_skipped_auto_inject_params(sig, pos_args, auto_in_reg)
        if root_orig_task_sig:
            root_orig_task_sig = _without_skipped_auto_inject_params(
                root_orig_task_sig, pos_args, auto_in_reg
            )

    # find positional parameters (POSITIONAL_ONLY and POSITIONAL_OR_KEYWORD)
    positional_params = [
        p
        for p in sig.parameters.values()
        if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD)
    ]
    extras = {}
    # currently all plugins that override will be permissive, but ideally
    # there would be a strict option.
    if (
        root_orig_task_sig
        and not any(p.kind == p.VAR_POSITIONAL for p in sig.parameters.values())
        and len(pos_args) > (num_positional := len(positional_params))
    ):
        args_to_bind = pos_args[:num_positional]

        root_sig_pos_params = [
            p
            for p in root_orig_task_sig.parameters.values()
            if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD)
        ]
        if (num_root_positional := len(root_sig_pos_params)) > num_positional:
            extras = {
                root_sig_pos_params[i].name: pos_args[i]
                for i in range(num_positional, min(num_root_positional, len(pos_args)))
            }
    else:
        args_to_bind = pos_args

    return (
        sig.bind_partial(*args_to_bind).arguments,
        extras,
    )


class BagOfGoodies:
    """
    This class attempts to avoid runtime errors by avoiding sending
    arguments to tasks that can't accept them. This is partially necessary
    due to how arguments flow through a chain, but it makes it difficult
    to write correct programs since sending unaccepted arguments
    to a serivce are silently ignored.

    Arguments are "supplied" to tasks either
    directly to a task or from a previous task results if the task is in a
    chain. The arguments that can be "accepted" by a task are defined by python's
    inspect.Signature.parameters. This class partitions "supplied" arguments in to
    three variables:

        bound_pos_args:
            supplied, accepted positional args strutured by "bind"
            (i.e. VAR_POSITIONAL is in a key)

        kwargs:
            supplied, accepted keyword args. These are not bound
            (i.e. VAR_KEYWORD entries are flattened in to kwarg )

        unaccepted_args:
            supplied arguments that are not accepted by the inspect.Signature
            supplied to the constructor, plus special infra keys like
            AutoInjectRegistry.AUTO_IN_REG_ABOG_KEY that must never be sent
            to a task.

    It's expected that bound_pos_args/kwargs/unaccepted_args are mutually
    exclusive.

    This class also resolved indirect key references, e.g. SomeTask.s(arg_name='@other_arg')
    will resolve arg_name to the value in other_arg.

    """

    # Special Char to denote indirect parameter references
    INDIRECT_ARG_CHAR = "@"

    def __init__(
        self,
        sig: inspect.Signature,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
        root_orig_task_sig: inspect.Signature | None = None,
        pydantic_validate: ValidateArgs = ValidateArgs.DISABLED,
    ):

        self.fx_params = _FireXArgParameters(sig.parameters)
        self.pydantic_validate = pydantic_validate

        # If the first positional argument is a dict and we're in a chain, extract
        # data from previous task results
        unaccepted_args: dict[str, Any]
        if args and isinstance(args[0], dict) and kwargs.get("chain_depth", 0) > 0:
            prev_task_result: dict[str, Any] = dict(args[0])
            # Remove the RETURN_KEYS_KEY entry since results are in prev_task_result
            prev_task_result.pop(RETURN_KEYS_KEY, None)

            # Remove chain prev task results from positional args
            self.bound_pos_args, extra_pos_args = _bind_pos_args(
                sig,
                args[1:],
                root_orig_task_sig,
                AutoInjectRegistry.get_auto_inject_registry(kwargs)
                or AutoInjectRegistry.get_auto_inject_registry(prev_task_result),
            )
            for k, v in self.bound_pos_args.items():
                if BagOfGoodies.is_self_indirect_ref(v, k) and k in prev_task_result:
                    self.bound_pos_args[k] = prev_task_result[k]

            resolved_kwargs, unaccepted_args = (
                _resolve_indirect_prev_results_and_split_accepted_args(
                    types.MappingProxyType(kwargs),
                    types.MappingProxyType(prev_task_result),
                    self.fx_params,
                    bound_pos_arg_names=set(self.bound_pos_args),
                )
            )
            unaccepted_args = extra_pos_args | unaccepted_args
        else:
            self.bound_pos_args, unaccepted_args = _bind_pos_args(
                sig,
                args,
                root_orig_task_sig,
                AutoInjectRegistry.get_auto_inject_registry(kwargs),
            )
            resolved_kwargs = dict(kwargs)

        # remove keys from kwargs that are bound by the positional args
        for k, v in dict(resolved_kwargs).items():
            if not self.fx_params.accepts_kw_arg_name(k):
                # include unaccepted_args so it's available down the chain
                unaccepted_args[k] = v
                resolved_kwargs.pop(k, None)
            # remove keys bound by positional args
            if k in self.bound_pos_args:
                resolved_kwargs.pop(k, None)

        self.kwargs = resolved_kwargs
        self.unaccepted_args = unaccepted_args

        # auto-inject reg is an unaccepted_args by definition.
        if auto_in_reg := AutoInjectRegistry.get_auto_inject_registry(
            self.unaccepted_args
        ):
            # Explicit values are inherited by descendants, not by the parent or
            # siblings. Validation can bind arguments against a parent's registry too.
            auto_in_reg = auto_in_reg.with_auto_inject_args(self.all_supplied_args())
            self.unaccepted_args[AutoInjectRegistry.AUTO_IN_REG_ABOG_KEY] = auto_in_reg
            # add any unbound auto-inject args.
            self.kwargs.update(
                auto_in_reg.get_auto_inject_values(
                    unbound_parameters=self.fx_params.get_unbound_params(
                        set(self.all_supplied_args())
                    )
                )
            )
        self._supply_skipped_pos_args()

        self.update({})  # resolve indirect refs for bound_pos_args and kwargs

    def _supply_skipped_pos_args(self):
        """
        Positional args can be bound past AutoInject params (see
        _without_skipped_auto_inject_params), which by now have been supplied by
        keyword: auto-injected, explicitly, or by a previous task in the chain.
        Python would bind the positional args to those params instead, so supply
        them positionally too, in signature order.
        """
        if not self.bound_pos_args:
            return
        pos_arg_names = [
            name
            for name, param in self.fx_params.parameters.items()
            if param.kind
            in (
                param.POSITIONAL_ONLY,
                param.POSITIONAL_OR_KEYWORD,
                param.VAR_POSITIONAL,
            )
        ]
        last_bound_index = max(pos_arg_names.index(n) for n in self.bound_pos_args)

        bound_pos_args = {}
        for name in pos_arg_names[: last_bound_index + 1]:
            if name in self.bound_pos_args:
                bound_pos_args[name] = self.bound_pos_args[name]
            elif name in self.kwargs:
                bound_pos_args[name] = self.kwargs.pop(name)
            else:
                raise TypeError(
                    f"Positional args were bound past unsupplied arg {name}"
                )
        self.bound_pos_args = bound_pos_args

    def all_supplied_args(self) -> dict[str, Any]:
        # excludes defaults.
        # expected to be mutually exclusive, but this order is safest.
        return self.unaccepted_args | self._get_accepted_supplied_args()

    def update(self, updates: dict[str, Any]):
        for k, v in updates.items():
            if k in self.bound_pos_args or self.fx_params.is_pos_arg_name(k):
                self.bound_pos_args[k] = v
            elif self.fx_params.is_var_kw_arg_name(k):
                if not isinstance(v, collections.abc.Mapping):
                    raise ValueError(
                        f"VAR_KEYWORD argument {k} should always be an mapping, not: {v}"
                    )
                # kwargs never holds the VAR_KEYWORD itself, only its flattened
                # entries, since that's how they're supplied to the service.
                self.kwargs.update(v)
            elif self.fx_params.accepts_kw_arg_name(k):
                self.kwargs[k] = v
            else:
                self.unaccepted_args[k] = v

        # update indirect bound_pos_args
        self.bound_pos_args = self.bound_pos_args | self._get_indirect_updates(
            self.bound_pos_args, self.all_supplied_args()
        )

        # update indirect kwargs
        self.kwargs = self.kwargs | self._get_indirect_updates(
            self.kwargs | self.get_unsupplied_default_args(), self.all_supplied_args()
        )

        # we never resolve indirect in unaccepted_args
        for arg_name in self.unaccepted_args:
            if arg_name in self.kwargs or arg_name in self.bound_pos_args:
                self.unaccepted_args.pop(arg_name)

    @property
    def args(self) -> tuple[Any, ...]:
        args: list[Any] = []
        for k, v in self.bound_pos_args.items():
            if self.fx_params.is_var_pos_arg(k):
                # flatten VAR_POSITIONAL
                args += _validate_var_pos_arg(k, v)
            else:
                args.append(v)

        return tuple(args)

    def _get_accepted_supplied_args(self) -> dict[str, Any]:
        return self.kwargs | self.bound_pos_args

    def get_unsupplied_arg_params(self) -> dict[str, inspect.Parameter]:
        supplied_args = self._get_accepted_supplied_args()
        return {
            param.name: param
            for param in self.fx_params.parameters.values()
            if param.name not in supplied_args
        }

    def get_unsupplied_default_args(self) -> dict[str, Any]:
        return {
            n: p.default
            for n, p in self.get_unsupplied_arg_params().items()
            if p.default != p.empty
        }

    def get_accepted_supplied_and_default_args(self) -> dict[str, Any]:
        return self._get_accepted_supplied_args() | self.get_unsupplied_default_args()

    @classmethod
    def is_self_indirect_ref(cls, value: str, arg_name: str):
        return cls._get_indirect_key(value) == arg_name

    @classmethod
    def _get_indirect_key(cls, value: Any) -> str | None:
        if value and isinstance(value, str) and value.startswith(cls.INDIRECT_ARG_CHAR):
            return value.removeprefix(cls.INDIRECT_ARG_CHAR)
        return None

    @classmethod
    def resolve_indirect(cls, input_dict: dict[str, Any]) -> dict[str, Any]:
        return input_dict | cls._get_indirect_updates(input_dict, input_dict)

    @classmethod
    def _get_indirect_updates(
        cls,
        # data with indirect keys to resolve.
        args_to_resolve: dict[str, Any],
        #
        # data available for resolutions whose indirect keys
        # should themselves NOT be resolved.
        resolve_data: dict[str, Any],
    ) -> dict[str, Any]:

        args_to_indirect_keys = {}
        for arg_name, arg_val in args_to_resolve.items():
            if i_key := cls._get_indirect_key(arg_val):
                args_to_indirect_keys[arg_name] = i_key
        indirect_keys_to_arg_names: dict[str, set[str]] = {}
        for arg_name, i_key in args_to_indirect_keys.items():
            if i_key not in indirect_keys_to_arg_names:
                indirect_keys_to_arg_names[i_key] = set()
            indirect_keys_to_arg_names[i_key].add(arg_name)

        cur_done_args_names: set[str] = set()
        indirect_key_updates = {}
        args_names_to_resolve = dict(args_to_indirect_keys)
        # keep resolving until a loop resolves no arg names.
        while set(args_names_to_resolve.keys()) != cur_done_args_names:
            next_resolve_args_to_indirect_keys = {}
            cur_done_args_names = set()
            for arg_name, i_key in args_names_to_resolve.items():
                if i_key in resolve_data:
                    indirect_key_updates[arg_name] = resolve_data[i_key]
                    # check if now that arg_name is set, can anything else be resolved
                    for arg_name_ref in indirect_keys_to_arg_names.get(arg_name) or []:
                        if arg_name_ref not in cur_done_args_names:
                            next_resolve_args_to_indirect_keys[arg_name_ref] = arg_name
                cur_done_args_names.add(arg_name)
            args_names_to_resolve = next_resolve_args_to_indirect_keys

        return indirect_key_updates

    def get_and_remove_chain_depth(self) -> int:
        vals = []
        for l in [self.unaccepted_args, self.kwargs]:
            if "chain_depth" in l:
                vals.append(l.pop("chain_depth"))
        if vals:
            return vals[-1]
        return 0

    def get_required_arg_names(self):
        return self.fx_params.get_required_arg_names()

    def get_optional_args_to_default_values(self):
        return self.fx_params.get_optional_args_to_default_values()

    def get_post_pydantic_convert_supplied_arg_names(self) -> set[str]:
        convertible: set[str] = set()
        arg_names_to_model_cls = self._get_arg_names_to_pydantic_model_cls()
        all_args = set(self.all_supplied_args())
        for unbound_name, unbound_param in self.get_unsupplied_arg_params().items():
            if unbound_param.kind not in (
                unbound_param.VAR_POSITIONAL,
                unbound_param.VAR_KEYWORD,
            ):
                if (model_cls := arg_names_to_model_cls.get(unbound_name)) and all(
                    field_input_names & all_args
                    for field_input_names in _get_model_input_names_by_field(
                        model_cls
                    ).values()
                ):
                    convertible.add(unbound_name)  # we can create this

                if any(
                    unbound_name in model_cls.model_fields and model_arg in all_args
                    for model_arg, model_cls in arg_names_to_model_cls.items()
                ):
                    # we can pull this up to the bog from a modelled arg.
                    # for backwards compatibility
                    convertible.add(unbound_name)

        return convertible

    def get_unbound_required_arg_names(self) -> set[str]:
        return self.get_required_arg_names() - set(
            self.get_accepted_supplied_and_default_args()
        )

    def _get_arg_names_to_pydantic_model_cls(
        self,
    ) -> dict[str, type["FireXBaseBaseModel"]]:
        return {
            arg_name: fx_model_cls
            for arg_name, param in self.fx_params.parameters.items()
            if (fx_model_cls := _get_fx_model_subclass(param))
        }

    def get_pydantic_convertible_arg_names(self) -> set[str]:
        convertible: set[str] = set()
        if self.pydantic_validate != ValidateArgs.DISABLED:
            for model_cls in self._get_arg_names_to_pydantic_model_cls().values():
                for input_names in _get_model_input_names_by_field(model_cls).values():
                    convertible.update(input_names)
        return convertible

    def get_args_to_indirect_value_keys(self) -> dict[str, str]:
        args_to_indirect_value_keys = {}
        for arg_name, value in self._get_accepted_supplied_args().items():
            if indirect_name := self._get_indirect_key(value):
                args_to_indirect_value_keys[arg_name] = indirect_name
        return args_to_indirect_value_keys

    def get_public_supplied_args(self) -> types.MappingProxyType[str, Any]:
        # all signature accepted and unaccepted args, no defaults.
        return types.MappingProxyType(
            {
                k: v
                for k, v in self.all_supplied_args().items()
                if k != AutoInjectRegistry.AUTO_IN_REG_ABOG_KEY
            }
        )

    @property
    def return_args(self):
        return self.all_supplied_args()

    def init_auto_inject_registry(self, auto_inject_args: list["AutoInjectSpec"]):
        # expected to only be called by the root task.
        assert AutoInjectRegistry.AUTO_IN_REG_ABOG_KEY not in self.unaccepted_args, (
            "AutoInjectRegistry already initialized"
        )

        # special key is never accepted by definition.
        self.unaccepted_args[AutoInjectRegistry.AUTO_IN_REG_ABOG_KEY] = (
            AutoInjectRegistry.create_auto_in_reg(auto_inject_args)
        )

    def get_auto_inject_registry(self) -> "AutoInjectRegistry":
        return (
            self.unaccepted_args.get(AutoInjectRegistry.AUTO_IN_REG_ABOG_KEY)
            or AutoInjectRegistry.empty_auto_inject_reg()
        )

    @classmethod
    def infra_return_keys(cls) -> set[str]:
        return {RETURN_KEYS_KEY, AutoInjectRegistry.AUTO_IN_REG_ABOG_KEY}

    def has_auto_reg(self) -> bool:
        return AutoInjectRegistry.AUTO_IN_REG_ABOG_KEY in self.all_supplied_args()

    def update_validated_args(self):
        if self.pydantic_validate != ValidateArgs.DISABLED:
            updates = _pydantic_validate_args(
                self.pydantic_validate,
                fx_params=self.fx_params,
                input_service_args=self.get_public_supplied_args(),
            )
            self.update(updates)
            hoisted_updates = _pydantic_hoist_modelled_fields(
                self.get_unsupplied_arg_params(),
                self.get_public_supplied_args(),
            )
            self.update(hoisted_updates)

    @staticmethod
    def get_auto_inject_type(annotation) -> type | None:
        if (
            typing.get_origin(annotation) is typing.Annotated
            and annotation.__metadata__[0] == "FireXAutoInject"
        ):
            return annotation.__origin__
        return None


def _pydantic_hoist_modelled_fields(
    unsupplied_args: dict[str, inspect.Parameter],
    input_service_args: typing.Mapping[str, Any],
) -> dict[str, Any]:
    #
    # see if an accepted but unsupplied arg can be supplied via a datamodelled field
    # that matches types.
    hoisted_from_modelled_updates: dict[str, Any] = {}
    for unsupplied_arg_name, unsupplied_arg_param in unsupplied_args.items():
        for supplied_arg_name, supplied_arg_val in input_service_args.items():
            if isinstance(supplied_arg_val, FireXBaseBaseModel) and (
                unsupplied_arg_name in supplied_arg_val.__dict__
                or unsupplied_arg_name in supplied_arg_val.__pydantic_computed_fields__
            ):
                # we have the arg by name, check type match
                if (
                    not unsupplied_arg_param.annotation
                    or unsupplied_arg_param.annotation == unsupplied_arg_param.empty
                ):
                    type_match = True
                elif f_info := supplied_arg_val.__class__.model_fields.get(
                    unsupplied_arg_name
                ):
                    type_match = unsupplied_arg_param.annotation == f_info.annotation
                elif cf_info := supplied_arg_val.__class__.model_computed_fields.get(
                    unsupplied_arg_name
                ):
                    type_match = unsupplied_arg_param.annotation == cf_info.return_type
                else:
                    type_match = False

                if type_match:
                    logger.debug(
                        f"hoisting in to arg {unsupplied_arg_name} from {supplied_arg_name}.{unsupplied_arg_name}"
                    )
                    if unsupplied_arg_name in supplied_arg_val.__dict__:
                        hoisted_val = supplied_arg_val.__dict__[unsupplied_arg_name]
                    elif (
                        unsupplied_arg_name
                        in supplied_arg_val.__pydantic_computed_fields__
                    ):
                        hoisted_val = getattr(supplied_arg_val, unsupplied_arg_name)
                    else:
                        assert False, (
                            f"{unsupplied_arg_name} must be in model: {supplied_arg_val}"
                        )
                    hoisted_from_modelled_updates[unsupplied_arg_name] = hoisted_val

    return hoisted_from_modelled_updates


def _get_base_type(annotation):
    origin = typing.get_origin(annotation)
    if origin is typing.Union or origin is types.UnionType:
        args = typing.get_args(annotation)
        inner_types = [arg for arg in args if arg is not type(None)]
        return inner_types[0] if inner_types else None

    return annotation


# Sorry for silly "BaseBase", temporary while internal Cisco implementation
# is iterated on. Final version will be upstreamed.
class FireXBaseBaseModel(pydantic.BaseModel):
    @classmethod
    def firex_load(cls, data) -> Self:
        try:
            return cls.model_validate(data, strict=False)
        except pydantic.ValidationError as e:
            for e_entry in e.errors():
                logger.error(e_entry)
            raise


def _get_fx_model_subclass(
    param: inspect.Parameter,
) -> type[FireXBaseBaseModel] | None:
    if param.annotation and param.annotation != param.empty:
        maybe_class = _get_base_type(param.annotation)
        if inspect.isclass(maybe_class) and issubclass(maybe_class, FireXBaseBaseModel):
            return maybe_class
    return None


def _get_model_input_names_by_field(
    model_cls: type[pydantic.BaseModel],
) -> dict[str, set[str]]:
    """
    The top-level input keys pydantic will populate each of model_cls's fields from,
    which aren't the field names when the fields have aliases.
    """
    by_alias = model_cls.model_config.get("validate_by_alias", True)
    by_name = model_cls.model_config.get("validate_by_name", False)
    input_names_by_field: dict[str, set[str]] = {}
    for field_name, field_info in model_cls.model_fields.items():
        input_names: set[str] = set()
        # pydantic sets validation_alias from alias or an alias_generator too.
        alias = field_info.validation_alias
        if alias is None or by_name:
            input_names.add(field_name)
        if alias is not None and by_alias:
            for choice in (
                alias.choices if isinstance(alias, pydantic.AliasChoices) else [alias]
            ):
                # an AliasPath reads from within the value of its first key.
                input_names.add(
                    choice.path[0] if isinstance(choice, pydantic.AliasPath) else choice
                )
        input_names_by_field[field_name] = input_names
    return input_names_by_field


def _pydantic_validate_args(
    pydantic_validate: ValidateArgs,
    fx_params: _FireXArgParameters,
    input_service_args: types.MappingProxyType[str, Any],
) -> dict[str, Any]:
    adapter_updates: dict[str, Any] = {}
    for arg_name, param in fx_params.parameters.items():
        if param.annotation and param.annotation != param.empty:
            attempting_expand_default = False
            try:
                fx_model_cls = _get_fx_model_subclass(param)
                if arg_name in input_service_args and not (
                    # if it's a firex model that has a default value of None,
                    # and the current value is None, try to populate from abog
                    # instead of native pydantic conversion being done here.
                    fx_model_cls
                    and (
                        attempting_expand_default := (
                            input_service_args[arg_name] is None
                            and param.default is None
                        )
                    )
                ):
                    adapter = _get_annotation_validator(param.annotation).get_adapter(
                        pydantic_validate
                    )
                    if adapter is None:
                        # pydantic can't do anything useful with this annotation.
                        # Already logged once when the annotation was classified.
                        continue
                    init_value = input_service_args[arg_name]
                    adapted_value = adapter.validate_python(init_value)
                elif fx_model_cls:
                    # if the parameter is a FireXBaseModel and wasn't explicitly
                    # suppplied by name, see if it can be constructed from the abog.
                    logger.info(
                        f"Attempting to populate firex modelled arg {arg_name} ({fx_model_cls.__name__}) from bog: "
                    )
                    init_value = dict(input_service_args)
                    adapted_value = fx_model_cls.firex_load(init_value)
                else:
                    adapted_value = init_value = input_service_args  # noop
            except (ValueError, pydantic.PydanticUserError) as e:
                # pydantic.ValidationError is a ValueError, but schema problems
                # (e.g. a model with unresolved refs) are PydanticUserErrors, which
                # are RuntimeErrors. Neither should escape an ATTEMPTed validation.
                #
                # if a default of None can't be filled in, that's OK the default is fine.
                if not attempting_expand_default:
                    msg = f"Failed to convert arg {arg_name} to {param.annotation}"
                    if pydantic_validate == ValidateArgs.REQUIRE:
                        raise ValueError(msg) from e
                    logger.warning(msg)  # FIXME: bump to error
            else:
                if init_value != adapted_value:
                    logger.debug(
                        f"Pydantic converted {arg_name} to {param.annotation} value: {adapted_value}"
                    )
                    adapter_updates[arg_name] = adapted_value
    return adapter_updates


@dataclasses.dataclass(frozen=True)
class _AnnotationValidator:
    """
    What pydantic is able to do with a single annotation.

    This is a property of the annotation alone, so it's determined once and
    cached. It is deliberately separate from the per-call question of whether
    some value satisfies that annotation.
    """

    # None when pydantic can't build a schema for the annotation at all, either
    # because nothing in it is modellable or because it can't be resolved.
    adapter: pydantic.TypeAdapter | None

    # True when every leaf pydantic generated is a bare isinstance() check, i.e.
    # the annotation names types pydantic knows nothing about. Such a schema can
    # never coerce a value, it can only reject one.
    is_instance_only: bool

    def get_adapter(
        self, pydantic_validate: ValidateArgs
    ) -> pydantic.TypeAdapter | None:
        if self.is_instance_only and pydantic_validate != ValidateArgs.REQUIRE:
            # An isinstance() assertion can never repair a value, it can only turn a
            # working run in to a failing one (e.g. a JSON round-tripped child result
            # arriving as a dict), so only apply it when validation is REQUIREd.
            return None
        return self.adapter


_UNVALIDATABLE_ANNOTATION = _AnnotationValidator(adapter=None, is_instance_only=False)

# Building a TypeAdapter is expensive, and the result only depends on the annotation.
_ANNOTATION_VALIDATORS: dict[Any, _AnnotationValidator] = {}


def _get_annotation_validator(annotation) -> _AnnotationValidator:
    try:
        cached = _ANNOTATION_VALIDATORS.get(annotation)
    except TypeError:
        return _build_annotation_validator(annotation)  # unhashable annotation
    if cached is None:
        cached = _ANNOTATION_VALIDATORS[annotation] = _build_annotation_validator(
            annotation
        )
    return cached


def _build_annotation_validator(annotation) -> _AnnotationValidator:
    if isinstance(annotation, str):
        # 'from __future__ import annotations' (PEP 563) leaves annotations as strings.
        # pydantic treats a str as a ForwardRef and resolves it against the namespace of
        # whoever constructed the TypeAdapter -- i.e. this module -- not the task's module,
        # so it must never be handed one. See _get_signature_with_resolved_annotations.
        logger.debug(f"Cannot validate unresolved annotation {annotation!r}.")
        return _UNVALIDATABLE_ANNOTATION

    try:
        adapter = pydantic.TypeAdapter(
            annotation,
            # pydantic rejects a config outright for types that carry their own.
            config=(
                None
                if _annotation_has_own_pydantic_config(annotation)
                else pydantic.ConfigDict(arbitrary_types_allowed=True)
            ),
        )
        if not adapter.pydantic_complete:
            # An unresolvable forward ref raises nothing during construction, it
            # installs a mock validator that only fails once it's used. Turn that
            # in to the exception it should have been, without offering firexkit's
            # namespace to resolve names that belong to the task's module.
            adapter.rebuild(raise_errors=True, _parent_namespace_depth=0)
    # Third-party Pydantic schema hooks are allowed to raise arbitrary exceptions.
    except Exception as e:  # noqa: BLE001
        # Schema generation failures are PydanticUserErrors (RuntimeError), not
        # ValueErrors, and a third-party __get_pydantic_core_schema__ can raise anything.
        logger.debug(f"Pydantic cannot model annotation {annotation}: {e!r}")
        return _UNVALIDATABLE_ANNOTATION

    # Not logged when only an isinstance() check: that's what pydantic makes of every
    # annotation naming a plain class, and there's nothing to do about it.
    return _AnnotationValidator(
        adapter=adapter, is_instance_only=_schema_is_instance_only(adapter.core_schema)
    )


def _annotation_has_own_pydantic_config(annotation) -> bool:
    # Mirrors pydantic.type_adapter._type_has_config, which is private.
    if typing.get_origin(annotation) is typing.Annotated:
        annotation = typing.get_args(annotation)[0]
    try:
        return (
            issubclass(annotation, pydantic.BaseModel)
            or dataclasses.is_dataclass(annotation)
            or is_typeddict(annotation)
        )
    except TypeError:
        return False  # annotation is not a class


def _schema_is_instance_only(schema) -> bool:
    """True when every leaf pydantic generated for a core schema is a bare isinstance() check."""
    if not isinstance(schema, dict):
        return False
    schema_type = schema.get("type")
    if schema_type == "is-instance":
        return True
    if schema_type == "union":
        inner_schemas = [
            # choices entries are either a schema or a (schema, tag) tuple.
            choice[0] if isinstance(choice, tuple) else choice
            for choice in schema.get("choices", [])
        ]
    else:
        inner_schemas = [
            schema[key]
            for key in ("schema", "items_schema", "values_schema")
            if key in schema
        ]
    return bool(inner_schemas) and all(
        _schema_is_instance_only(s) for s in inner_schemas
    )


def log_unvalidatable_annotations(task_name: str, sig: inspect.Signature) -> None:
    """
    Classify (and therefore cache) every annotation of a task's signature so that
    annotations pydantic can't model are reported once, at registration, instead
    of from inside a running service.
    """
    for param in sig.parameters.values():
        if param.annotation and param.annotation is not param.empty:
            _get_annotation_validator(param.annotation)


def _validate_var_pos_arg(var_pos_name: str, var_pos_value) -> tuple[Any, ...]:
    try:
        return tuple(x for x in var_pos_value)
    except TypeError as e:
        #  Did we update() a VAR_POSITIONAL arg with a non-iterable arg? Don't do that!
        raise ValueError(
            f"VAR_POSITIONAL argument {var_pos_name} should always be an iterable"
        ) from e


def _resolve_indirect_prev_results_and_split_accepted_args(
    kwargs: types.MappingProxyType[str, Any],
    prev_task_result: types.MappingProxyType[str, Any],
    fx_params: _FireXArgParameters,  # sig.parameters
    bound_pos_arg_names: set[str],
) -> tuple[dict[str, Any], dict[str, Any]]:
    resolved_kwargs = dict(kwargs)
    unaccepted_args: dict[str, Any] = {}
    for pt_result_name, pr_result_val in prev_task_result.items():
        # Add previous task results to cur args only if any of
        #   - they're not already bound
        #   - the sig accepts varkeyword (e.g. **kwargs)
        if pt_result_name not in bound_pos_arg_names:
            if fx_params.accepts_kw_arg_name(pt_result_name):
                if (
                    pt_result_name not in resolved_kwargs
                    # if x='@x', and x was present in the original args, we must use it
                    or BagOfGoodies.is_self_indirect_ref(
                        resolved_kwargs[pt_result_name], pt_result_name
                    )
                ):
                    resolved_kwargs[pt_result_name] = pr_result_val
                else:
                    # pt_result_name has more explict value from kwargs, ignore prev result value
                    pass
            else:
                # Otherwise add to result args
                unaccepted_args[pt_result_name] = pr_result_val
    return resolved_kwargs, unaccepted_args


A = typing.TypeVar("A")
AutoInject = typing.Annotated[A, "FireXAutoInject"]

T = typing.TypeVar("T")


@dataclasses.dataclass
class AutoInjectSpec(typing.Generic[T]):
    arg_type: type[T]
    arg_name: str
    default_value: T
    value: T | None = None


@dataclasses.dataclass(frozen=True)
class AutoInjectRegistry:
    # dynamic auto inject keys/values
    _specs_by_name_and_type: dict[str, dict[type, AutoInjectSpec]]

    AUTO_IN_REG_ABOG_KEY: typing.ClassVar[str] = "__auto_inject_registry"
    EMPTY: typing.ClassVar[typing.Optional["AutoInjectRegistry"]] = None

    @classmethod
    def get_auto_inject_registry(
        cls,
        primary_args: dict[str, Any],
    ) -> typing.Optional["AutoInjectRegistry"]:
        return primary_args.get(cls.AUTO_IN_REG_ABOG_KEY)

    @classmethod
    def empty_auto_inject_reg(cls) -> "AutoInjectRegistry":
        if cls.EMPTY is None:
            cls.EMPTY = AutoInjectRegistry({})
        return cls.EMPTY

    @staticmethod
    def create_auto_in_reg(specs: list[AutoInjectSpec]) -> "AutoInjectRegistry":
        specs_by_name_and_type: dict[str, dict[type, AutoInjectSpec]] = {}

        for s in specs:
            if s.value is not None:
                raise ValueError(
                    f"AutoInjectRegistry should only be initialised with default values, but {s.arg_name} has a real value."
                )
            if s.arg_name not in specs_by_name_and_type:
                specs_by_name_and_type[s.arg_name] = {}
            if s.arg_type not in specs_by_name_and_type[s.arg_name]:
                specs_by_name_and_type[s.arg_name][s.arg_type] = s
            else:
                raise ValueError(f"Duplicate specs for {s.arg_name}[{s.arg_type}]")

        return AutoInjectRegistry(specs_by_name_and_type)

    def get_auto_injectable_arg_names(self) -> set[str]:
        return set(self._specs_by_name_and_type)

    def can_auto_inject(self, arg_name: str, arg_type: type) -> bool:
        return arg_type in self._specs_by_name_and_type.get(arg_name, {})

    def get(self, name: str, default=None) -> Any:
        if name in self._specs_by_name_and_type:
            specs = list(self._specs_by_name_and_type[name].values())
            assert len(specs) == 1, (
                f"Expected exactly one auto-inject value for {name}, found {len(specs)}"
            )
            return specs[0].value or specs[0].default_value

        if default is not None:
            return default
        return None

    def with_auto_inject_args(
        self, pos_and_kw_args: dict[str, Any]
    ) -> "AutoInjectRegistry":
        """Resolve explicit overrides without changing the inherited registry."""
        updated_specs = {}
        for arg_name, arg_val in pos_and_kw_args.items():
            if (
                arg_name in self._specs_by_name_and_type
                and (
                    auto_in_arg := self._get_spec_by_name_and_instance(
                        arg_name, arg_val
                    )
                )
                and auto_in_arg.value != arg_val
            ):
                logger.info(
                    f"Overwriting auto-inject arg {arg_name} with abog value: {arg_val}"
                )
                updated_specs[arg_name] = self._specs_by_name_and_type[arg_name] | {
                    auto_in_arg.arg_type: dataclasses.replace(
                        auto_in_arg, value=arg_val
                    )
                }

        if not updated_specs:
            return self
        return AutoInjectRegistry(self._specs_by_name_and_type | updated_specs)

    def _get_spec_by_name_and_instance(
        self, arg_name: str, val: typing.Any
    ) -> AutoInjectSpec | None:
        for t, spec in self._specs_by_name_and_type[arg_name].items():
            if isinstance(val, t):
                return spec
        return None

    def _get_spec_by_name_and_type(
        self, arg_name: str, _type: type
    ) -> AutoInjectSpec | None:
        if arg_name not in self._specs_by_name_and_type:
            logger.error(
                f"AutoInjectRegistry not statically initialized for {arg_name}"
            )
        elif _type not in self._specs_by_name_and_type[arg_name]:
            logger.error(
                f"AutoInjectRegistry not statically initialized for {arg_name}/[{_type}]"
            )
        else:
            return self._specs_by_name_and_type[arg_name][_type]
        return None

    def get_auto_inject_values(
        self,
        # TODO: could validate bound AutoInject values adhere to AutoInject's type.
        unbound_parameters: typing.Mapping[str, inspect.Parameter],
    ) -> dict[str, typing.Any]:
        auto_inject_kwargs = {}
        possible_auto_injectable_params = {
            k: p
            for k, p in unbound_parameters.items()
            # does the receiving task declare any unbound AutoInject
            # args that should be auto-injected?
            if BagOfGoodies.get_auto_inject_type(p.annotation)
        }
        for auto_inject_name, param in possible_auto_injectable_params.items():
            auto_inject_type = BagOfGoodies.get_auto_inject_type(param.annotation)
            if auto_inject_type:
                spec = self._get_spec_by_name_and_type(
                    auto_inject_name, auto_inject_type
                )
                if spec:
                    if spec.value is not None:
                        logger.debug(
                            f"Setting non-default AutoInject {auto_inject_name}"
                        )
                        auto_in_v = spec.value
                    else:
                        logger.debug(f"Setting default AutoInject {auto_inject_name}")
                        auto_in_v = spec.default_value
                    auto_inject_kwargs[auto_inject_name] = auto_in_v
                else:
                    logger.warning(
                        f"AutoInject arg {auto_inject_name} did not match type {auto_inject_type}"
                    )
                    if param.default != param.empty:
                        logger.warning(
                            f"Not setting AutoInject {auto_inject_name} default {param.default} for down stream."
                        )

            else:
                raise TypeError(
                    f'AutoInject arg {auto_inject_name} has no inner type. The "Foo" in AutoInject[Foo] is required.'
                )
        if auto_inject_kwargs:
            logger.debug(f"Auto-Injecting args: {', '.join(auto_inject_kwargs)}")
        return auto_inject_kwargs
