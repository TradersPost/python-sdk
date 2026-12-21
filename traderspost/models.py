"""The request and response types of the API: ``from traderspost.models import CreateOrderInput, OrderSide``.

A value an enum does not know (a new status the server sends) is kept as the raw string instead of failing the call, and written back
unchanged. A decimal field of a model you build also takes a ``decimal.Decimal`` or an ``int``, written as its exact plain decimal string;
answers keep decimals as strings.

Building a model with a value that is not valid (``CreateOrderInput(quantity=10.5)``: a float has already rounded) raises
:class:`traderspost.InvalidArgumentError`, a :class:`traderspost.TradersPostError` whose ``errors`` list each field.
"""

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    # What a type checker and an editor see: every model of the API.
    from traderspost._generated.models import *  # noqa: F403
else:
    import functools

    from pydantic import BaseModel, ValidationError

    from traderspost._generated import models as _models
    from traderspost._decimals import convert, decimal_fields
    from traderspost._guard import invalid_argument

    from traderspost._operations import WIRE_MODELS  # the types only the wire needs, listed by the generator: the client answers the result or the preview itself

    __all__ = sorted(name for name in vars(_models) if name[:1].isupper() and name not in WIRE_MODELS)
    globals().update({name: getattr(_models, name) for name in __all__})

    def _raise_sdk_errors(model: type) -> None:
        """A model built by hand raises the SDK's error, not pydantic's, and takes a ``Decimal`` or an ``int`` for a decimal field.
        Reading an answer (``from_dict``) is not touched."""
        original = model.__init__
        decimals = decimal_fields(model)  # type: ignore[arg-type]

        @functools.wraps(original)  # keeps pydantic's marker that this is the base initializer, so nested validation is unchanged
        def __init__(self: BaseModel, /, **data: object) -> None:
            convert(data, decimals, type(self).__name__)

            try:
                original(self, **data)
            except ValidationError as error:
                raise invalid_argument(error, what=type(self).__name__) from None

        model.__init__ = __init__  # type: ignore[misc, method-assign]

    for _name in __all__:
        _model = globals()[_name]

        if isinstance(_model, type) and issubclass(_model, BaseModel):
            _raise_sdk_errors(_model)

    for _name in __all__:
        _public = globals()[_name]

        if isinstance(_public, type):
            _public.__module__ = __name__  # ``traderspost.models.Order`` in a repr or a pickle, not the generator's private module
