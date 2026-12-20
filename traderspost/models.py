"""The request and response types of the API: ``from traderspost.models import CreateOrderInput, OrderSide``.

A value an enum does not know (a new status the server sends) is kept as the raw string instead of failing the call.

Building a model with a value that is not valid (``CreateOrderInput(quantity=10)``: a decimal is a string) raises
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
    from traderspost._guard import invalid_argument

    _internal = ("Outcome", "Written", "Previewed")  # the wire unions of a write that may be previewed: the client answers the result or the preview itself

    __all__ = sorted(name for name in vars(_models) if name[:1].isupper() and not name.endswith(_internal))
    globals().update({name: getattr(_models, name) for name in __all__})

    def _raise_sdk_errors(model: type) -> None:
        """A model built by hand raises the SDK's error, not pydantic's. Reading an answer (``from_dict``) is not touched."""
        original = model.__init__

        @functools.wraps(original)  # keeps pydantic's marker that this is the base initializer, so nested validation is unchanged
        def __init__(self: BaseModel, /, **data: object) -> None:
            try:
                original(self, **data)
            except ValidationError as error:
                raise invalid_argument(error, what=type(self).__name__) from None

        model.__init__ = __init__  # type: ignore[misc, method-assign]

    for _name in __all__:
        _model = globals()[_name]

        if isinstance(_model, type) and issubclass(_model, BaseModel):
            _raise_sdk_errors(_model)
