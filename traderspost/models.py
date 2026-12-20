"""The request and response types of the API: ``from traderspost.models import CreateOrderInput, OrderSide``.

A value an enum does not know (a new status the server sends) is kept as the raw string instead of failing the call.
"""

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    # What a type checker and an editor see: every model of the API.
    from traderspost._generated.models import *  # noqa: F403
else:
    from traderspost._generated import models as _models

    _internal = ("Outcome", "Written", "Previewed")  # the wire unions of a write that may be previewed: the client answers the result or the preview itself

    __all__ = sorted(name for name in vars(_models) if name[:1].isupper() and not name.endswith(_internal))
    globals().update({name: getattr(_models, name) for name in __all__})
