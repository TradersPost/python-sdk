"""The resource classes behind ``client.strategies`` and the others, for type hints and test doubles::

    from unittest.mock import create_autospec
    from traderspost.resources import Strategies

    strategies = create_autospec(Strategies, instance=True)
"""

from traderspost._operations import *  # noqa: F403
from traderspost._operations import __all__ as __all__
