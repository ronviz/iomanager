import inspect
from unittest.mock import create_autospec


class SpyMixin:
    """ Wrap the all bound methods so they execute logic AND tracks calls """
    def __init__(self):
        for name, member in inspect.getmembers(self, predicate=inspect.ismethod):
            # Skip dunder methods (__init__, __repr__, etc.)
            if name.startswith("__"):
                continue

            wrapped = create_autospec(member, wraps=member)
            setattr(self, name, wrapped)