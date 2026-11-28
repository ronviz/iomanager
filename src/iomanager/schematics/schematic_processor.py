from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any, ClassVar, get_args

from pydantic import BaseModel


@dataclass
class SchematicResult:
    schema: BaseModel
    destination: str


class SchematicProcessor[T: BaseModel](ABC):
    input_schema: ClassVar[type[BaseModel]]

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        for base in getattr(cls, "__orig_bases__", ()):
            args = get_args(base)
            if args and isinstance(args[0], type) and issubclass(args[0], BaseModel):
                cls.input_schema = args[0]
                return

        if not hasattr(cls, "input_schema"):
            raise TypeError(
                f"{cls.__name__} must specify a schema type parameter, "
                f"e.g. class {cls.__name__}(SchematicProcessor[MySchema])"
            )

    @abstractmethod
    def process_schema(self, schema: T) -> list[SchematicResult]:
        pass
