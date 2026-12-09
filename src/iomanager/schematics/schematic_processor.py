from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any, ClassVar, get_args

from pydantic import BaseModel

from iomanager.transaction.transaction import Transaction


@dataclass
class SchematicResult:
    """
    Represents the result of processing a schema, including the processed schema and the destination for the output.
    """

    schema: BaseModel
    destination: str
    transaction: Transaction


class SchematicProcessor[T: BaseModel](ABC):
    """
    Allows processing of messages using pydantic schemas. The input schema is specified as a type parameter, and the output schema is returned as a SchematicResult.
    If you want to add metadata to the output message, you can do so by adding it to the `metadata` field on your schema
    """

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
    async def process_schema(
        self, schema: T, transaction: Transaction
    ) -> list[SchematicResult]:
        pass

    @abstractmethod
    async def start(self) -> None:
        """
        Gets called on starting the service. Open all I/O connections here
        """
        pass

    @abstractmethod
    async def stop(self) -> None:
        """
        Gets called when service is stopped. Close all I/O connections here
        """
        pass