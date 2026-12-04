from io import BytesIO

from pydantic import BaseModel

from iomanager.message import Message
from iomanager.transaction.noop_transaction import NoopTransaction


class SchematicSerializer:
    @staticmethod
    def schema_to_message(schema: BaseModel) -> Message:
        return Message(
            data=BytesIO(schema.model_dump_json().encode("utf-8")),
            metadata=getattr(schema, "metadata", {}),
            transaction=NoopTransaction(),
        )

    @staticmethod
    def message_to_schema(message: Message, schema_class: type[BaseModel]) -> BaseModel:
        message.data.seek(0)
        return schema_class.model_validate_json(message.data.read().decode("utf-8"))
