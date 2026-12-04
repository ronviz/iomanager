from io import BytesIO
from typing import Any, override

from iomanager.message import Message
from iomanager.message_processor import ProcessingResult, Processor
from iomanager.schematics.schematic_processor import SchematicProcessor


class SchematicProcessorAdapter(Processor):
    def __init__(self, schematic_processor: SchematicProcessor[Any]) -> None:
        self._schematic_processor = schematic_processor

    @override
    def process_message(self, message: Message) -> list[ProcessingResult]:
        message.data.seek(0)
        validated_input = self._schematic_processor.input_schema.model_validate_json(
            message.data.read()
        )

        schematic_results = self._schematic_processor.process_schema(validated_input)

        return [
            ProcessingResult(
                message=Message(
                    data=BytesIO(result.schema.model_dump_json().encode("utf-8")),
                    metadata=getattr(result.schema, "metadata", {}),
                    transaction=message.transaction,
                ),
                destination=result.destination,
            )
            for result in schematic_results
        ]
