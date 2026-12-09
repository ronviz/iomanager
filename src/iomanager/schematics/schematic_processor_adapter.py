from typing import Any, override

from iomanager.message import Message
from iomanager.message_processor import ProcessingResult, Processor
from iomanager.schematics.schematic_processor import SchematicProcessor
from iomanager.schematics.schematic_serializer import SchematicSerializer


class SchematicProcessorAdapter(Processor):
    def __init__(self, schematic_processor: SchematicProcessor[Any]) -> None:
        self._schematic_processor = schematic_processor

    @override
    async def process_message(self, message: Message) -> list[ProcessingResult]:
        message.data.seek(0)
        validated_input = SchematicSerializer.message_to_schema(
            message, self._schematic_processor.input_schema
        )

        schematic_results = await self._schematic_processor.process_schema(
            validated_input, message.transaction
        )

        final_results: list[ProcessingResult] = []
        for result in schematic_results:
            final_message = SchematicSerializer.schema_to_message(result.schema)
            final_message.transaction = result.transaction
            final_results.append(
                ProcessingResult(
                    message=final_message,
                    destination=result.destination,
                )
            )
        return final_results

    @override
    async def start(self) -> None:
        await self._schematic_processor.start()

    @override
    async def stop(self) -> None:
        await self._schematic_processor.stop()
