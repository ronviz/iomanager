import logging
from typing import override

from iomanager.message import Message
from iomanager.transformer.compressor.exceptions import DecompressionError
from iomanager.transformer.transformer import MessageTransformer

logger = logging.getLogger(__name__)

COMPRESSOR_NAME_METADATA_KEY = "x-compressor-name"


class AdaptiveCompressor(MessageTransformer):
    """
    Gets a list of compressors.
    Can decompress any message that was compressed by one of the internal compressors.
    Compresses using the default compressor.
    """

    def __init__(
        self,
        compressors: list[MessageTransformer],
        default_compressor: MessageTransformer,
        drop_uncompressed_message: bool = False,
    ) -> None:
        """
        :param drop_uncompressed_message: If true, will reject messages that were not
            compressed using AdaptiveCompressor; else, will leave them as-is.
        """
        self._name_to_compressor: dict[str, MessageTransformer] = {
            self._get_compressor_name(compressor): compressor
            for compressor in compressors
        }
        self.add_compressor(default_compressor)
        self._default_compressor_name = self._get_compressor_name(default_compressor)
        self._drop_uncompressed_message = drop_uncompressed_message

    @staticmethod
    def _get_compressor_name(compressor: MessageTransformer) -> str:
        return type(compressor).__name__

    def add_compressor(self, compressor: MessageTransformer) -> None:
        self._name_to_compressor[self._get_compressor_name(compressor)] = compressor

    def set_default_compressor(self, compressor: MessageTransformer) -> None:
        self._default_compressor_name = self._get_compressor_name(compressor)

        if self._default_compressor_name not in self._name_to_compressor:
            self.add_compressor(compressor)

    @override
    async def transform_output(self, message: Message) -> None:
        compressor = self._name_to_compressor[self._default_compressor_name]
        await compressor.transform_output(message)
        message.metadata[COMPRESSOR_NAME_METADATA_KEY] = self._default_compressor_name

    @override
    async def transform_input(self, message: Message) -> None:
        original_compressor_name = message.metadata.get(COMPRESSOR_NAME_METADATA_KEY)
        if original_compressor_name is None:
            if self._drop_uncompressed_message:
                logger.warning(
                    "Message was not compressed using 'AdaptiveCompressor'. Dropping"
                )
                raise DecompressionError(
                    "Message was not compressed using 'AdaptiveCompressor'"
                )

            logger.warning(
                "Message was not compressed using 'AdaptiveCompressor'. Assuming uncompressed message"
            )
            return

        if original_compressor_name not in self._name_to_compressor:
            raise DecompressionError(
                f"Could not decompress message. '{original_compressor_name}' is not registered in 'AdaptiveCompressor'"
            )

        original_compressor = self._name_to_compressor[original_compressor_name]
        await original_compressor.transform_input(message)
        message.metadata.pop(COMPRESSOR_NAME_METADATA_KEY, None)
