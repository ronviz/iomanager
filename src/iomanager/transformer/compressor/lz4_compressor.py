import asyncio
from io import BytesIO

import lz4.frame

from iomanager.message import Message
from iomanager.transformer.compressor.exceptions import (
    CompressionError,
    DecompressionError,
)
from iomanager.transformer.transformer import MessageTransformer


class Lz4Compressor(MessageTransformer):
    def __init__(self, compression_level: int = 0) -> None:
        self._compression_level = compression_level

    async def transform_output(self, message: Message) -> None:
        message.data.seek(0)
        raw_bytes = message.data.read()
        try:
            compressed = await asyncio.to_thread(
                lz4.frame.compress,
                raw_bytes,
                compression_level=self._compression_level,
            )

            message.data = BytesIO(compressed)
        except Exception as e:
            raise CompressionError("Failed to compress message with lz4") from e

    async def transform_input(self, message: Message) -> None:
        message.data.seek(0)
        compressed_bytes = message.data.read()
        try:
            decompressed = await asyncio.to_thread(
                lz4.frame.decompress,
                compressed_bytes,
            )

            message.data = BytesIO(decompressed)
        except Exception as e:
            raise DecompressionError("Failed to decompress message with lz4") from e
