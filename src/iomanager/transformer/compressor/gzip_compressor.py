from __future__ import annotations

import asyncio
import gzip
import logging
from io import BytesIO

from iomanager.message import Message
from iomanager.transformer.compressor.exceptions import CompressionError
from iomanager.transformer.transformer import MessageTransformer

logger = logging.getLogger(__name__)


class GzipCompressor(MessageTransformer):
    def __init__(self, compresslevel: int = 6) -> None:
        self._compresslevel = compresslevel

    async def transform_output(self, message: Message) -> None:
        message.data.seek(0)
        raw_bytes = message.data.read()
        try:
            compressed = await asyncio.to_thread(
                gzip.compress,
                raw_bytes,
                compresslevel=self._compresslevel,
            )

            message.data = BytesIO(compressed)
        except Exception as e:
            raise CompressionError("Failed to compress message with gzip") from e

    async def transform_input(self, message: Message) -> None:
        message.data.seek(0)
        compressed_bytes = message.data.read()
        try:
            decompressed = await asyncio.to_thread(gzip.decompress, compressed_bytes)

            message.data = BytesIO(decompressed)
        except Exception as e:
            raise CompressionError("Failed to decompress message with gzip") from e
