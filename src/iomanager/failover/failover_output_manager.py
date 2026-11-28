from typing import override

from iomanager.failover.failover_message_publisher import FailoverMessagePublisher
from iomanager.output.output_manager import OutputManager


class FailoverOutputManager(OutputManager):
    def __init__(
        self, primary_manager: OutputManager, failover_manager: OutputManager
    ) -> None:
        self._primary_manager = primary_manager
        self._failover_manager = failover_manager

    @override
    async def connect(self) -> None:
        await self._primary_manager.connect()
        await self._failover_manager.connect()

    @override
    async def close(self) -> None:
        await self._primary_manager.close()
        await self._failover_manager.close()

    async def get_message_publisher(self, destination: str) -> FailoverMessagePublisher:
        primary_publisher = await self._primary_manager.get_message_publisher(
            destination
        )
        failover_publisher = await self._failover_manager.get_message_publisher(
            destination
        )
        return FailoverMessagePublisher(primary_publisher, failover_publisher)
