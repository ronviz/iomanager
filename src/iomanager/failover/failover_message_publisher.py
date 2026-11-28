from typing import override

from iomanager.exceptions.base_exception import IOManagerException
from iomanager.message import Message
from iomanager.output.message_publisher import MessagePublisher


class FailoverMessagePublisher(MessagePublisher):
    def __init__(
        self, primary_publisher: MessagePublisher, failover_publisher: MessagePublisher
    ) -> None:
        self._primary_publisher = primary_publisher
        self._failover_publisher = failover_publisher

    @override
    async def send_message(self, message: Message) -> None:
        try:
            await self._primary_publisher.send_message(message)
        except IOManagerException:
            await self._failover_publisher.send_message(message)
