from abc import ABC, abstractmethod

from iomanager.message import Message


class MessageConsumer(ABC):
    @abstractmethod
    async def get_message(self) -> Message:
        pass
