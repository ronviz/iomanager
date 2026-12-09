from abc import ABC, abstractmethod
from dataclasses import dataclass

from iomanager.message import Message


@dataclass
class ProcessingResult:
    message: Message
    destination: str


class Processor(ABC):
    @abstractmethod
    async def process_message(self, message: Message) -> list[ProcessingResult]:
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