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
