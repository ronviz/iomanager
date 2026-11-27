from abc import ABC, abstractmethod
from dataclasses import dataclass
from io import BytesIO


@dataclass
class ProcessingResult:
    data: BytesIO
    destination: str


class Processor(ABC):
    @abstractmethod
    def process_message(self, data: BytesIO) -> list[ProcessingResult]:
        pass
