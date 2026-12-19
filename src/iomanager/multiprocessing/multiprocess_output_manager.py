import asyncio
import multiprocessing as mp
from multiprocessing.queues import Queue as MPQueue
from multiprocessing.synchronize import Event as MPEvent
from typing import override

from iomanager.message import Message
from iomanager.output.message_publisher import MessagePublisher
from iomanager.output.output_manager import OutputManager


class MultiprocessMessagePublisher(MessagePublisher):
    def __init__(self, destination: str, queue: MPQueue[tuple[str, Message]]):
        self._destination = destination
        self._queue = queue

    @override
    async def send_message(self, message: Message) -> None:
        self._queue.put((self._destination, message))


async def async_run_output_manager(
    output_manager: OutputManager,
    queue: MPQueue[tuple[str, Message]],
    stop_event: MPEvent,
) -> None:
    await output_manager.connect()
    while not stop_event.is_set():
        data = queue.get()
        if data is None:
            break
        destination, message = data
        message_publisher = await output_manager.get_message_publisher(destination)
        await message_publisher.send_message(message)
    await output_manager.close()


def run_output_manager(
    output_manager: OutputManager,
    queue: MPQueue[tuple[str, Message]],
    stop_event: MPEvent,
) -> None:
    asyncio.run(async_run_output_manager(output_manager, queue, stop_event))


class MultiprocessOutputManager(OutputManager):
    """
    Decorate OutputManager, runs it in another process and sends
    data to it via multiprocessing queue
    """

    def __init__(self, output_manager: OutputManager, queue_max_size: int = 0):
        self._output_manager = output_manager
        self._queue_max_size = queue_max_size
        self._queue: MPQueue[tuple[str, Message]] | None = None
        self._stop_event: MPEvent | None = None
        self._output_manager_process: mp.Process | None = None

    @override
    async def connect(self) -> None:
        self._queue = mp.Queue(maxsize=self._queue_max_size)
        self._stop_event = mp.Event()
        self._output_manager_process = mp.Process(
            target=run_output_manager,
            args=(self._output_manager, self._queue, self._stop_event),
        )
        self._output_manager_process.start()

    @override
    async def close(self) -> None:
        if self._stop_event is None or self._output_manager_process is None:
            return
        self._stop_event.set()
        self._output_manager_process.join()

    @override
    async def get_message_publisher(self, destination: str) -> MessagePublisher:
        if self._queue is None:
            raise RuntimeError("Must call `connect` first")
        return MultiprocessMessagePublisher(destination, self._queue)
