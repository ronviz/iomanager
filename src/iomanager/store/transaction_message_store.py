import logging
from typing import override

from iomanager.message import Message
from iomanager.store.message_store import MessageNotFoundError, MessageStore
from iomanager.transaction import CallbackTransaction

logger = logging.getLogger(__name__)


class TransactionHandlingMessageStore(MessageStore):
    def __init__(self, message_store: MessageStore, get_delete_on_commit: bool = False):
        """
        Wraps MessageStore
        If get_delete_on_commit is True, then get_message will return a message
          with a transaction that deletes the message on commit
        """
        self._message_store = message_store
        self._get_delete_on_commit = get_delete_on_commit

    @override
    async def get_message(self, key: str) -> Message:
        if not self._get_delete_on_commit:
            return await self._message_store.get_message(key)

        message = await self._message_store.get_message(key)
        message.transaction = CallbackTransaction(
            commit_callback=lambda: self._message_store.delete_message(key),
        )
        return message

    @override
    async def put_message(self, key: str, message: Message):
        try:
            original_message = await self._message_store.get_message(key)
            rollback_callback = lambda: self._message_store.put_message(
                key, original_message
            )
        except MessageNotFoundError:
            rollback_callback = lambda: self._message_store.delete_message(key)

        await self._message_store.put_message(key, message)
        message.transaction = CallbackTransaction(
            rollback_callback=rollback_callback,
        )
        return message

    @override
    async def delete_message(self, key: str) -> Message:
        try:
            message = await self._message_store.get_message(key)
        except MessageNotFoundError:
            logger.warning(f"Message with key {key} not found for deletion.")
        message.transaction = CallbackTransaction(
            commit_callback=lambda: self._message_store.delete_message(key),
        )
        return message
