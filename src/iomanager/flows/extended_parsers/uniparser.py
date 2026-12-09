import asyncio
import json
from abc import abstractmethod
from io import BytesIO
from typing import override

from iomanager.flows.extended_parsers.extended_parser import ExtendedParser
from iomanager.flows.parsers.parser import Parser
from iomanager.flows.product import Product
from iomanager.hasher.hasher import Hasher
from iomanager.lock.context_manager_lock import ContextManagerLock
from iomanager.lock.lock_factory import LockFactory
from iomanager.message import Message
from iomanager.schematics.schematic_serializer import SchematicSerializer
from iomanager.store.message_store import MessageStore
from iomanager.transaction.noop_transaction import NoopTransaction
from iomanager.transaction.transaction import Transaction


class Segment(Product):
    unify_id: str


class UniparserBase(Parser):
    @abstractmethod
    def is_complete(self, segments: list[Segment]) -> bool:
        pass

    @abstractmethod
    def unify(self, segments: list[Segment]) -> list[Product]:
        pass

    @override
    def parse(self, product: Product) -> list[Product]:
        raise RuntimeError("This should not be called")


class UniparserRunner(ExtendedParser[UniparserBase]):
    def __init__(
        self,
        lock_factory: LockFactory,
        segments_message_store: MessageStore,
        metadata_message_store: MessageStore,
        hasher: Hasher,
    ):
        self._lock_factory = lock_factory
        self._segments_message_store = segments_message_store
        self._metadata_message_store = metadata_message_store
        self._hasher = hasher

    def _is_trigger_activated(self, segements: list[Segment]) -> bool:
        return False  # TODO

    def _get_segment_hash(self, segment: Segment) -> str:
        segment_hash = self._hasher.hash_message(
            SchematicSerializer.schema_to_message(segment)
        )
        return segment_hash

    def _get_segment_key(self, unify_id: str, segment_hash: str) -> str:
        return f"{unify_id}.{segment_hash}"

    def _get_metadata_key(self, unify_id: str) -> str:
        return f"metadata:{unify_id}"

    def _get_metadata_lock_key(self, unify_id: str) -> str:
        return f"metadata_lock:{unify_id}"

    def _get_unify_lock_key(self, unify_id: str) -> str:
        return f"unify_lock:{unify_id}"

    async def _get_hash_list(self, unify_id: str) -> list[str]:
        raw = await self._metadata_message_store.get_message(
            self._get_metadata_key(unify_id)
        )
        hash_list: list[str] = json.loads(raw.data.read())
        return hash_list

    async def _update_hash_list(self, unify_id: str, hash_list: list[str]) -> None:
        await self._metadata_message_store.put_message(
            self._get_metadata_key(unify_id),
            Message(
                data=BytesIO(json.dumps(hash_list).encode()),
                metadata={},
                transaction=NoopTransaction(),
            ),
        )

    async def _get_sements(self, unify_id: str, hash_list: list[str]) -> list[Segment]:
        get_segement_tasks = (
            self._segments_message_store.get_message(
                self._get_segment_key(unify_id, hash)
            )
            for hash in hash_list
        )
        segements = await asyncio.gather(*get_segement_tasks)
        return [  # ty: ignore[invalid-explicit-return]
            SchematicSerializer.message_to_schema(segement, Segment)
            for segement in segements
        ]

    @override
    async def run_for_base(
        self, base: UniparserBase, product: Product, transaction: Transaction
    ) -> list[Product]:
        if not isinstance(product, Segment):
            raise TypeError("Product must be a Segment")

        if base.is_complete([product]):
            return base.unify([product])

        segment_hash = self._get_segment_hash(product)
        await self._segments_message_store.put_message(
            self._get_segment_key(product.unify_id, segment_hash),
            SchematicSerializer.schema_to_message(product),
        )
        async with ContextManagerLock(
            await self._lock_factory.get_lock(
                self._get_metadata_lock_key(product.unify_id)
            )
        ):
            original_hash_list = await self._get_hash_list(product.unify_id)
            original_hash_list.append(segment_hash)
            await self._update_hash_list(product.unify_id, original_hash_list)

        segements = await self._get_sements(product.unify_id, original_hash_list)

        if not base.is_complete(segements) and not self._is_trigger_activated(
            segements
        ):
            return []

        async with ContextManagerLock(
            await self._lock_factory.get_lock(
                self._get_unify_lock_key(product.unify_id)
            )
        ):
            current_hash_list = await self._get_hash_list(product.unify_id)
            if set(original_hash_list).issubset(set(current_hash_list)):
                result = base.unify(segements)
            elif segment_hash not in current_hash_list:
                # Someone else has already unified this segment, so we're done here
                return []
            else:
                # This means that someone got the first lock before us and unified all the other segments, except the one we got.
                # So we need to check is_complete again
                segements = await self._get_sements(product.unify_id, current_hash_list)
                if base.is_complete(segements):
                    result = base.unify(segements)
                else:
                    # Now if the message is incomplete, we just dont do anything with this segment
                    return []

            # If we got here, that means we unified. Need to delete the segments from hash list
            async with ContextManagerLock(
                await self._lock_factory.get_lock(
                    self._get_metadata_lock_key(product.unify_id)
                )
            ):
                current_hash_list = await self._get_hash_list(product.unify_id)
                remaining_hashes = [
                    hash for hash in current_hash_list if hash not in original_hash_list
                ]
                await self._update_hash_list(product.unify_id, remaining_hashes)
                return result
