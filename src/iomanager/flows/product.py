from uuid import uuid4

from pydantic import BaseModel, Field


class Product(BaseModel):
    origin_id: str = Field(default_factory=lambda: uuid4().hex)
    parent_id: str = Field(default_factory=lambda: uuid4().hex)
    _id: str = Field(default_factory=lambda: uuid4().hex)
    product_type: str

    def clone(self) -> "Product":
        return Product(
            origin_id=self.origin_id, parent_id=self._id, product_type=self.product_type
        )
