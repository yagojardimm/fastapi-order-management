from typing import Any, List
from app.database import get_collection


class OrderRepository:
    async def create(self, order_doc: dict[str, Any]) -> dict[str, Any]:
        collection = get_collection()
        await collection.insert_one(order_doc)
        return order_doc

    async def list_orders(self, skip: int = 0, limit: int = 20) -> List[dict[str, Any]]:
        collection = get_collection()
        cursor = collection.find().skip(skip).limit(limit)
        orders: List[dict[str, Any]] = []
        async for doc in cursor:
            orders.append(doc)
        return orders


order_repository = OrderRepository()
