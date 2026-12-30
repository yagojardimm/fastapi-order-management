from typing import List
from uuid import uuid4

from app.kafka_publisher import kafka_publisher
from app.models import Order, OrderCreate, OrderStatus
from app.queue_publisher import rabbitmq_publisher
from app.repositories.order_repository import order_repository


class OrderService:
    async def create_order(self, order_in: OrderCreate) -> Order:
        order_id = str(uuid4())
        order_doc = {
            "_id": order_id,
            "client_name": order_in.client_name,
            "product_name": order_in.product_name,
            "quantity": order_in.quantity,
            "status": OrderStatus.PENDENTE.value,
        }

        await order_repository.create(order_doc)

        await rabbitmq_publisher.publish_order_created(
            order_id=order_id,
            client_name=order_in.client_name,
            product_name=order_in.product_name,
        )

        order = Order(
            id=order_id,
            client_name=order_in.client_name,
            product_name=order_in.product_name,
            quantity=order_in.quantity,
            status=OrderStatus.PENDENTE,
        )

        await kafka_publisher.publish_order_event("pedido_criado", order.model_dump(mode="json"))
        return order

    async def list_orders(self, skip: int = 0, limit: int = 20) -> List[Order]:
        docs = await order_repository.list_orders(skip=skip, limit=limit)
        return [
            Order(
                id=doc["_id"],
                client_name=doc["client_name"],
                product_name=doc["product_name"],
                quantity=doc["quantity"],
                status=OrderStatus(doc["status"]),
            )
            for doc in docs
        ]


order_service = OrderService()
