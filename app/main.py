import asyncio
import logging
from contextlib import asynccontextmanager
from typing import List

from fastapi import FastAPI, HTTPException, Query, status

from app.database import close_mongo_connection, connect_to_mongo
from app.kafka_publisher import kafka_publisher
from app.models import Order, OrderCreate
from app.queue_publisher import rabbitmq_publisher
from app.services.order_service import order_service

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


async def connect_services_with_retry():
    max_retries = 10
    retry_delay = 3

    for i in range(max_retries):
        try:
            logger.info("Conectando ao MongoDB...")
            await connect_to_mongo()
            logger.info("MongoDB conectado.")
            break
        except Exception as e:
            logger.warning(f"Falha MongoDB (tentativa {i + 1}/{max_retries}): {e}")
            if i == max_retries - 1:
                raise e
            await asyncio.sleep(retry_delay)

    for i in range(max_retries):
        try:
            logger.info("Conectando ao RabbitMQ...")
            await rabbitmq_publisher.connect()
            logger.info("RabbitMQ conectado.")
            break
        except Exception as e:
            logger.warning(f"Falha RabbitMQ (tentativa {i + 1}/{max_retries}): {e}")
            if i == max_retries - 1:
                raise e
            await asyncio.sleep(retry_delay)

    for i in range(max_retries):
        try:
            logger.info("Conectando ao Kafka...")
            await kafka_publisher.connect()
            logger.info("Kafka conectado.")
            break
        except Exception as e:
            logger.warning(f"Falha Kafka (tentativa {i + 1}/{max_retries}): {e}")
            if i == max_retries - 1:
                raise e
            await asyncio.sleep(retry_delay)


@asynccontextmanager
async def lifespan(app: FastAPI):
    await connect_services_with_retry()
    yield
    logger.info("Encerrando conexoes...")
    await close_mongo_connection()
    await rabbitmq_publisher.close()
    await kafka_publisher.close()
    logger.info("Conexoes encerradas.")


app = FastAPI(
    title="API de Gerenciamento de Pedidos",
    description="API assíncrona orientada a eventos para cadastro e consulta de pedidos, com MongoDB, RabbitMQ e Kafka.",
    version="1.1.0",
    lifespan=lifespan,
)


@app.get("/health", status_code=status.HTTP_200_OK)
async def health_check():
    return {"status": "ok"}


@app.post("/pedidos", response_model=Order, status_code=status.HTTP_201_CREATED)
async def criar_pedido(order_in: OrderCreate):
    try:
        return await order_service.create_order(order_in)
    except Exception:
        logger.exception("Erro ao cadastrar pedido")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Erro interno ao processar pedido.",
        )


@app.get("/pedidos", response_model=List[Order])
async def listar_pedidos(
    skip: int = Query(default=0, ge=0, description="Quantidade de registros a pular"),
    limit: int = Query(default=20, ge=1, le=100, description="Limite máximo de registros retornados"),
):
    try:
        return await order_service.list_orders(skip=skip, limit=limit)
    except Exception:
        logger.exception("Erro ao listar pedidos")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Erro interno ao listar pedidos.",
        )
