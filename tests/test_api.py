import pytest
from unittest.mock import AsyncMock, MagicMock, patch
from httpx import ASGITransport, AsyncClient


class AsyncCursorMock:
    def __init__(self, items):
        self._items = list(items)
        self.skip_called_with = None
        self.limit_called_with = None

    def skip(self, value: int):
        self.skip_called_with = value
        self._items = self._items[value:]
        return self

    def limit(self, value: int):
        self.limit_called_with = value
        self._items = self._items[:value]
        return self

    def __aiter__(self):
        self._iter = iter(self._items)
        return self

    async def __anext__(self):
        try:
            return next(self._iter)
        except StopIteration:
            raise StopAsyncIteration


@pytest.fixture(autouse=True)
def mock_external_services():
    with patch("app.main.connect_services_with_retry", AsyncMock()),          patch("app.main.close_mongo_connection", AsyncMock()),          patch("app.services.order_service.rabbitmq_publisher", AsyncMock()) as mock_rmq,          patch("app.services.order_service.kafka_publisher", AsyncMock()) as mock_kafka,          patch("app.repositories.order_repository.get_collection") as mock_get_coll:

        mock_collection = AsyncMock()
        mock_get_coll.return_value = mock_collection

        yield {
            "rabbitmq": mock_rmq,
            "kafka": mock_kafka,
            "collection": mock_collection,
        }


@pytest.mark.asyncio
async def test_health_check():
    from app.main import app

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        response = await ac.get("/health")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


@pytest.mark.asyncio
async def test_criar_pedido(mock_external_services):
    from app.main import app

    mock_coll = mock_external_services["collection"]
    mock_coll.insert_one = AsyncMock()

    payload = {
        "client_name": "Maria Silva",
        "product_name": "Celular",
        "quantity": 1,
    }

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        response = await ac.post("/pedidos", json=payload)

    assert response.status_code == 201
    data = response.json()
    assert data["client_name"] == "Maria Silva"
    assert data["product_name"] == "Celular"
    assert data["quantity"] == 1
    assert data["status"] == "PENDENTE"
    assert "id" in data

    mock_coll.insert_one.assert_called_once()
    mock_external_services["rabbitmq"].publish_order_created.assert_called_once_with(
        order_id=data["id"],
        client_name=data["client_name"],
        product_name=data["product_name"],
    )
    mock_external_services["kafka"].publish_order_event.assert_called_once_with("pedido_criado", data)


@pytest.mark.asyncio
async def test_criar_pedido_payload_invalido():
    from app.main import app

    payload = {
        "client_name": "",
        "product_name": "Celular",
        "quantity": 0,
    }

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        response = await ac.post("/pedidos", json=payload)

    assert response.status_code == 422


@pytest.mark.asyncio
async def test_criar_pedido_erro_interno_nao_vaza_detalhes(mock_external_services):
    from app.main import app

    mock_coll = mock_external_services["collection"]
    mock_coll.insert_one = AsyncMock(side_effect=RuntimeError("mongodb://secret-internal-host"))

    payload = {
        "client_name": "Maria Silva",
        "product_name": "Celular",
        "quantity": 1,
    }

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        response = await ac.post("/pedidos", json=payload)

    assert response.status_code == 500
    assert response.json()["detail"] == "Erro interno ao processar pedido."
    assert "secret-internal-host" not in response.text


@pytest.mark.asyncio
async def test_listar_pedidos_com_paginacao(mock_external_services):
    from app.main import app

    mock_docs = [
        {"_id": "order-1", "client_name": "Maria", "product_name": "Celular", "quantity": 1, "status": "PENDENTE"},
        {"_id": "order-2", "client_name": "João", "product_name": "Teclado", "quantity": 2, "status": "PENDENTE"},
        {"_id": "order-3", "client_name": "Ana", "product_name": "Mouse", "quantity": 1, "status": "PROCESSANDO"},
    ]

    cursor = AsyncCursorMock(mock_docs)
    mock_coll = mock_external_services["collection"]
    mock_coll.find = MagicMock(return_value=cursor)

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        response = await ac.get("/pedidos?skip=1&limit=1")

    assert response.status_code == 200
    data = response.json()
    assert len(data) == 1
    assert data[0]["id"] == "order-2"
    assert cursor.skip_called_with == 1
    assert cursor.limit_called_with == 1
