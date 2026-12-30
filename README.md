# API de Gerenciamento de Pedidos (Event-Driven)

![CI](https://github.com/yagojardimm/fastapi-order-management/actions/workflows/ci.yml/badge.svg)

API REST assíncrona desenvolvida em **FastAPI** com arquitetura orientada a eventos, persistência não-bloqueante em **MongoDB (Motor)** e publicação assíncrona de eventos no **RabbitMQ** e **Apache Kafka**.

---

## Arquitetura

```mermaid
flowchart LR
    Client["Cliente HTTP"] --> API["FastAPI (Routers)"]
    API --> Service["OrderService"]
    Service --> Repo["OrderRepository"]
    Repo --> Mongo[("MongoDB (Motor)")]
    Service --> Rabbit["RabbitMQ (aio-pika)"]
    Service --> Kafka["Apache Kafka (aiokafka)"]
```

---

## Tecnologias Utilizadas
- **Python 3.11+** & **FastAPI** (OpenAPI / Swagger automático)
- **Pydantic v2** & **Pydantic Settings** para validação e configuração via variáveis de ambiente
- **MongoDB** com driver assíncrono **Motor**
- **RabbitMQ** (`aio-pika`) e **Apache Kafka** (`aiokafka`)
- **Pytest** & **Pytest-Asyncio** com mocks isolados das camadas externas
- **Docker Compose** & **GitHub Actions (CI)**

---

## Estrutura do Projeto

```text
fastapi-order-management/
├── app/
│   ├── repositories/
│   │   └── order_repository.py   # Persistência e paginação no MongoDB
│   ├── services/
│   │   └── order_service.py      # Regras de negócio e publicação de eventos
│   ├── config.py                 # Variáveis de ambiente (Pydantic Settings)
│   ├── database.py               # Ciclo de vida da conexão com MongoDB
│   ├── kafka_publisher.py        # Produtor assíncrono Kafka
│   ├── queue_publisher.py        # Publicador RabbitMQ
│   ├── models.py                 # Schemas Pydantic v2
│   └── main.py                   # Rotas HTTP, lifespan e tratamento de erros
├── tests/
│   └── test_api.py               # Testes automatizados com mocks
├── .github/workflows/ci.yml      # Pipeline de CI
├── .env.example                  # Exemplo de variáveis de ambiente
├── docker-compose.yml
└── Dockerfile
```

---

## Endpoints Principais

| Método | Rota | Descrição |
| :--- | :--- | :--- |
| `GET` | `/health` | Healthcheck da aplicação |
| `POST` | `/pedidos` | Cria um pedido no MongoDB e publica eventos no RabbitMQ e Kafka |
| `GET` | `/pedidos?skip=0&limit=20` | Lista pedidos com paginação |

---

## Como Executar

### 1. Clonar e configurar variáveis de ambiente
```bash
git clone https://github.com/yagojardimm/fastapi-order-management.git
cd fastapi-order-management
cp .env.example .env
```

### 2. Subir a infraestrutura completa via Docker Compose
```bash
docker compose up --build
```

### 3. Acessar a documentação interativa (Swagger UI)
- API / Swagger: `http://localhost:8000/docs`
- RabbitMQ Management: `http://localhost:15672` (`guest` / `guest`)

---

## Testes Automatizados

Os testes utilizam mocks para MongoDB, RabbitMQ e Kafka, permitindo validação rápida das regras de negócio sem necessidade de subir contêineres:

```bash
python -m venv .venv
# Linux/macOS: source .venv/bin/activate
# Windows: .venv\Scripts\activate

pip install -r requirements-dev.txt
pytest -v
```

---
Desenvolvido por **Yago Jardim**
