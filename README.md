# CQRS and Event-Driven Analytics System

This is a portfolio-quality implementation of a high-performance e-commerce analytics system built with Node.js, Express, PostgreSQL, RabbitMQ, and Docker. 

## Architecture

The system implements the **Command Query Responsibility Segregation (CQRS)** pattern combined with an **Event-Driven Architecture (EDA)**.
- **Command Service**: Handles all write operations (`/api/products`, `/api/orders`). Utilizes the **Transactional Outbox Pattern** to ensure reliable event publishing alongside business data writes.
- **Message Broker**: RabbitMQ facilitates asynchronous, decoupled communication (`order-events` via `ecommerce_events` exchange).
- **Consumer Service**: Listens for events from RabbitMQ, strictly implements idempotency, and asynchronously updates materialized views.
- **Query Service**: Handles all read operations, querying fast, pre-aggregated, denormalized materialized views (`product_sales_view`, `category_metrics_view`, `customer_ltv_view`, `hourly_sales_view`).

## Setup and Running

1. **Requirements**: Docker and Docker Compose installed on your system.
2. **Setup**: The environment is strictly containerized. Note the `.env.example` mapping properties. No additional configuration is required beyond standard Docker setup.
3. **Execution**:
   ```bash
   docker-compose up --build
   ```
   This will boot the primary database (5432), read database (5433), RabbitMQ (5672, 15672 UI), command-service (8080), query-service (8081), and consumer-service.

## Endpoints

**Command Service** (Port 8080)
- `POST /api/products`: Create a product
- `POST /api/orders`: Create an order

**Query Service** (Port 8081)
- `GET /api/analytics/products/:productId/sales`: Product sales aggregations
- `GET /api/analytics/categories/:category/revenue`: Category revenue aggregations
- `GET /api/analytics/customers/:customerId/lifetime-value`: Customer LTV metrics
- `GET /api/analytics/sync-status`: Tracks eventual consistency lag

## Project Structure
- `docker-compose.yml`: Main deployment file.
- `command-service/`: Microservice for commands.
- `query-service/`: Microservice for queries.
- `consumer-service/`: Microservice for event consumption.
- `db-init/`: PosgreSQL database initial schema definitions. 