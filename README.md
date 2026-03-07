# Kafka UI

A lightweight web UI for managing and inspecting an Apache Kafka cluster.

- Frontend: React + TypeScript
- Backend: Node.js + Express + KafkaJS
- Transport: REST APIs

## Screenshots

### Cluster and Topics View
![Cluster and Topics](./image.png)

### Topic Details
![Topic Details](./imaged.png)

### Message Browser
![Message Browser](./dd.png)

### Consumer Groups
![Consumer Groups](./dddddd.png)

## Features

- Cluster overview with broker/topic/partition counts
- Topic list with search/filter
- Topic creation from UI
- Topic deletion from UI
- Topic details (partitions, leader, replicas, ISR, offsets)
- Message browser (latest/earliest/custom offset + pagination)
- Message deletion via tombstone (for compacted topics)
- JSON pretty view for message payloads
- Produce message (optional key and partition)
- Consumer groups with members, committed offsets, and lag

## Project Structure

```text
kafka-ui/
  backend/
    server.js
  public/
  src/
    App.tsx
    App.css
    api.ts
    types.ts
    index.tsx
    index.css
  .env.example
  package.json
  tsconfig.json
```

## Prerequisites

- Node.js 18+ (Node.js 20+ recommended)
- npm 9+
- Running Kafka cluster

## Environment Variables

Copy `.env.example` to `.env` and update values:

```dotenv
KAFKA_BROKERS=localhost:9092
KAFKA_CLIENT_ID=kafka-ui-dev
PORT=4000
REACT_APP_API_BASE_URL=/api
```

- `KAFKA_BROKERS`: comma-separated broker list
- `KAFKA_CLIENT_ID`: KafkaJS client identifier
- `PORT`: backend HTTP port
- `REACT_APP_API_BASE_URL`: frontend API base URL
  - local dev can use `http://localhost:4000`
  - production behind reverse proxy can use `/api`

## Run Locally

Install dependencies:

```bash
npm install
```

Run frontend + backend together:

```bash
npm start
```

- Frontend: `http://localhost:3000`
- Backend: `http://localhost:4000`

Build frontend:

```bash
npm run build
```

## REST API

### Health and Cluster

- `GET /health`
- `GET /brokers`

### Topics

- `GET /topics`
- `POST /topics`
- `DELETE /topics/:name`
- `GET /topics/:name`
- `GET /topics/:name/messages?partition=0&from=latest|earliest|offset&offset=123&limit=50`
- `POST /topics/:name/tombstone`

Create topic request body:

```json
{
  "name": "orders.v1",
  "numPartitions": 3,
  "replicationFactor": 1
}
```

### Produce

- `POST /produce`

Produce request body:

```json
{
  "topic": "orders.v1",
  "key": "order-42",
  "partition": 0,
  "value": {
    "status": "PAID",
    "total": 133.7
  }
}
```

### Consumer Groups

- `GET /consumer-groups`

## Deployment Notes

- `react-scripts` proxy works only in development (`npm start`).
- For production, configure reverse proxy so `/api/*` routes to backend (e.g. `http://localhost:4000`).
- Ensure Kafka broker `advertised.listeners` is reachable from this server.

## Troubleshooting

- `EADDRINUSE: 4000`: another process is using backend port
- Frontend `404` for `/brokers` or `/topics`: missing production reverse proxy/API base URL config
- Kafka connects to `localhost` unexpectedly: broker `advertised.listeners` is misconfigured

## Security

- Authentication/authorization is not implemented yet.
- Do not expose this directly to public internet without auth and network controls.

## Contributing

1. Fork the repository
2. Create a feature branch
3. Commit with clear messages
4. Open a pull request

## License

Add a `LICENSE` file before publishing (for example MIT or Apache-2.0).
