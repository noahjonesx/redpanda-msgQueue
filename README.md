# Redpanda App

A minimal app to learn [Redpanda](https://redpanda.com/) using the Kafka API. Redpanda is Kafka API–compatible, so we use [KafkaJS](https://kafka.js.org/) to produce and consume messages.

## What’s in this repo

- **Docker Compose** – single Redpanda broker + Redpanda Console (UI).
- **Producer** – sends a few messages to a topic.
- **Consumer** – reads messages from the topic (run and leave it open to see new messages).

## Prerequisites

- [Node.js](https://nodejs.org/) (v18+)
- [Docker](https://www.docker.com/) and Docker Compose

## 1. Start Redpanda

From this directory:

```bash
docker compose up -d
```

- **Kafka API:** `localhost:19092`
- **Redpanda Console:** http://localhost:8080 (topics, messages, cluster info)

Wait ~10 seconds for the broker to be ready, then continue.

## 2. Install and run the app

```bash
npm install
```

**Produce some messages:**

```bash
npm run produce
```

**Consume messages** (run in another terminal; leave it running to see new messages):

```bash
npm run consume
```

You should see the messages in the consumer terminal and in Redpanda Console under **Topics** → **greetings** → **Messages**.

**Local dashboard (Aspire-style):** Lists topics and shows live messages in the browser.

```bash
npm run dashboard
```

Then open **http://localhost:3000**. Use the sidebar to switch topics; messages refresh every few seconds.

## 3. Optional: use a different Redpanda/Kafka

Set env vars before running the app:

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_BROKERS` | `localhost:19092` | Comma-separated broker list |
| `KAFKA_TOPIC` | `greetings` | Topic name |
| `KAFKA_SASL_USERNAME` | (none) | SASL username (enables auth) |
| `KAFKA_SASL_PASSWORD` | (none) | SASL password |
| `KAFKA_SASL_MECHANISM` | `plain` | e.g. `scram-sha-256` for Redpanda quickstart |

Example with SASL (e.g. Redpanda quickstart with `superuser`):

```bash
set KAFKA_SASL_USERNAME=superuser
set KAFKA_SASL_PASSWORD=secretpassword
set KAFKA_SASL_MECHANISM=scram-sha-256
npm run produce
```

(PowerShell: `$env:KAFKA_SASL_USERNAME="superuser"`; macOS/Linux: `export KAFKA_SASL_USERNAME=superuser`.)

## Cleanup

Stop and remove containers and data:

```bash
docker compose down -v
```

## Learn more

- [Redpanda docs](https://docs.redpanda.com/)
- [Redpanda quickstart](https://docs.redpanda.com/current/get-started/quick-start/)
- [KafkaJS](https://kafka.js.org/)
