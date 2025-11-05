# Webhook Event Processing Service

This service ingests webhooks from multiple systems, validates authenticity via HMAC, persists raw events, transforms them per client rules, and delivers to configured destinations with retries and visibility.

## Run locally

1. Start infra (Postgres + Redis):

```powershell
docker compose up -d
```

2. Install and start services (in separate terminals):

```powershell
npm install
npm run dev:ingest
```

```powershell
npm run dev:processor
```

```powershell
npm run dev:delivery
```

## Environment

Set in `.env` (already included):

- POSTGRES*\* and REDIS*\*
- CLIENT_SECRETS_JSON: map of clientId -> HMAC shared secret
- ADMIN_API_KEY (optional): required value for `X-Admin-Key` header on admin routes

## Endpoints

- POST `/webhooks/:clientId/:sourceSystem`

  - Headers: `Content-Type: application/json`, `X-Webhook-Signature: sha256=<hmac>`
  - Body: JSON (signed over exact bytes)
  - Response: `202 { status: 'queued', eventId }` or `401` on bad signature
  - Idempotency: duplicates within 5 minutes return `202` with the first eventId

- GET `/admin/clients/:clientId/events`

  - Optional header `X-Admin-Key: <ADMIN_API_KEY>` if configured
  - Returns last 100 events with delivery summaries

- GET `/health`
  - Returns `{ status: 'ok' }` if Postgres and Redis are reachable

## Postman collection

Import both files from the `postman/` folder:

- `postman/WebhookEventProcessingService.postman_collection.json`
- `postman/WebhookService-Local.postman_environment.json`

Then:

1) Select the environment "Webhook Service - Local" in Postman.
2) Set environment variables:
  - clientA-Secret: copy the client-a secret from your `.env` CLIENT_SECRETS_JSON
  - clientB-Secret: copy the client-b secret from your `.env` CLIENT_SECRETS_JSON
  - adminApiKey: set only if you configured ADMIN_API_KEY in `.env`
3) Open "Valid Webhook Client A" and hit Send. The pre-request script computes `X-Webhook-Signature` over the exact JSON body, so it should return 202.
4) Try "Duplicate Webhook" right after the valid one; it should return 202 with a duplicate message.
5) Open "Valid Webhook Client B" and hit Send. The pre-request script computes `X-Webhook-Signature` over the exact JSON body, so it should return 202.
6) Try "Invalid Signature (401)" to see authentication failure.
7) Use "Admin: List Events" to view the last 100 events and their delivery status. If ADMIN_API_KEY is set, the request will include `X-Admin-Key` automatically.

## Architecture

- Ingestion service (Fastify): validate HMAC, persist raw event, enqueue processing job
- Processing worker: transform per-client config, save `transformed_payload`, enqueue delivery jobs
- Delivery worker: send to HTTP and/or Postgres; 5 retries with exponential backoff; logs attempts in `deliveries`
- Postgres: `events` and `deliveries` tables (plus per-client delivery table for Postgres destinations)
- Redis/BullMQ: durable queues with retries and backoff

## Architecture Desicions

1. Decoupled Architecture

The service is split into three parts:

1) A public-facing Ingestion Service.
2) A background Processing Worker.
3) A background Delivery Worker.

BullMQ connects these components.
In this way, we distribute the services, allowing our /webhook endpoint to handle a high volume of requests. This also makes our service independent from the delivery; if the client endpoint is down, we are not affected by it. Finally, we can scale it more easily and run more instances, depending on the problem, if needed.

2. Queueing Technology

Use BullMQ on top of Redis instead of a plain Redis.
We were required to have a production-ready service, and BullMQ provides out-of-the-box features that are crucial, such as the built-in exponential backoff or job persistence. Also, using BullBoard is going to let us monitor the website.

3. Immediate Persistence of Raw Events

The Ingestion Service writes the raw, untransformed event to the PostgreSQL events table before queueing and returning 202.
If something is wrong with the transformation rules, we will be able to fix it using the raw events. Also, saving it immediately allows the /admin endpoint to show events as soon as they are received.

4. Flexible, Code-Based Transformations

Client-specific transformation rules are defined as JavaScript functions, not as a complex JSON.
Using JavaScript will be more powerful and flexible; it can transform it to anything from a simple mapping to using conditional statements, too. In addition, for developers, it is easier to write JavaScript rather than complex JSON.

5. Idempotency Handling

Implement idempotency at the ingestion layer by checking for duplicate payloads received within a short time window.
Other systems may send multiple requests due to their own systems. This will prevent creating duplicates and processing the duplicates further on our flow. 


## Observability ideas

- Add  metrics for ingress rate, queue depths, processing/delivery durations
- BullBoard UI to inspect queues and failed jobs
