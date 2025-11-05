require('dotenv').config();

const Fastify = require('fastify');
const { Pool } = require('pg');
const IORedis = require('ioredis');
const { Queue } = require('bullmq');
const crypto = require('crypto');
const { v4: uuidv4 } = require('uuid');
const { getSecretForClient } = require('../config/clients');

const pgConnectionUrl = `postgresql://${process.env.POSTGRES_USER}:${process.env.POSTGRES_PASSWORD}@${process.env.POSTGRES_HOST}:${process.env.POSTGRES_PORT}/${process.env.POSTGRES_DB}`;

// Postgress Connection
const pgPool = new Pool({
  connectionString: pgConnectionUrl,
});

// Redis Connection
const redisConnection = new IORedis({
  host: process.env.REDIS_HOST,
  port: process.env.REDIS_PORT,
  maxRetriesPerRequest: null,
});

// Queue
const eventProcessingQueue = new Queue('event-processing', {
  connection: redisConnection,
});

// Server
const fastify = Fastify({
  logger: true,
});

// Custom Content Type Parser for Raw Body 
// This parser intercepts 'application/json' requests and reads the body as a Buffer.
// The HMAC validation NEEDS the raw Buffer/string, not the parsed JSON object.
fastify.addContentTypeParser(
  'application/json',
  { parseAs: 'buffer' },
  (req, body, done) => {
    try {
      const jsonBody = JSON.parse(body.toString());
      done(null, { rawBody: body, jsonBody: jsonBody });
    } catch (err) {
      done(null, { rawBody: body, jsonBody: null, parseError: err });
    }
  },
);

// HMAC Validation Pre-Handler
const hmacValidationPreHandler = async (request, reply) => {
  const { clientId } = request.params;
  const { rawBody, jsonBody, parseError } = request.body;

  if (!rawBody || parseError) {
    request.log.warn(
      `Webhook from client ${clientId} failed: Invalid JSON format.`,
    );
    return reply.code(400).send({ error: 'Bad Request: Invalid JSON body' });
  }

  const secret = getSecretForClient(clientId);
  const signature = request.headers['x-webhook-signature'];

  if (!secret) {
    request.log.warn(`Webhook from unknown client: ${clientId}`);
    return reply.code(401).send({ error: 'Unauthorized: Unknown Client' });
  }

  if (!signature) {
    return reply.code(401).send({
      error: 'Unauthorized: Missing X-Webhook-Signature header',
    });
  }

  // Compute the expected signature
  const hmac = crypto.createHmac('sha256', secret);
  hmac.update(rawBody);
  const expectedSignature = `sha256=${hmac.digest('hex')}`;

  // Compare signatures securely
  const sigBuf = Buffer.from(String(signature), 'utf8');
  const expBuf = Buffer.from(expectedSignature, 'utf8');
  if (sigBuf.length !== expBuf.length) {
    request.log.warn(`Invalid HMAC signature length for client: ${clientId}`);
    return reply.code(401).send({ error: 'Unauthorized: Invalid Signature' });
  }
  const isValid = crypto.timingSafeEqual(sigBuf, expBuf);

  if (!isValid) {
    request.log.warn(`Invalid HMAC signature for client: ${clientId}`);
    return reply.code(401).send({ error: 'Unauthorized: Invalid Signature' });
  }

  // Replace the request.body with the validated and parsed JSON object for the main handler
  request.body = jsonBody;
  request.rawBodyBuffer = rawBody; // Store the buffer for idempotency hash

  // Signature is valid, continue to the route handler
};

// Core Webhook Route
fastify.post(
  '/webhooks/:clientId/:sourceSystem',
  { preHandler: hmacValidationPreHandler },
  async (request, reply) => {
    const { clientId, sourceSystem } = request.params;
    const rawPayload = request.body; // This is now the parsed JSON object
    const rawBodyBuffer = request.rawBodyBuffer; // This is the raw Buffer
    const eventId = uuidv4();

    // Idempotency Logic
    const xEventId = request.headers['x-event-id'];
    let payloadHash = null;

    // If sender provides a unique event id, use it to derive a stable hash; otherwise hash the raw payload
    const idempotencyBasis = xEventId
      ? `${clientId}|${xEventId}`
      : rawBodyBuffer;
    payloadHash = crypto
      .createHash('sha256')
      .update(idempotencyBasis)
      .digest('hex');

    // Check for a recent duplicate event (within the last 5 minutes)
    const idempotencyCheckQuery = `
      SELECT event_id FROM events 
      WHERE client_id = $1 AND payload_hash = $2 AND received_at > NOW() - INTERVAL '5 minutes'
    `;
    const checkResult = await pgPool.query(idempotencyCheckQuery, [
      clientId,
      payloadHash,
    ]);

    if (checkResult.rowCount > 0) {
      request.log.warn(
        `Idempotent event blocked for client ${clientId}. EventId: ${checkResult.rows[0].event_id}`,
      );
      // Return 202 Accepted, but do not process again
      return reply.code(202).send({
        status: 'accepted',
        message:
          'Event is a recent duplicate and was already queued/processed.',
        eventId: checkResult.rows[0].event_id,
      });
    }

    // Persistence (Insert into events table)
    const insertQuery = `
      INSERT INTO events (event_id, client_id, source_system, status, raw_payload, payload_hash) 
      VALUES ($1, $2, $3, $4, $5::jsonb, $6)
    `;
    try {
      await pgPool.query(insertQuery, [
        eventId,
        clientId,
        sourceSystem,
        'received', // Initial status
        JSON.stringify(rawPayload), // Stored as JSONB
        payloadHash, // Null if X-Event-ID was used, otherwise the computed hash
      ]);
    } catch (error) {
      request.log.error('Database insertion failed:', error);
      return reply.code(500).send({
        error: 'Internal Server Error: Failed to persist event',
      });
    }

    // Queuing the Job for Processing
    try {
      await eventProcessingQueue.add('process-event', { eventId });
      request.log.info(`Event ${eventId} queued for processing.`);
    } catch (error) {
      request.log.error('Queue insertion failed:', error);
      return reply.code(500).send({
        error: 'Internal Server Error: Failed to enqueue job',
      });
    }

    // Final Response
    return reply.code(202).send({ status: 'queued', eventId });
  },
);

// Define a Test Route
fastify.get('/', async (request, reply) => {
  return { hello: 'world' };
});

// Admin: list last 100 events for a client
fastify.get('/admin/clients/:clientId/events', async (request, reply) => {
  const { clientId } = request.params;
  const limit = 100;

  // Optional API key auth for admin endpoints
  const requiredKey = process.env.ADMIN_API_KEY;
  if (requiredKey) {
    const provided = request.headers['x-admin-key'];
    if (!provided || provided !== requiredKey) {
      return reply.code(401).send({ error: 'Unauthorized' });
    }
  }

  const sql = `
    SELECT 
      e.event_id,
      e.client_id,
      e.source_system,
      e.status,
      e.received_at,
      e.raw_payload,
      e.transformed_payload,
      COALESCE(
        json_agg(
          json_build_object(
            'delivery_id', d.delivery_id,
            'type', d.destination_type,
            'target', d.destination_target,
            'status', d.status,
            'attempts', d.attempts,
            'last_attempt_at', d.last_attempt_at,
            'error', d.error_message
          )
          ORDER BY d.delivery_id
        ) FILTER (WHERE d.delivery_id IS NOT NULL), '[]'
      ) AS deliveries
    FROM events e
    LEFT JOIN deliveries d ON d.event_id = e.event_id
    WHERE e.client_id = $1
    GROUP BY e.event_id
    ORDER BY e.received_at DESC
    LIMIT $2
  `;

  try {
    const { rows } = await pgPool.query(sql, [clientId, limit]);
    return reply.send({ clientId, count: rows.length, events: rows });
  } catch (err) {
    request.log.error({ err }, 'Admin query failed');
    return reply.code(500).send({ error: 'Internal Server Error' });
  }
});

// Health endpoint
fastify.get('/health', async (request, reply) => {
  try {
    await redisConnection.ping();
    await pgPool.query('SELECT 1');
    return reply.send({ status: 'ok' });
  } catch (err) {
    request.log.error({ err }, 'Health check failed');
    return reply.code(500).send({ status: 'degraded' });
  }
});

// Start the Server
const start = async () => {
  try {
    // Check Postgres connection
    const dbClient = await pgPool.connect();
    fastify.log.info('Database connected');
    dbClient.release(); // Release the client back to the pool

    // Check Redis connection
    await redisConnection.ping();
    fastify.log.info('Redis connected');

    // Start listening for web requests
    const port = process.env.PORT || 3000;
    await fastify.listen({ port: port, host: '0.0.0.0' });
    fastify.log.info(`Server listening on port ${port}`);
  } catch (err) {
    fastify.log.error(err);
    process.exit(1);
  }
};

start();
