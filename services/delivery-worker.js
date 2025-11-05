// delivery-worker.js
require('dotenv').config();

const { Pool } = require('pg');
const IORedis = require('ioredis');
const { Worker } = require('bullmq');
const axios = require('axios');

// Connections
const pgConnectionUrl = `postgresql://${process.env.POSTGRES_USER}:${process.env.POSTGRES_PASSWORD}@${process.env.POSTGRES_HOST}:${process.env.POSTGRES_PORT}/${process.env.POSTGRES_DB}`;
const pgPool = new Pool({ connectionString: pgConnectionUrl });

const redisConnection = new IORedis({
  host: process.env.REDIS_HOST,
  port: Number(process.env.REDIS_PORT || 6379),
  maxRetriesPerRequest: null,
});

const DELIVERY_QUEUE_NAME = 'event-delivery';

async function getTransformedPayload(eventId) {
  const { rows } = await pgPool.query(
    'SELECT transformed_payload FROM events WHERE event_id = $1',
    [eventId],
  );
  if (rows.length === 0) throw new Error(`Event ${eventId} not found`);
  const payload = rows[0].transformed_payload;
  if (!payload) throw new Error(`Event ${eventId} has no transformed payload`);
  return typeof payload === 'string' ? JSON.parse(payload) : payload;
}

function sanitizeIdentifier(name) {
  // allow only letters, numbers, and underscores to avoid SQL injection in table names
  return String(name).replace(/[^a-zA-Z0-9_]/g, '_');
}

async function ensureClientTable(tableName) {
  const tbl = sanitizeIdentifier(tableName);
  const sql = `
    CREATE TABLE IF NOT EXISTS ${tbl} (
      id SERIAL PRIMARY KEY,
      event_id UUID REFERENCES events(event_id) ON DELETE CASCADE,
      payload JSONB NOT NULL,
      created_at TIMESTAMPTZ DEFAULT NOW()
    )`;
  await pgPool.query(sql);
  return tbl;
}

async function getOrCreateDeliveryRow(client, eventId, type, target) {
  const sel = await client.query(
    'SELECT delivery_id, attempts, status FROM deliveries WHERE event_id=$1 AND destination_type=$2 AND destination_target=$3 ORDER BY delivery_id DESC LIMIT 1',
    [eventId, type, target],
  );
  if (sel.rows.length > 0) return sel.rows[0].delivery_id;
  const ins = await client.query(
    'INSERT INTO deliveries (event_id, destination_type, destination_target, status, attempts) VALUES ($1,$2,$3,$4,$5) RETURNING delivery_id',
    [eventId, type, target, 'pending', 0],
  );
  return ins.rows[0].delivery_id;
}

async function updateDeliveryAttempt(client, deliveryId, fields) {
  const sets = [];
  const values = [];
  let idx = 1;
  for (const [k, v] of Object.entries(fields)) {
    sets.push(`${k} = $${idx++}`);
    values.push(v);
  }
  values.push(deliveryId);
  const sql = `UPDATE deliveries SET ${sets.join(
    ', ',
  )}, last_attempt_at = NOW() WHERE delivery_id = $${idx}`;
  await client.query(sql, values);
}

async function deliverHttp(eventId, destination, payload, job) {
  const client = await pgPool.connect();
  const target = destination.url;
  const deliveryId = await getOrCreateDeliveryRow(
    client,
    eventId,
    'http',
    target,
  );
  try {
    await updateDeliveryAttempt(client, deliveryId, {
      status: 'failed_retrying',
      attempts: job.attemptsMade + 1,
    });

    const res = await axios.post(target, payload, {
      headers: destination.headers || {},
      timeout: 5000,
      validateStatus: () => true,
    });
    if (res.status >= 200 && res.status < 300) {
      await updateDeliveryAttempt(client, deliveryId, { status: 'success' });
      return { ok: true, status: res.status };
    }
    const msg = `HTTP ${res.status}`;
    await updateDeliveryAttempt(client, deliveryId, {
      status: 'failed_retrying',
      error_message: msg,
    });
    throw new Error(`Delivery failed: ${msg}`);
  } finally {
    client.release();
  }
}

async function deliverPostgres(eventId, destination, payload, job) {
  const client = await pgPool.connect();
  const tableName = await ensureClientTable(
    destination.tableName || 'client_payloads',
  );
  const target = tableName;
  const deliveryId = await getOrCreateDeliveryRow(
    client,
    eventId,
    'postgres',
    target,
  );
  try {
    await updateDeliveryAttempt(client, deliveryId, {
      status: 'failed_retrying',
      attempts: job.attemptsMade + 1,
    });

    await client.query(
      `INSERT INTO ${tableName} (event_id, payload) VALUES ($1, $2::jsonb)`,
      [eventId, JSON.stringify(payload)],
    );
    await updateDeliveryAttempt(client, deliveryId, { status: 'success' });
    return { ok: true };
  } finally {
    client.release();
  }
}

// Worker
const worker = new Worker(
  DELIVERY_QUEUE_NAME,
  async (job) => {
    const { eventId, destination } = job.data || {};
    if (!eventId || !destination)
      throw new Error('Missing eventId or destination');

    const payload = await getTransformedPayload(eventId);
    switch (destination.type) {
      case 'http':
        return await deliverHttp(eventId, destination, payload, job);
      case 'postgres':
        return await deliverPostgres(eventId, destination, payload, job);
      default:
        throw new Error(`Unsupported destination type: ${destination.type}`);
    }
  },
  {
    connection: redisConnection,
    concurrency: 10,
  },
);

worker.on('ready', () => console.log('Delivery worker ready'));
worker.on('completed', (job, result) =>
  console.log(
    `Delivered for event ${job.data.eventId} -> ${job.data.destination.type}`,
    result,
  ),
);
worker.on('failed', async (job, err) => {
  console.error(
    `Delivery failed for event ${job?.data?.eventId}:`,
    err.message,
  );
  try {
    const { eventId, destination } = job.data || {};
    const client = await pgPool.connect();
    const type = destination?.type;
    const target =
      type === 'http'
        ? destination?.url
        : destination?.tableName || 'client_payloads';
    if (eventId && type && target) {
      const sel = await client.query(
        'SELECT delivery_id FROM deliveries WHERE event_id=$1 AND destination_type=$2 AND destination_target=$3 ORDER BY delivery_id DESC LIMIT 1',
        [eventId, type, target],
      );
      if (sel.rows.length > 0) {
        const deliveryId = sel.rows[0].delivery_id;
        const isFinal = job.attemptsMade >= (job.opts.attempts || 0);
        await updateDeliveryAttempt(client, deliveryId, {
          status: isFinal ? 'failed_permanent' : 'failed_retrying',
          error_message: err.message,
        });
      }
      client.release();
    }
  } catch (_) {
  }
});

// Shutdown
const shutdown = async () => {
  try {
    await worker.close();
    await redisConnection.quit();
    await pgPool.end();
  } catch (e) {
  }
  process.exit(0);
};

process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);

console.log('Delivery worker starting...');
