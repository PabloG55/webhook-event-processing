require('dotenv').config();

const { Pool } = require('pg');
const IORedis = require('ioredis');
const { Worker, Queue } = require('bullmq');
const { getClientConfig } = require('../config/clients');

// Connections
const pgConnectionUrl = `postgresql://${process.env.POSTGRES_USER}:${process.env.POSTGRES_PASSWORD}@${process.env.POSTGRES_HOST}:${process.env.POSTGRES_PORT}/${process.env.POSTGRES_DB}`;
const pgPool = new Pool({ connectionString: pgConnectionUrl });

const redisConnection = new IORedis({
  host: process.env.REDIS_HOST,
  port: Number(process.env.REDIS_PORT || 6379),
  maxRetriesPerRequest: null,
});

// Queue that this worker consumes from
const PROCESSING_QUEUE_NAME = 'event-processing';

// Deliveries Queue
const DELIVERY_QUEUE_NAME = 'event-delivery';
const deliveryQueue = new Queue(DELIVERY_QUEUE_NAME, {
  connection: redisConnection,
  defaultJobOptions: {
    attempts: 5,
    backoff: { type: 'exponential', delay: 1000 }, // 1s, 2s, 4s, 8s, 16s
    removeOnComplete: 1000,
    removeOnFail: 1000,
  },
});

async function withClient(fn) {
  const client = await pgPool.connect();
  try {
    return await fn(client);
  } finally {
    client.release();
  }
}

async function markStatus(eventId, status, extra = {}) {
  const { transformed_payload, processing_error } = extra;
  const fields = ['status'];
  const values = [status];
  if (typeof transformed_payload !== 'undefined') {
    fields.push('transformed_payload');
    values.push(JSON.stringify(transformed_payload));
  }
  if (typeof processing_error !== 'undefined') {
    fields.push('processing_error');
    values.push(processing_error);
  }
  const setClause = fields
    .map(
      (f, i) =>
        `${f} = $${i + 1}${f === 'transformed_payload' ? '::jsonb' : ''}`,
    )
    .join(', ');
  const params = [...values, eventId];
  const sql = `UPDATE events SET ${setClause} WHERE event_id = $${params.length}`;
  await pgPool.query(sql, params);
}

// Worker 
const worker = new Worker(
  PROCESSING_QUEUE_NAME,
  async (job) => {
    const { eventId } = job.data || {};
    if (!eventId) {
      throw new Error('Missing eventId in job data');
    }

    // Mark as processing
    await markStatus(eventId, 'processing');

    // Load event
    const { rows } = await pgPool.query(
      'SELECT client_id, raw_payload FROM events WHERE event_id = $1',
      [eventId],
    );
    if (rows.length === 0) {
      // Nothing to do; mark failed for visibility
      await markStatus(eventId, 'failed_transform', {
        processing_error: 'Event not found',
      });
      throw new Error(`Event ${eventId} not found`);
    }

    const clientId = rows[0].client_id;
    let rawPayload = rows[0].raw_payload;
    if (typeof rawPayload === 'string') {
      try {
        rawPayload = JSON.parse(rawPayload);
      } catch (_) {}
    }

    // Load client configuration
    const cfg = getClientConfig(clientId);
    if (!cfg || typeof cfg.transform !== 'function') {
      await markStatus(eventId, 'failed_transform', {
        processing_error: 'Missing client config/transform',
      });
      throw new Error(
        `Missing client config or transform for client ${clientId}`,
      );
    }

    // Execute transformation
    let transformed;
    try {
      transformed = cfg.transform(rawPayload);
    } catch (e) {
      await markStatus(eventId, 'failed_transform', {
        processing_error: `Transform error: ${e.message}`,
      });
      throw e;
    }

    // Save transformed payload and mark as processed
    await markStatus(eventId, 'processed', {
      transformed_payload: transformed,
    });

    // Enqueue delivery jobs for each destination
    const destinations = Array.isArray(cfg.destinations)
      ? cfg.destinations
      : [];
    for (const destination of destinations) {
      await deliveryQueue.add('send-event', { eventId, destination });
    }

    return { eventId, enqueuedDeliveries: destinations.length };
  },
  {
    connection: redisConnection,
    // No retries for transform
    concurrency: 5,
  },
);

worker.on('ready', () => console.log('Processing worker ready'));
worker.on('completed', (job, result) =>
  console.log(`Processed event ${job.data.eventId}`, result),
);
worker.on('failed', (job, err) =>
  console.error(
    `Processing failed for event ${job?.data?.eventId}:`,
    err.message,
  ),
);

// Shutdown
const shutdown = async () => {
  try {
    await worker.close();
    await deliveryQueue.close();
    await redisConnection.quit();
    await pgPool.end();
  } catch (e) {
    // ignore
  } finally {
    process.exit(0);
  }
};

process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);

console.log('Processing worker starting...');
