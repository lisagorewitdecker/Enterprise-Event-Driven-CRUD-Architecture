const assert = require('node:assert/strict');
const { randomBytes } = require('node:crypto');
const { createServer } = require('node:http');
const { readFile } = require('node:fs/promises');
const path = require('node:path');
const { after, before, describe, test } = require('node:test');
const { Kafka } = require('kafkajs');
const mysql = require('mysql2/promise');
const { createApp } = require('../../src/app');

const API_TOKEN = 'integration-test-token-with-at-least-thirty-two-characters';
const enabled = process.env.INTEGRATION_TESTS === '1';

function delay(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function waitFor(predicate, description, timeoutMs = 20000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const result = predicate();
    if (result) return result;
    await delay(100);
  }
  throw new Error(`Timed out waiting for ${description}`);
}

function waitForGroupJoin(consumer) {
  return new Promise((resolve, reject) => {
    let settled = false;
    const timer = setTimeout(() => {
      settled = true;
      reject(new Error('Timed out waiting for the Kafka consumer group to join'));
    }, 20000);
    const onJoin = () => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve();
    };
    consumer.on(consumer.events.GROUP_JOIN, onJoin);
  });
}

async function ensureTopics(admin) {
  const topics = [
    { topic: 'order-pipeline', numPartitions: 1, replicationFactor: 1 },
    { topic: 'order-pipeline-dlq', numPartitions: 1, replicationFactor: 1 },
  ];
  const existing = new Set(await admin.listTopics());
  const missing = topics.filter(({ topic }) => !existing.has(topic));
  if (missing.length > 0) await admin.createTopics({ waitForLeaders: true, topics: missing });
}

async function closeContext(context) {
  if (!context) return;
  if (context.server?.listening) {
    await new Promise((resolve) => context.server.close(resolve));
  }
  if (context.consumer) {
    await context.consumer.stop().catch(() => {});
    await context.consumer.disconnect().catch(() => {});
  }
  if (context.producer) await context.producer.disconnect().catch(() => {});
  if (context.admin) await context.admin.disconnect().catch(() => {});
  if (context.pool) await context.pool.end().catch(() => {});
  if (context.control && context.databaseCreated) {
    await context.control.query(`DROP DATABASE IF EXISTS \`${context.databaseName}\``).catch(() => {});
  }
  if (context.control) await context.control.end().catch(() => {});
}

async function createContext() {
  const databaseName = `it_server_${process.pid}_${Date.now()}`;
  const context = { databaseName, databaseCreated: false, receivedOrders: [] };
  const mysqlConfig = {
    host: process.env.MYSQL_HOST || '127.0.0.1',
    port: Number(process.env.MYSQL_PORT || 3306),
    user: process.env.MYSQL_USER || 'root',
    password: process.env.MYSQL_PASSWORD || 'rootpassword',
    ssl: { rejectUnauthorized: false },
  };

  try {
    context.control = await mysql.createConnection({ ...mysqlConfig, multipleStatements: true });
    await context.control.query(`CREATE DATABASE \`${databaseName}\``);
    context.databaseCreated = true;
    const schema = await readFile(path.join(__dirname, '../../../database/schema.sql'), 'utf8');
    context.pool = mysql.createPool({ ...mysqlConfig, database: databaseName, waitForConnections: true, connectionLimit: 5, multipleStatements: true });
    await context.pool.query(schema);

    const broker = process.env.KAFKA_BROKER || `localhost:${process.env.KAFKA_PORT || 9092}`;
    const kafka = new Kafka({
      clientId: 'server-integration-tests',
      brokers: [broker],
      retry: { initialRetryTime: 250, retries: 10 },
    });
    context.admin = kafka.admin();
    await context.admin.connect();
    await ensureTopics(context.admin);
    context.producer = kafka.producer();
    await context.producer.connect();
    context.consumer = kafka.consumer({ groupId: `server-it-${process.pid}-${randomBytes(6).toString('hex')}` });
    await context.consumer.connect();
    await context.consumer.subscribe({ topic: 'order-pipeline', fromBeginning: true });
    const joined = waitForGroupJoin(context.consumer);
    await context.consumer.run({
      eachMessage: async ({ message }) => {
        if (message.value) context.receivedOrders.push(JSON.parse(message.value.toString()));
      },
    });
    await joined;

    context.server = createServer(createApp({ pool: context.pool, producer: context.producer, apiToken: API_TOKEN }));
    await new Promise((resolve, reject) => {
      context.server.once('error', reject);
      context.server.listen(0, '127.0.0.1', resolve);
    });
    context.baseUrl = `http://127.0.0.1:${context.server.address().port}`;
    return context;
  } catch (error) {
    await closeContext(context);
    throw error;
  }
}

async function submitOrder(context, fields = {}) {
  const response = await fetch(`${context.baseUrl}/api/orders`, {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${API_TOKEN}`,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({
      customer_name: 'Integration Customer',
      item_name: 'Integration Widget',
      quantity: 2,
      total_amount: 19.98,
      ...fields,
    }),
  });
  const body = await response.json();
  assert.equal(response.status, 201, JSON.stringify(body));
  return body;
}

describe('server MySQL and Kafka integration', { skip: !enabled }, () => {
  let context;

  before(async () => {
    context = await createContext();
  });

  after(async () => {
    await closeContext(context);
  });

  test('POST persists the order and audit event and publishes to Kafka', async () => {
    const created = await submitOrder(context);
    const [orders] = await context.pool.query('SELECT * FROM orders WHERE id = ?', [created.id]);
    const [events] = await context.pool.query('SELECT * FROM order_events WHERE order_id = ? ORDER BY id', [created.id]);
    assert.equal(orders.length, 1);
    assert.equal(orders[0].status, 'PENDING');
    assert.equal(orders[0].customer_name, 'Integration Customer');
    assert.equal(events.length, 1);
    assert.equal(events[0].from_status, null);
    assert.equal(events[0].to_status, 'PENDING');

    const message = await waitFor(
      () => context.receivedOrders.find((order) => order.order_number === created.order_number),
      `Kafka event for ${created.order_number}`
    );
    assert.equal(message.order_id, created.id);
    assert.equal(message.quantity, 2);
  });

  test('PUT persists permitted edits and adds an audit event', async () => {
    const created = await submitOrder(context);
    const response = await fetch(`${context.baseUrl}/api/orders/${created.id}`, {
      method: 'PUT',
      headers: { Authorization: `Bearer ${API_TOKEN}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({ item_name: 'Updated Integration Widget' }),
    });
    assert.equal(response.status, 200);
    const [orders] = await context.pool.query('SELECT item_name FROM orders WHERE id = ?', [created.id]);
    const [events] = await context.pool.query('SELECT from_status, to_status, event_note FROM order_events WHERE order_id = ? ORDER BY id', [created.id]);
    assert.equal(orders[0].item_name, 'Updated Integration Widget');
    assert.equal(events.length, 2);
    assert.equal(events[1].from_status, 'PENDING');
    assert.equal(events[1].to_status, 'PENDING');
    assert.equal(events[1].event_note, 'Order details updated');
  });

  test('cancel stores CANCELLED and records its audit event', async () => {
    const created = await submitOrder(context);
    const response = await fetch(`${context.baseUrl}/api/orders/${created.id}/cancel`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${API_TOKEN}` },
    });
    assert.equal(response.status, 200);
    const [orders] = await context.pool.query('SELECT status, failure_reason FROM orders WHERE id = ?', [created.id]);
    const [events] = await context.pool.query('SELECT from_status, to_status FROM order_events WHERE order_id = ? ORDER BY id', [created.id]);
    assert.equal(orders[0].status, 'CANCELLED');
    assert.equal(orders[0].failure_reason, 'Cancelled by user');
    assert.deepEqual(events.map(({ from_status, to_status }) => [from_status, to_status]), [
      [null, 'PENDING'],
      ['PENDING', 'CANCELLED'],
    ]);
  });

  test('PUT rejects financial changes after the order leaves PENDING', async () => {
    const created = await submitOrder(context);
    await context.pool.query('UPDATE orders SET status = ? WHERE id = ?', ['VALIDATING', created.id]);
    const response = await fetch(`${context.baseUrl}/api/orders/${created.id}`, {
      method: 'PUT',
      headers: { Authorization: `Bearer ${API_TOKEN}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({ quantity: 9, total_amount: 99.99 }),
    });
    assert.equal(response.status, 409);
    const [orders] = await context.pool.query('SELECT quantity, total_amount FROM orders WHERE id = ?', [created.id]);
    assert.equal(orders[0].quantity, 2);
    assert.equal(Number(orders[0].total_amount), 19.98);
  });

  test('DELETE removes the order but preserves its DELETED audit event', async () => {
    const created = await submitOrder(context);
    const response = await fetch(`${context.baseUrl}/api/orders/${created.id}`, {
      method: 'DELETE',
      headers: { Authorization: `Bearer ${API_TOKEN}` },
    });
    assert.equal(response.status, 200);
    const [orders] = await context.pool.query('SELECT id FROM orders WHERE id = ?', [created.id]);
    const [events] = await context.pool.query('SELECT from_status, to_status, event_note FROM order_events WHERE order_id = ? ORDER BY id', [created.id]);
    assert.equal(orders.length, 0);
    assert.equal(events.at(-1).from_status, 'PENDING');
    assert.equal(events.at(-1).to_status, 'DELETED');
    assert.equal(events.at(-1).event_note, 'Order deleted');
  });

  test('invalid POST writes no order or event', async () => {
    const [[beforeCounts]] = await context.pool.query('SELECT (SELECT COUNT(*) FROM orders) AS orders, (SELECT COUNT(*) FROM order_events) AS events');
    const response = await fetch(`${context.baseUrl}/api/orders`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${API_TOKEN}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({ customer_name: '', item_name: 'Invalid', quantity: 0, total_amount: 0 }),
    });
    assert.equal(response.status, 400);
    const [[afterCounts]] = await context.pool.query('SELECT (SELECT COUNT(*) FROM orders) AS orders, (SELECT COUNT(*) FROM order_events) AS events');
    assert.deepEqual(afterCounts, beforeCounts);
  });
});