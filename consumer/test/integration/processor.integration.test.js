const assert = require('node:assert/strict');
const { randomBytes } = require('node:crypto');
const { readFile } = require('node:fs/promises');
const path = require('node:path');
const { after, before, describe, test } = require('node:test');
const { Kafka } = require('kafkajs');
const mysql = require('mysql2/promise');
const { createOrderProcessor } = require('../../src/processor');

const enabled = process.env.INTEGRATION_TESTS === '1';
const FAILURE_REASON = 'Payment Gateway Declined: Card issuer reported insufficient liquidity';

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
  for (const consumer of [context.inputConsumer, context.dlqConsumer]) {
    if (consumer) {
      await consumer.stop().catch(() => {});
      await consumer.disconnect().catch(() => {});
    }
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
  const databaseName = `it_consumer_${process.pid}_${Date.now()}`;
  const context = {
    databaseName,
    databaseCreated: false,
    registeredOrders: new Set(),
    processedOrders: new Map(),
    dlqMessages: [],
  };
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
      clientId: 'consumer-integration-tests',
      brokers: [broker],
      retry: { initialRetryTime: 250, retries: 10 },
    });
    context.admin = kafka.admin();
    await context.admin.connect();
    await ensureTopics(context.admin);
    context.producer = kafka.producer();
    await context.producer.connect();
    context.processor = createOrderProcessor({
      pool: context.pool,
      producer: context.producer,
      sleep: async () => {},
      logger: { log() {}, warn() {} },
    });

    context.inputConsumer = kafka.consumer({ groupId: `consumer-it-${process.pid}-${randomBytes(6).toString('hex')}` });
    await context.inputConsumer.connect();
    await context.inputConsumer.subscribe({ topic: 'order-pipeline', fromBeginning: true });
    const inputJoined = waitForGroupJoin(context.inputConsumer);
    await context.inputConsumer.run({
      eachMessage: async ({ message }) => {
        if (!message.value) return;
        const order = JSON.parse(message.value.toString());
        if (!context.registeredOrders.has(order.order_number)) return;
        try {
          await context.processor.processOrder(order);
          context.processedOrders.set(order.order_number, null);
        } catch (error) {
          context.processedOrders.set(order.order_number, error);
        }
      },
    });
    await inputJoined;

    context.dlqConsumer = kafka.consumer({ groupId: `consumer-dlq-it-${process.pid}-${randomBytes(6).toString('hex')}` });
    await context.dlqConsumer.connect();
    await context.dlqConsumer.subscribe({ topic: 'order-pipeline-dlq', fromBeginning: true });
    const dlqJoined = waitForGroupJoin(context.dlqConsumer);
    await context.dlqConsumer.run({
      eachMessage: async ({ message }) => {
        if (message.value) context.dlqMessages.push(JSON.parse(message.value.toString()));
      },
    });
    await dlqJoined;
    return context;
  } catch (error) {
    await closeContext(context);
    throw error;
  }
}

async function createOrder(context, status = 'PENDING') {
  const orderNumber = `IT-${randomBytes(10).toString('hex')}`;
  const [result] = await context.pool.query(
    'INSERT INTO orders (order_number, customer_name, item_name, quantity, total_amount, status) VALUES (?, ?, ?, ?, ?, ?)',
    [orderNumber, 'Integration Customer', 'Integration Widget', 1, 10.00, status]
  );
  const orderId = result.insertId;
  await context.pool.query(
    'INSERT INTO order_events (order_id, from_status, to_status, event_note) VALUES (?, NULL, ?, ?)',
    [orderId, status, 'Integration fixture created']
  );
  context.registeredOrders.add(orderNumber);
  return { orderId, orderNumber };
}

async function publishOrder(context, order, simulateFailure = false) {
  await context.producer.send({
    topic: 'order-pipeline',
    messages: [{
      key: String(order.orderId),
      value: JSON.stringify({
        order_id: order.orderId,
        order_number: order.orderNumber,
        customer_name: 'Integration Customer',
        item_name: 'Integration Widget',
        quantity: 1,
        total_amount: 10,
        simulate_failure: simulateFailure,
      }),
    }],
  });
}

async function waitForProcessed(context, orderNumber) {
  await waitFor(() => context.processedOrders.has(orderNumber), `processing of ${orderNumber}`);
  const error = context.processedOrders.get(orderNumber);
  if (error) throw error;
}

describe('consumer MySQL and Kafka integration', { skip: !enabled }, () => {
  let context;

  before(async () => {
    context = await createContext();
  });

  after(async () => {
    await closeContext(context);
  });

  test('Kafka order is processed through the complete fulfillment state chain', async () => {
    const order = await createOrder(context);
    await publishOrder(context, order);
    await waitForProcessed(context, order.orderNumber);

    const [orders] = await context.pool.query('SELECT status FROM orders WHERE id = ?', [order.orderId]);
    const [events] = await context.pool.query('SELECT from_status, to_status FROM order_events WHERE order_id = ? ORDER BY id', [order.orderId]);
    assert.equal(orders[0].status, 'FULFILLED');
    assert.deepEqual(events.map(({ from_status, to_status }) => [from_status, to_status]), [
      [null, 'PENDING'],
      ['PENDING', 'VALIDATING'],
      ['VALIDATING', 'PAYMENT_PROCESSED'],
      ['PAYMENT_PROCESSED', 'FULFILLED'],
    ]);
  });

  test('simulated payment failure persists FAILED and publishes to the Kafka DLQ', async () => {
    const order = await createOrder(context);
    await publishOrder(context, order, true);
    await waitForProcessed(context, order.orderNumber);

    const [orders] = await context.pool.query('SELECT status, failure_reason FROM orders WHERE id = ?', [order.orderId]);
    const [events] = await context.pool.query('SELECT from_status, to_status FROM order_events WHERE order_id = ? ORDER BY id', [order.orderId]);
    assert.equal(orders[0].status, 'FAILED');
    assert.equal(orders[0].failure_reason, FAILURE_REASON);
    assert.deepEqual(events.map(({ from_status, to_status }) => [from_status, to_status]), [
      [null, 'PENDING'],
      ['PENDING', 'VALIDATING'],
      ['VALIDATING', 'FAILED'],
    ]);

    const dlqMessage = await waitFor(
      () => context.dlqMessages.find((message) => message.order_number === order.orderNumber),
      `DLQ message for ${order.orderNumber}`
    );
    assert.equal(dlqMessage.error, FAILURE_REASON);
    assert.equal(dlqMessage.order_id, order.orderId);
    assert.ok(dlqMessage.failed_at);
  });

  test('cancelled orders consumed from Kafka are not advanced', async () => {
    const order = await createOrder(context, 'CANCELLED');
    await publishOrder(context, order);
    await waitForProcessed(context, order.orderNumber);

    const [orders] = await context.pool.query('SELECT status FROM orders WHERE id = ?', [order.orderId]);
    const [events] = await context.pool.query('SELECT to_status FROM order_events WHERE order_id = ? ORDER BY id', [order.orderId]);
    assert.equal(orders[0].status, 'CANCELLED');
    assert.deepEqual(events.map(({ to_status }) => to_status), ['CANCELLED']);
  });
});