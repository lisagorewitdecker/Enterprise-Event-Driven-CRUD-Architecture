const assert = require('node:assert/strict');
const { createServer } = require('node:http');
const test = require('node:test');
const { createApp } = require('../src/app');

const API_TOKEN = 'test-token-with-at-least-thirty-two-characters';

async function withServer(run) {
  const state = {
    orders: [{ id: 1, order_number: 'ORD-1', status: 'PENDING' }],
    events: [{ id: 1, order_id: 1, to_status: 'PENDING' }],
    status: 'PENDING',
    orderExists: true,
    failUpdate: false,
    messages: [],
  };
  const pool = {
    async query(sql) {
      if (sql.startsWith('SELECT * FROM orders')) return [state.orders];
      if (sql.startsWith('INSERT INTO orders')) return [{ insertId: 7 }];
      if (sql.startsWith('INSERT INTO order_events')) return [{ affectedRows: 1 }];
      if (sql.startsWith('SELECT status FROM orders')) return [state.orderExists ? [{ status: state.status }] : []];
      if (sql.startsWith('UPDATE orders SET status = ?')) {
        state.status = 'CANCELLED';
        return [{ affectedRows: 1 }];
      }
      if (sql.startsWith('SELECT * FROM order_events')) return [state.events];
      throw new Error(`Unexpected pool query: ${sql}`);
    },
    async getConnection() {
      return {
        async beginTransaction() {},
        async query(sql) {
          if (sql.startsWith('SELECT status FROM orders')) {
            return [state.orderExists ? [{ status: state.status }] : []];
          }
          if (sql.startsWith('UPDATE orders')) {
            if (state.failUpdate) throw new Error('sensitive database detail');
            return [{ affectedRows: 1 }];
          }
          if (sql.startsWith('INSERT INTO order_events')) return [{ affectedRows: 1 }];
          if (sql.startsWith('DELETE FROM orders')) return [{ affectedRows: 1 }];
          throw new Error(`Unexpected connection query: ${sql}`);
        },
        async commit() {},
        async rollback() {},
        release() {},
      };
    },
  };
  const producer = {
    async send(message) {
      state.messages.push(message);
    },
  };
  const server = createServer(createApp({ pool, producer, apiToken: API_TOKEN }));
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address();
  try {
    await run({ state, baseUrl: `http://127.0.0.1:${port}` });
  } finally {
    await new Promise((resolve, reject) => server.close((error) => (error ? reject(error) : resolve())));
  }
}

const authHeaders = { Authorization: `Bearer ${API_TOKEN}` };

test('health endpoint is public and reports Kafka state', async () => {
  const app = createApp({ pool: {}, producer: null, apiToken: API_TOKEN, isKafkaConnected: () => true });
  const server = createServer(app);
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  try {
    const response = await fetch(`http://127.0.0.1:${server.address().port}/healthz`);
    assert.equal(response.status, 200);
    assert.deepEqual(await response.json(), { status: 'UP', kafka: true });
  } finally {
    await new Promise((resolve, reject) => server.close((error) => (error ? reject(error) : resolve())));
  }
});

test('orders require a valid bearer token', async () => {
  await withServer(async ({ baseUrl }) => {
    const missing = await fetch(`${baseUrl}/api/orders`);
    const invalid = await fetch(`${baseUrl}/api/orders`, { headers: { Authorization: 'Bearer wrong-token' } });
    assert.equal(missing.status, 401);
    assert.equal(invalid.status, 401);
  });
});

test('GET orders returns the stored list', async () => {
  await withServer(async ({ baseUrl, state }) => {
    const response = await fetch(`${baseUrl}/api/orders`, { headers: authHeaders });
    assert.equal(response.status, 200);
    assert.deepEqual(await response.json(), state.orders);
  });
});

test('POST validates required order fields before writing', async () => {
  await withServer(async ({ baseUrl }) => {
    const response = await fetch(`${baseUrl}/api/orders`, {
      method: 'POST',
      headers: { ...authHeaders, 'Content-Type': 'application/json' },
      body: JSON.stringify({ customer_name: '', quantity: 0 }),
    });
    assert.equal(response.status, 400);
  });
});

test('POST creates an order and publishes its Kafka event', async () => {
  await withServer(async ({ baseUrl, state }) => {
    const response = await fetch(`${baseUrl}/api/orders`, {
      method: 'POST',
      headers: { ...authHeaders, 'Content-Type': 'application/json' },
      body: JSON.stringify({ customer_name: 'Ada', item_name: 'Widget', quantity: '2', total_amount: '12.50' }),
    });
    assert.equal(response.status, 201);
    assert.equal((await response.json()).id, 7);
    assert.equal(state.messages.length, 1);
    assert.equal(state.messages[0].topic, 'order-pipeline');
    assert.equal(JSON.parse(state.messages[0].messages[0].value).quantity, 2);
  });
});

test('cancel returns not found for missing orders', async () => {
  await withServer(async ({ baseUrl, state }) => {
    state.orderExists = false;
    const response = await fetch(`${baseUrl}/api/orders/404/cancel`, { method: 'POST', headers: authHeaders });
    assert.equal(response.status, 404);
  });
});

test('cancel rejects orders in a terminal state', async () => {
  await withServer(async ({ baseUrl, state }) => {
    state.status = 'FULFILLED';
    const response = await fetch(`${baseUrl}/api/orders/1/cancel`, { method: 'POST', headers: authHeaders });
    assert.equal(response.status, 400);
  });
});

test('cancel updates a pending order', async () => {
  await withServer(async ({ baseUrl }) => {
    const response = await fetch(`${baseUrl}/api/orders/1/cancel`, { method: 'POST', headers: authHeaders });
    assert.equal(response.status, 200);
    assert.equal((await response.json()).message, 'Order cancelled');
  });
});

test('PUT does not allow direct status changes', async () => {
  await withServer(async ({ baseUrl }) => {
    const response = await fetch(`${baseUrl}/api/orders/1`, {
      method: 'PUT',
      headers: { ...authHeaders, 'Content-Type': 'application/json' },
      body: JSON.stringify({ status: 'FULFILLED' }),
    });
    assert.equal(response.status, 400);
  });
});

test('PUT database errors return one generic response', async () => {
  await withServer(async ({ baseUrl, state }) => {
    state.failUpdate = true;
    const response = await fetch(`${baseUrl}/api/orders/1`, {
      method: 'PUT',
      headers: { ...authHeaders, 'Content-Type': 'application/json' },
      body: JSON.stringify({ item_name: 'Changed' }),
    });
    const body = await response.text();
    assert.equal(response.status, 500);
    assert.equal(body, '{"error":"Internal server error"}');
    assert.doesNotMatch(body, /sensitive database detail/);
  });
});

test('GET events returns the order audit trail', async () => {
  await withServer(async ({ baseUrl, state }) => {
    const response = await fetch(`${baseUrl}/api/orders/1/events`, { headers: authHeaders });
    assert.equal(response.status, 200);
    assert.deepEqual(await response.json(), state.events);
  });
});

test('DELETE returns not found for missing orders', async () => {
  await withServer(async ({ baseUrl, state }) => {
    state.orderExists = false;
    const response = await fetch(`${baseUrl}/api/orders/404`, { method: 'DELETE', headers: authHeaders });
    assert.equal(response.status, 404);
  });
});

test('DELETE removes an existing order', async () => {
  await withServer(async ({ baseUrl }) => {
    const response = await fetch(`${baseUrl}/api/orders/1`, { method: 'DELETE', headers: authHeaders });
    assert.equal(response.status, 200);
    assert.equal((await response.json()).message, 'Order deleted');
  });
});