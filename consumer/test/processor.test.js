const assert = require('node:assert/strict');
const test = require('node:test');
const { createOrderProcessor } = require('../src/processor');

function makeProcessor(initialStatus = 'PENDING', options = {}) {
  const state = {
    status: initialStatus,
    failureReason: null,
    events: [],
    messages: [],
    rollbacks: 0,
    releases: 0,
    sleeps: [],
  };
  const pool = {
    async getConnection() {
      return {
        async beginTransaction() {},
        async query(sql, params) {
          if (sql.startsWith('UPDATE orders')) {
            if (options.failUpdate) throw new Error('database query failed');
            const [nextStatus, failureReason, orderId, fromStatus] = params.length === 4
              ? params
              : [params[0], null, params[1], params[2]];
            if (orderId === 10 && state.status === fromStatus) {
              state.status = nextStatus;
              state.failureReason = failureReason;
              return [{ affectedRows: 1 }];
            }
            return [{ affectedRows: 0 }];
          }
          if (sql.startsWith('INSERT INTO order_events')) {
            state.events.push({ from: params[1], to: params[2], note: params[3] });
            return [{ affectedRows: 1 }];
          }
          throw new Error(`Unexpected connection query: ${sql}`);
        },
        async commit() {},
        async rollback() {
          state.rollbacks++;
        },
        release() {
          state.releases++;
        },
      };
    },
    async query(sql, params) {
      assert.match(sql, /SELECT status FROM orders/);
      assert.deepEqual(params, [10]);
      return [[{ status: state.status }]];
    },
  };
  const producer = {
    async send(message) {
      state.messages.push(message);
    },
  };
  const logger = { log() {}, warn() {} };
  const { processOrder } = createOrderProcessor({
    pool,
    producer,
    sleep: async (ms) => state.sleeps.push(ms),
    logger,
  });
  return { processOrder, state };
}

test('processes a pending order through fulfillment', async () => {
  const { processOrder, state } = makeProcessor();
  await processOrder({ order_id: 10, order_number: 'ORD-10' });
  assert.equal(state.status, 'FULFILLED');
  assert.deepEqual(state.events.map(({ to }) => to), ['VALIDATING', 'PAYMENT_PROCESSED', 'FULFILLED']);
  assert.deepEqual(state.sleeps, [1500, 1500]);
  assert.equal(state.messages.length, 0);
});

test('marks simulated payment failures and routes them to the DLQ', async () => {
  const { processOrder, state } = makeProcessor();
  await processOrder({ order_id: 10, order_number: 'ORD-10', simulate_failure: true });
  assert.equal(state.status, 'FAILED');
  assert.equal(state.failureReason, 'Payment Gateway Declined: Card issuer reported insufficient liquidity');
  assert.equal(state.events.length, 2);
  assert.equal(state.messages.length, 1);
  assert.equal(state.messages[0].topic, 'order-pipeline-dlq');
  assert.equal(JSON.parse(state.messages[0].messages[0].value).order_id, 10);
});

test('does not transition or enqueue an already-cancelled order', async () => {
  const { processOrder, state } = makeProcessor('CANCELLED');
  await processOrder({ order_id: 10, order_number: 'ORD-10' });
  assert.equal(state.status, 'CANCELLED');
  assert.equal(state.events.length, 0);
  assert.equal(state.messages.length, 0);
  assert.deepEqual(state.sleeps, []);
});

test('rolls back a failed transition and releases its connection', async () => {
  const { processOrder, state } = makeProcessor('PENDING', { failUpdate: true });
  await assert.rejects(processOrder({ order_id: 10, order_number: 'ORD-10' }), /database query failed/);
  assert.equal(state.status, 'PENDING');
  assert.equal(state.rollbacks, 1);
  assert.equal(state.releases, 1);
});