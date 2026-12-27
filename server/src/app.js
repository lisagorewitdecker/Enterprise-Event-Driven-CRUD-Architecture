const express = require('express');
const cors = require('cors');
const { rateLimit } = require('express-rate-limit');
const { randomBytes, timingSafeEqual } = require('crypto');

const isValidOrder = (body) => {
  if (!body || typeof body !== 'object' || Array.isArray(body)) return false;
  const quantity = Number(body.quantity);
  const totalAmount = Number(body.total_amount);
  return typeof body.customer_name === 'string'
    && body.customer_name.trim().length > 0
    && body.customer_name.length <= 255
    && typeof body.item_name === 'string'
    && body.item_name.trim().length > 0
    && body.item_name.length <= 255
    && Number.isInteger(quantity)
    && quantity > 0
    && Number.isFinite(totalAmount)
    && totalAmount > 0
    && totalAmount <= 99999999.99
    && (body.simulate_failure === undefined || typeof body.simulate_failure === 'boolean');
};

function createApp({ pool, producer, apiToken, isKafkaConnected = () => false, corsOrigin = process.env.CORS_ORIGIN }) {
  if (!apiToken || apiToken.length < 32) {
    throw new Error('API_TOKEN must be configured with at least 32 characters');
  }

  const app = express();
  app.set('trust proxy', 1);
  if (corsOrigin) app.use(cors({ origin: corsOrigin }));
  app.use(express.json({ limit: '1mb' }));
  app.use('/api', rateLimit({
    windowMs: 60 * 1000,
    limit: 120,
    standardHeaders: 'draft-8',
    legacyHeaders: false,
  }));

  app.get(['/healthz', '/api/healthz'], (req, res) => {
    res.status(200).json({ status: 'UP', kafka: isKafkaConnected() });
  });

  app.use('/api/orders', (req, res, next) => {
    const authorization = req.get('authorization') || '';
    if (!authorization.startsWith('Bearer ')) {
      return res.status(401).json({ error: 'Authentication required' });
    }

    const suppliedToken = Buffer.from(authorization.slice(7));
    const expectedToken = Buffer.from(apiToken);
    if (suppliedToken.length !== expectedToken.length || !timingSafeEqual(suppliedToken, expectedToken)) {
      return res.status(401).json({ error: 'Invalid authentication token' });
    }

    next();
  });

  app.get('/api/orders', async (req, res) => {
    try {
      const [rows] = await pool.query('SELECT * FROM orders ORDER BY id DESC');
      res.json(rows);
    } catch (err) {
      res.status(500).json({ error: 'Internal server error' });
    }
  });

  app.post('/api/orders', async (req, res) => {
    if (!isValidOrder(req.body)) return res.status(400).json({ error: 'Invalid order details' });
    const { customer_name, item_name, simulate_failure } = req.body;
    const quantity = Number(req.body.quantity);
    const total_amount = Number(req.body.total_amount);
    const orderNumber = `ORD-${randomBytes(12).toString('hex').toUpperCase()}`;

    try {
      const [result] = await pool.query(
        'INSERT INTO orders (order_number, customer_name, item_name, quantity, total_amount, status) VALUES (?, ?, ?, ?, ?, ?)',
        [orderNumber, customer_name.trim(), item_name.trim(), quantity, total_amount, 'PENDING']
      );
      const orderId = result.insertId;

      await pool.query(
        'INSERT INTO order_events (order_id, from_status, to_status, event_note) VALUES (?, NULL, ?, ?)',
        [orderId, 'PENDING', 'Order submitted']
      );

      if (producer) {
        await producer.send({
          topic: 'order-pipeline',
          messages: [{
            key: String(orderId),
            value: JSON.stringify({
              order_id: orderId,
              order_number: orderNumber,
              customer_name: customer_name.trim(),
              item_name: item_name.trim(),
              quantity,
              total_amount,
              simulate_failure: Boolean(simulate_failure),
            }),
          }],
        }).catch((err) => console.warn('Kafka send failed:', err.message));
      }

      res.status(201).json({ id: orderId, order_number: orderNumber, status: 'PENDING' });
    } catch (err) {
      res.status(500).json({ error: 'Internal server error' });
    }
  });

  app.post('/api/orders/:id/cancel', async (req, res) => {
    const { id } = req.params;
    try {
      const [rows] = await pool.query('SELECT status FROM orders WHERE id = ?', [id]);
      if (rows.length === 0) return res.status(404).json({ error: 'Order not found' });

      const currentStatus = rows[0].status;
      if (['FULFILLED', 'FAILED', 'CANCELLED'].includes(currentStatus)) {
        return res.status(400).json({ error: `Cannot cancel order in ${currentStatus} status` });
      }

      const [cancelResult] = await pool.query(
        'UPDATE orders SET status = ?, failure_reason = ? WHERE id = ? AND status = ?',
        ['CANCELLED', 'Cancelled by user', id, currentStatus]
      );
      if (cancelResult.affectedRows === 0) return res.status(409).json({ error: 'Order status changed; refresh before cancelling' });
      await pool.query(
        'INSERT INTO order_events (order_id, from_status, to_status, event_note) VALUES (?, ?, ?, ?)',
        [id, currentStatus, 'CANCELLED', 'Order cancelled by user']
      );

      res.json({ message: 'Order cancelled', id });
    } catch (err) {
      res.status(500).json({ error: 'Internal server error' });
    }
  });

  app.put('/api/orders/:id', async (req, res) => {
    const { id } = req.params;
    const body = req.body && typeof req.body === 'object' ? req.body : {};
    const { customer_name, item_name, quantity, total_amount } = body;
    const hasFinancialChanges = quantity !== undefined || total_amount !== undefined;
    let connection;

    try {
      connection = await pool.getConnection();
      await connection.beginTransaction();

      const [existing] = await connection.query('SELECT status FROM orders WHERE id = ? FOR UPDATE', [id]);
      if (existing.length === 0) {
        await connection.rollback();
        return res.status(404).json({ error: 'Order not found' });
      }

      const fromStatus = existing[0].status;
      if (Object.prototype.hasOwnProperty.call(body, 'status')) {
        await connection.rollback();
        return res.status(400).json({ error: 'Order status cannot be changed through this endpoint' });
      }
      if (hasFinancialChanges && fromStatus !== 'PENDING') {
        await connection.rollback();
        return res.status(409).json({ error: 'Quantity and total amount can only be changed while an order is PENDING' });
      }

      await connection.query(
        'UPDATE orders SET customer_name = COALESCE(?, customer_name), item_name = COALESCE(?, item_name), quantity = COALESCE(?, quantity), total_amount = COALESCE(?, total_amount) WHERE id = ?',
        [customer_name, item_name, quantity, total_amount, id]
      );
      await connection.query(
        'INSERT INTO order_events (order_id, from_status, to_status, event_note) VALUES (?, ?, ?, ?)',
        [id, fromStatus, fromStatus, 'Order details updated']
      );

      await connection.commit();
      res.json({ message: 'Order updated successfully', id });
    } catch (err) {
      if (connection) await connection.rollback().catch(() => {});
      res.status(500).json({ error: 'Internal server error' });
    } finally {
      if (connection) connection.release();
    }
  });

  app.get('/api/orders/:id/events', async (req, res) => {
    try {
      const [rows] = await pool.query('SELECT * FROM order_events WHERE order_id = ? ORDER BY created_at ASC', [req.params.id]);
      res.json(rows);
    } catch (err) {
      res.status(500).json({ error: 'Internal server error' });
    }
  });

  app.delete('/api/orders/:id', async (req, res) => {
    let connection;
    try {
      connection = await pool.getConnection();
      await connection.beginTransaction();

      const [orders] = await connection.query('SELECT status FROM orders WHERE id = ? FOR UPDATE', [req.params.id]);
      if (orders.length === 0) {
        await connection.rollback();
        return res.status(404).json({ error: 'Order not found' });
      }

      await connection.query(
        'INSERT INTO order_events (order_id, from_status, to_status, event_note) VALUES (?, ?, ?, ?)',
        [req.params.id, orders[0].status, 'DELETED', 'Order deleted']
      );
      await connection.query('DELETE FROM orders WHERE id = ?', [req.params.id]);
      await connection.commit();
      res.json({ message: 'Order deleted' });
    } catch (err) {
      if (connection) await connection.rollback().catch(() => {});
      res.status(500).json({ error: 'Internal server error' });
    } finally {
      if (connection) connection.release();
    }
  });

  return app;
}

module.exports = { createApp };