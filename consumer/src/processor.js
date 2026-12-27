const DEFAULT_FAILURE_REASON = 'Payment Gateway Declined: Card issuer reported insufficient liquidity';

function createOrderProcessor({ pool, producer, sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms)), logger = console }) {
  async function transitionOrder(orderId, fromStatus, toStatus, eventNote, failureReason = null) {
    const connection = await pool.getConnection();
    try {
      await connection.beginTransaction();
      const [result] = failureReason
        ? await connection.query(
          'UPDATE orders SET status = ?, failure_reason = ? WHERE id = ? AND status = ?',
          [toStatus, failureReason, orderId, fromStatus]
        )
        : await connection.query(
          'UPDATE orders SET status = ? WHERE id = ? AND status = ?',
          [toStatus, orderId, fromStatus]
        );

      if (result.affectedRows > 0) {
        await connection.query(
          'INSERT INTO order_events (order_id, from_status, to_status, event_note) VALUES (?, ?, ?, ?)',
          [orderId, fromStatus, toStatus, eventNote]
        );
      }

      await connection.commit();
      return result.affectedRows > 0;
    } catch (err) {
      await connection.rollback();
      throw err;
    } finally {
      connection.release();
    }
  }

  async function processOrder(order) {
    if (!order || typeof order !== 'object') throw new Error('Order message must contain an object');
    const orderId = order.order_id || order.id;
    if (orderId === undefined || orderId === null) throw new Error('Order message is missing an ID');
    const orderNumber = order.order_number || String(orderId);

    logger.log(`\n--- [INCOMING] Processing ${orderNumber} (ID: ${orderId}) ---`);
    logger.log(`[STAGE 1] Validating inventory & parameters for ${orderNumber}`);
    const validationTransitioned = await transitionOrder(
      orderId,
      'PENDING',
      'VALIDATING',
      'Inventory verified in primary distribution center'
    );
    if (validationTransitioned) await sleep(1500);

    if (order.simulate_failure) {
      logger.warn(`[DLQ TRIGGER] Simulating payment decline for ${orderNumber}`);
      const failureTransitioned = await transitionOrder(
        orderId,
        'VALIDATING',
        'FAILED',
        DEFAULT_FAILURE_REASON,
        DEFAULT_FAILURE_REASON
      );
      if (!failureTransitioned) {
        const [rows] = await pool.query('SELECT status FROM orders WHERE id = ?', [orderId]);
        if (rows.length === 0 || rows[0].status !== 'FAILED') return;
      }

      await producer.send({
        topic: 'order-pipeline-dlq',
        messages: [{
          key: String(orderId),
          value: JSON.stringify({
            ...order,
            failed_at: new Date().toISOString(),
            error: DEFAULT_FAILURE_REASON,
          }),
        }],
      });
      logger.log(`[DLQ] Order ${orderNumber} routed to order-pipeline-dlq topic.`);
      return;
    }

    logger.log(`[STAGE 2] Capturing payment ledger for ${orderNumber}`);
    const paymentTransitioned = await transitionOrder(
      orderId,
      'VALIDATING',
      'PAYMENT_PROCESSED',
      'Payment settled via payment gateway'
    );
    if (paymentTransitioned) await sleep(1500);

    logger.log(`[STAGE 3] Dispatching fulfillment for ${orderNumber}`);
    const fulfillmentTransitioned = await transitionOrder(
      orderId,
      'PAYMENT_PROCESSED',
      'FULFILLED',
      'Airbill printed and order staged for carrier dispatch'
    );
    if (fulfillmentTransitioned) logger.log(`[COMPLETED] Order ${orderNumber} successfully fulfilled.\n`);
  }

  return { processOrder };
}

module.exports = { createOrderProcessor };