UPDATE orders
SET status = 'PENDING'
WHERE status IS NULL;

ALTER TABLE orders
  ADD COLUMN order_number VARCHAR(32) NULL,
  ADD COLUMN item_name VARCHAR(255) NULL,
  ADD COLUMN total_amount DECIMAL(10, 2) NULL,
  ADD COLUMN failure_reason TEXT NULL;

UPDATE orders
SET order_number = CONCAT('LEGACY-', id),
    item_name = item,
    total_amount = quantity * price;

ALTER TABLE orders
  MODIFY COLUMN id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  MODIFY COLUMN item VARCHAR(255) NULL,
  MODIFY COLUMN price DECIMAL(10, 2) NULL,
  MODIFY COLUMN order_number VARCHAR(32) NOT NULL,
  MODIFY COLUMN item_name VARCHAR(255) NOT NULL,
  MODIFY COLUMN total_amount DECIMAL(10, 2) NOT NULL,
  MODIFY COLUMN status VARCHAR(32) NOT NULL DEFAULT 'PENDING',
  ADD UNIQUE KEY orders_order_number_unique (order_number);

CREATE TABLE IF NOT EXISTS order_events (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  order_id BIGINT UNSIGNED NOT NULL,
  from_status VARCHAR(32),
  to_status VARCHAR(32) NOT NULL,
  event_note TEXT NOT NULL,
  created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  KEY order_events_order_id (order_id)
);

INSERT INTO order_events (order_id, from_status, to_status, event_note)
SELECT id, NULL, status, 'Order migrated from legacy schema'
FROM orders;