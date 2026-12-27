const { Kafka, Partitioners } = require('kafkajs');
const mysql = require('mysql2/promise');
const { createOrderProcessor } = require('./processor');

const pool = mysql.createPool({
  host: process.env.MYSQL_HOST || 'mysql-service',
  user: process.env.MYSQL_USER || 'root',
  password: process.env.MYSQL_PASSWORD || 'rootpassword',
  database: process.env.MYSQL_DATABASE || 'appdb',
  waitForConnections: true,
  connectionLimit: 10,
  queueLimit: 0,
});

const kafkaConfig = {
  clientId: 'order-consumer-worker',
  brokers: [process.env.KAFKA_BROKER || 'kafka-service:9092'],
  retry: { initialRetryTime: 300, retries: 10 },
};
if (process.env.KAFKA_USERNAME) {
  kafkaConfig.sasl = {
    mechanism: 'plain',
    username: process.env.KAFKA_USERNAME,
    password: process.env.KAFKA_PASSWORD,
  };
}

const kafka = new Kafka(kafkaConfig);
const consumer = kafka.consumer({ groupId: 'order-processing-group' });
const producer = kafka.producer({ createPartitioner: Partitioners.DefaultPartitioner });
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const { processOrder } = createOrderProcessor({ pool, producer, sleep });

async function waitForDatabase() {
  let retries = 10;
  while (retries > 0) {
    try {
      const connection = await pool.getConnection();
      console.log('MySQL connected successfully.');
      connection.release();
      return;
    } catch (err) {
      console.warn(`MySQL not ready yet (${err.message}). Retrying in 3s...`);
      retries--;
      await sleep(3000);
    }
  }
  throw new Error('Could not connect to MySQL after multiple attempts.');
}

async function startConsumer() {
  try {
    await waitForDatabase();
    await consumer.connect();
    await producer.connect();
    console.log('Kafka Consumer and DLQ Producer connected.');

    await consumer.subscribe({ topic: 'order-pipeline', fromBeginning: true });
    console.log('Subscribed to order-pipeline topic. Waiting for events...');
    await consumer.run({
      eachMessage: async ({ partition, message }) => {
        if (!message || !message.value) {
          console.warn(`Ignoring empty Kafka message at partition ${partition}`);
          return;
        }
        try {
          const order = JSON.parse(message.value.toString());
          await processOrder(order);
        } catch (err) {
          console.error(`Error processing message at partition ${partition}:`, err);
          throw err;
        }
      },
    });
  } catch (err) {
    console.error('Fatal consumer error:', err);
    process.exitCode = 1;
    await shutdown();
  }
}

async function shutdown() {
  console.log('\nShutting down consumer cleanly...');
  await Promise.allSettled([consumer.disconnect(), producer.disconnect(), pool.end()]);
}

if (require.main === module) {
  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);
  startConsumer();
}
