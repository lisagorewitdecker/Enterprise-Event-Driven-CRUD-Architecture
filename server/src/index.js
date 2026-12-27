const mysql = require('mysql2/promise');
const { Kafka, Partitioners } = require('kafkajs');
const { createApp } = require('./app');

const apiToken = process.env.API_TOKEN;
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
  clientId: 'order-api-gateway',
  brokers: [process.env.KAFKA_BROKER || 'kafka-service:9092'],
};
if (process.env.KAFKA_USERNAME) {
  kafkaConfig.sasl = {
    mechanism: 'plain',
    username: process.env.KAFKA_USERNAME,
    password: process.env.KAFKA_PASSWORD,
  };
}

const kafka = new Kafka(kafkaConfig);
const producer = kafka.producer({ createPartitioner: Partitioners.DefaultPartitioner });
let kafkaConnected = false;

async function initializeKafka() {
  try {
    await producer.connect();
    kafkaConnected = true;
    console.log('Kafka Producer connected.');
  } catch (err) {
    console.warn('Kafka connection failed:', err.message);
  }
}

const app = createApp({ pool, producer, apiToken, isKafkaConnected: () => kafkaConnected });
const server = app.listen(process.env.PORT || 5000, '0.0.0.0', () => {
  console.log(`Server listening on port ${process.env.PORT || 5000}`);
});
initializeKafka();

async function shutdown() {
  server.close(async () => {
    await Promise.allSettled([producer.disconnect(), pool.end()]);
    process.exit(0);
  });
}

process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);