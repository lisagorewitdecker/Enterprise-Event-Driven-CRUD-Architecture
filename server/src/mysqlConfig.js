const fs = require('node:fs');

function createMysqlConfig(env = process.env, readFile = fs.readFileSync) {
  const config = {
    host: env.MYSQL_HOST || 'mysql-service',
    user: env.MYSQL_USER || 'root',
    password: env.MYSQL_PASSWORD || 'rootpassword',
    database: env.MYSQL_DATABASE || 'appdb',
    waitForConnections: true,
    connectionLimit: 10,
    queueLimit: 0,
  };
  if (env.MYSQL_SSL_CA) {
    config.ssl = {
      ca: readFile(env.MYSQL_SSL_CA, 'utf8'),
      rejectUnauthorized: true,
      verifyIdentity: true,
    };
  }
  return config;
}

module.exports = { createMysqlConfig };
