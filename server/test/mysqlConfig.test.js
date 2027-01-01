const assert = require('node:assert/strict');
const test = require('node:test');
const { createMysqlConfig } = require('../src/mysqlConfig');

test('createMysqlConfig leaves TLS disabled when no CA is configured', () => {
  const config = createMysqlConfig({ MYSQL_HOST: 'db', MYSQL_PASSWORD: 'secret' }, () => {
    throw new Error('CA must not be read');
  });

  assert.equal(config.host, 'db');
  assert.equal(config.password, 'secret');
  assert.equal(config.ssl, undefined);
});

test('createMysqlConfig enables verified TLS with the configured CA', () => {
  const reads = [];
  const config = createMysqlConfig({ MYSQL_SSL_CA: '/etc/mysql-tls/ca.pem' }, (path, encoding) => {
    reads.push([path, encoding]);
    return 'CA-PEM';
  });

  assert.deepEqual(reads, [['/etc/mysql-tls/ca.pem', 'utf8']]);
  assert.deepEqual(config.ssl, { ca: 'CA-PEM', rejectUnauthorized: true, verifyIdentity: true });
});
