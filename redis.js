const redis = require('redis');

const client = redis.createClient({
    username: 'default',
    password: 'HTPK8oWSOyB7x1RQo7g6B0wZVyBCNpsv',
    socket: {
        host: 'redis-15085.c212.ap-south-1-1.ec2.redns.redis-cloud.com',
        port: 15085
    }
});

client.on('connect', () => {
  console.log('✅ Redis connected');
});

client.on('error', (err) => {
  console.error('❌ Redis error:', err);
});

// Immediately connect when module is loaded
(async () => {
  try {
    await client.connect();
  } catch (err) {
    console.error('❌ Failed to connect to Redis:', err);
  }
})();

module.exports = client;
