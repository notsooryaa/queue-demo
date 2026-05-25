/**
 * RabbitMQ Standalone Producer Demo
 * 
 * This script demonstrates how to connect to a RabbitMQ broker,
 * declare a Topic exchange, and publish a message using the 'amqplib' library.
 * 
 * Usage:
 *   node demo/producer.js [AMQP_URL]
 */

const amqp = require('amqplib');

// Connection URL: defaults to localhost, or takes from argument/environment
const AMQP_URL = process.argv[2] || process.env.AMQP_URL || 'amqp://localhost';

async function runProducer() {
  console.log('\x1b[36m%s\x1b[0m', '🚀 Starting RabbitMQ Producer Demo...');
  console.log(`Connecting to broker at: \x1b[33m${AMQP_URL.replace(/:[^@:]+@/, ':****@')}\x1b[0m`);

  let connection;
  try {
    // 1. Establish connection to RabbitMQ server
    connection = await amqp.connect(AMQP_URL);
    console.log('\x1b[32m%s\x1b[0m', '✅ Connected successfully!');

    // 2. Create a channel (lightweight virtual connection inside the TCP connection)
    const channel = await connection.createChannel();

    // 3. Declare a Topic Exchange
    const exchangeName = 'logs-exchange';
    await channel.assertExchange(exchangeName, 'topic', {
      durable: false // Clean up exchange when broker shuts down
    });
    console.log(`Declared Topic Exchange: \x1b[35m${exchangeName}\x1b[0m`);

    // 4. Set up message payload and options
    const routingKey = 'payment.error';
    const message = {
      timestamp: new Date().toISOString(),
      event: 'payment_failed',
      code: 5002,
      details: 'Card declined - Insufficient funds',
      amount: 129.99,
      currency: 'USD'
    };
    
    const payload = Buffer.from(JSON.stringify(message));
    
    const options = {
      messageId: `msg_${Date.now()}`,
      contentType: 'application/json',
      timestamp: Date.now(),
      headers: {
        'client-platform': 'web-mobile',
        'api-version': 'v2'
      }
    };

    // 5. Publish the message
    channel.publish(exchangeName, routingKey, payload, options);
    console.log('\x1b[32m%s\x1b[0m', `📤 Published message with key [${routingKey}]`);
    console.log('Payload:', JSON.stringify(message, null, 2));

    // Close channel and connection
    await channel.close();
    await connection.close();
    console.log('\x1b[36m%s\x1b[0m', '👋 Connection closed safely. Producer script ended.');

  } catch (error) {
    console.error('\x1b[31m%s\x1b[0m', '❌ Error occurred in Producer:', error.message);
    if (error.message.includes('ECONNREFUSED')) {
      console.log('\n\x1b[33m%s\x1b[0m', '💡 Tip: Make sure your RabbitMQ server is running locally, OR run it with a CloudAMQP URL:');
      console.log('   node demo/producer.js "amqps://your-username:your-password@your-host.rmq.cloudamqp.com/your-vhost"');
    }
    process.exit(1);
  }
}

runProducer();
