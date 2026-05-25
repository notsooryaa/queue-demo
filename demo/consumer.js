/**
 * RabbitMQ Standalone Consumer Demo
 * 
 * This script demonstrates how to connect to a RabbitMQ broker,
 * declare a queue, bind it to an exchange, and start consuming
 * messages with manual acknowledgements.
 * 
 * Usage:
 *   node demo/consumer.js [AMQP_URL]
 */

const amqp = require('amqplib');

// Connection URL: defaults to localhost, or takes from argument/environment
const AMQP_URL = process.argv[2] || process.env.AMQP_URL || 'amqp://localhost';

async function runConsumer() {
  console.log('\x1b[36m%s\x1b[0m', '🚀 Starting RabbitMQ Consumer Demo...');
  console.log(`Connecting to broker at: \x1b[33m${AMQP_URL.replace(/:[^@:]+@/, ':****@')}\x1b[0m`);

  let connection;
  try {
    // 1. Establish connection to RabbitMQ server
    connection = await amqp.connect(AMQP_URL);
    console.log('\x1b[32m%s\x1b[0m', '✅ Connected successfully!');

    // 2. Create a channel
    const channel = await connection.createChannel();

    // 3. Declare the Exchange (must match type and configuration of producer's exchange)
    const exchangeName = 'logs-exchange';
    await channel.assertExchange(exchangeName, 'topic', {
      durable: false
    });

    // 4. Declare the Queue
    const queueName = 'critical-alerts';
    const qInfo = await channel.assertQueue(queueName, {
      durable: false
    });
    console.log(`Declared Queue: \x1b[34m${qInfo.queue}\x1b[0m`);

    // 5. Bind the Queue to the Exchange with the routing pattern '*.error'
    const routingPattern = '*.error';
    await channel.bindQueue(queueName, exchangeName, routingPattern);
    console.log(`Bound Queue [\x1b[34m${queueName}\x1b[0m] to Exchange [\x1b[35m${exchangeName}\x1b[0m] with pattern [\x1b[33m${routingPattern}\x1b[0m]`);

    console.log('\n\x1b[35m%s\x1b[0m', '⌛ Waiting for incoming messages. To exit, press CTRL+C');
    console.log('--------------------------------------------------');

    // 6. Listen to and consume messages from the queue
    await channel.consume(queueName, (msg) => {
      if (!msg) {
        console.log('Consumer cancelled by server.');
        return;
      }

      const content = msg.content.toString();
      const messageId = msg.properties.messageId || 'N/A';
      const key = msg.fields.routingKey;

      console.log(`\n📥 \x1b[32m[Received Message]\x1b[0m`);
      console.log(`   ID:          \x1b[33m${messageId}\x1b[0m`);
      console.log(`   Routing Key: \x1b[35m${key}\x1b[0m`);
      console.log(`   Headers:     ${JSON.stringify(msg.properties.headers || {})}`);
      console.log(`   Body:        ${content}`);

      // Simulating some worker processing delay...
      setTimeout(() => {
        // 7. Explicitly acknowledge the message
        // This informs the broker that the message was processed successfully and can be deleted from the queue.
        channel.ack(msg);
        console.log(`\x1b[32m   [ACK] Message acknowledged. Deleted from queue.\x1b[0m`);
        console.log('--------------------------------------------------');
      }, 500);

    }, {
      noAck: false // Crucial! Requires the consumer to send explicit ACKs
    });

    // Handle process termination to close connection gracefully
    process.on('SIGINT', async () => {
      console.log('\n\x1b[36m%s\x1b[0m', '👋 Shutting down consumer gracefully...');
      try {
        await channel.close();
        await connection.close();
        console.log('\x1b[32m%s\x1b[0m', '✅ Connections closed. Goodbye!');
      } catch (err) {
        console.error('Error closing channel/connection:', err.message);
      }
      process.exit(0);
    });

  } catch (error) {
    console.error('\x1b[31m%s\x1b[0m', '❌ Error occurred in Consumer:', error.message);
    if (error.message.includes('ECONNREFUSED')) {
      console.log('\n\x1b[33m%s\x1b[0m', '💡 Tip: Make sure your RabbitMQ server is running locally, OR run it with a CloudAMQP URL:');
      console.log('   node demo/consumer.js "amqps://your-username:your-password@your-host.rmq.cloudamqp.com/your-vhost"');
    }
    process.exit(1);
  }
}

runConsumer();
