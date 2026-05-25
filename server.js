const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const path = require('path');
const amqp = require('amqplib');
require('dotenv').config();

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

const PORT = process.env.PORT || 3000;

// Serve frontend files
app.use(express.static(path.join(__dirname, 'public')));
app.use(express.json());

// --- Global State ---
let realAmqpConnection = null;
let realAmqpChannel = null;
let amqpUrl = process.env.AMQP_URL || null;
let amqpStatus = 'disconnected'; // 'connected' | 'connecting' | 'disconnected'

// In-Memory Simulation State (used in Simulated Mode, or to cache state in Real Mode)
const simulation = {
  exchanges: {
    // Default exchanges are automatically added
    '': { name: '', type: 'direct', bindings: [] },
    'amq.direct': { name: 'amq.direct', type: 'direct', bindings: [] },
    'amq.fanout': { name: 'amq.fanout', type: 'fanout', bindings: [] },
    'amq.topic': { name: 'amq.topic', type: 'topic', bindings: [] },
    'amq.headers': { name: 'amq.headers', type: 'headers', bindings: [] }
  },
  queues: {},
  bindings: [], // Array of { exchange, queue, routingKey, headers }
  consumers: {} // clientWsId -> Array of queueNames
};

// Generate unique IDs
let messageIdCounter = 0;
function nextId() {
  return `msg_${Date.now()}_${++messageIdCounter}`;
}

// Broadcast helper
function broadcast(type, data) {
  const payload = JSON.stringify({ type, data });
  wss.clients.forEach(client => {
    if (client.readyState === WebSocket.OPEN) {
      client.send(payload);
    }
  });
}

// Send to specific WebSocket client
function sendToClient(ws, type, data) {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify({ type, data }));
  }
}

// --- Topic Matcher Algorithm (AMQP Compliant) ---
function matchTopic(pattern, routingKey) {
  if (!pattern || !routingKey) return false;
  const pParts = pattern.split('.');
  const kParts = routingKey.split('.');
  
  function match(pIdx, kIdx) {
    if (pIdx === pParts.length && kIdx === kParts.length) return true;
    if (pIdx === pParts.length || kIdx > kParts.length) return false;
    
    const part = pParts[pIdx];
    if (part === '*') {
      return match(pIdx + 1, kIdx + 1);
    } else if (part === '#') {
      // '#' can match 0 or more keys
      for (let i = 0; kIdx + i <= kParts.length; i++) {
        if (match(pIdx + 1, kIdx + i)) return true;
      }
      return false;
    } else {
      if (part === kParts[kIdx]) {
        return match(pIdx + 1, kIdx + 1);
      }
      return false;
    }
  }
  return match(0, 0);
}

// --- Headers Matcher Algorithm (AMQP Compliant) ---
function matchHeaders(bindingHeaders, messageHeaders) {
  if (!bindingHeaders) return true;
  if (!messageHeaders) return false;

  const matchType = bindingHeaders['x-match'] || 'all';
  const keys = Object.keys(bindingHeaders).filter(k => k !== 'x-match');

  if (keys.length === 0) return true;

  if (matchType === 'all') {
    return keys.every(key => String(messageHeaders[key]) === String(bindingHeaders[key]));
  } else if (matchType === 'any') {
    return keys.some(key => String(messageHeaders[key]) === String(bindingHeaders[key]));
  }
  return false;
}

// --- Simulation Routing Logic ---
function routeMessage(message) {
  const { exchange: exchangeName, routingKey, headers } = message;
  const exchange = simulation.exchanges[exchangeName];
  
  broadcast('log', {
    source: 'simulation',
    text: `Routing message ${message.id} through exchange '${exchangeName}' (type: ${exchange ? exchange.type : 'direct'})...`
  });

  if (!exchange) {
    broadcast('routing_miss', { message, reason: `Exchange '${exchangeName}' does not exist.` });
    return;
  }

  const matchedQueues = new Set();
  
  // Default direct exchange routing (routes directly to queue of same name)
  if (exchangeName === '') {
    if (simulation.queues[routingKey]) {
      matchedQueues.add(routingKey);
    }
  } else {
    // Check custom bindings
    simulation.bindings.forEach(binding => {
      if (binding.exchange !== exchangeName) return;

      let isMatch = false;
      if (exchange.type === 'direct') {
        isMatch = (binding.routingKey === routingKey);
      } else if (exchange.type === 'fanout') {
        isMatch = true;
      } else if (exchange.type === 'topic') {
        isMatch = matchTopic(binding.routingKey, routingKey);
      } else if (exchange.type === 'headers') {
        isMatch = matchHeaders(binding.headers, headers);
      }

      if (isMatch) {
        matchedQueues.add(binding.queue);
      }
    });
  }

  if (matchedQueues.size === 0) {
    broadcast('routing_miss', { message, reason: 'No matching bindings found.' });
    broadcast('log', {
      source: 'simulation',
      text: `⚠️ Message ${message.id} unrouted (black-holed).`
    });
    return;
  }

  // Deliver to matched queues
  matchedQueues.forEach(queueName => {
    const queue = simulation.queues[queueName];
    if (!queue) return;

    // Create a copy of the message for each queue
    const queuedMessage = { ...message, queueName, enqueuedAt: Date.now() };
    queue.messages.push(queuedMessage);

    broadcast('message_queued', { message: queuedMessage, queueName });
    broadcast('log', {
      source: 'simulation',
      text: `📥 Message ${message.id} enqueued into queue '${queueName}'.`
    });

    // Try to dispatch to a consumer
    dispatchToConsumer(queueName);
  });
}

function dispatchToConsumer(queueName) {
  const queue = simulation.queues[queueName];
  if (!queue || queue.messages.length === 0) return;

  // Find active websocket consumers for this queue
  const activeConsumerWs = [];
  wss.clients.forEach(client => {
    if (client.readyState === WebSocket.OPEN && client.subscribedQueues && client.subscribedQueues.has(queueName)) {
      activeConsumerWs.push(client);
    }
  });

  if (activeConsumerWs.length === 0) {
    return; // No consumers ready, message stays in queue
  }

  // Round-robin or first-available dispatch
  // For simulation, we'll grab the next message and send to a random/first active consumer
  const msg = queue.messages.shift(); // Remove from queue
  const randomConsumer = activeConsumerWs[Math.floor(Math.random() * activeConsumerWs.length)];
  
  // Track that this message is unacked (in-flight)
  if (!queue.unacked) queue.unacked = [];
  queue.unacked.push({ msg, consumerId: randomConsumer.id });

  broadcast('message_delivered', {
    message: msg,
    queueName,
    consumerId: randomConsumer.id
  });

  broadcast('log', {
    source: 'simulation',
    text: `📤 Message ${msg.id} delivered to Consumer ${randomConsumer.id}.`
  });

  // Send specifically to that consumer client to trigger UI ack demo
  sendToClient(randomConsumer, 'consume_message', { message: msg, queueName });
}

// --- Real RabbitMQ Mode ---
async function connectToRealAMQP(url) {
  if (realAmqpConnection) {
    try {
      await realAmqpChannel.close();
      await realAmqpConnection.close();
    } catch (e) {
      console.error("Error closing previous connection", e);
    }
  }

  amqpStatus = 'connecting';
  broadcast('amqp_status', { status: 'connecting', url });
  broadcast('log', { source: 'system', text: `Connecting to RabbitMQ broker at ${url}...` });

  try {
    realAmqpConnection = await amqp.connect(url);
    realAmqpChannel = await realAmqpConnection.createChannel();
    amqpUrl = url;
    amqpStatus = 'connected';

    broadcast('amqp_status', { status: 'connected', url });
    broadcast('log', { source: 'system', text: `✅ Connected successfully to RabbitMQ at ${url}!` });

    // Synchronize current simulation topology to real AMQP broker
    await syncTopologyToRealAMQP();

    // Set up listeners for errors/disconnects
    realAmqpConnection.on('error', (err) => {
      console.error("AMQP Connection Error:", err);
      handleAmqpDisconnect(err.message);
    });

    realAmqpConnection.on('close', () => {
      handleAmqpDisconnect("Connection closed by host.");
    });

  } catch (err) {
    console.error("AMQP Connection Failed:", err);
    amqpStatus = 'disconnected';
    broadcast('amqp_status', { status: 'disconnected', error: err.message });
    broadcast('log', { source: 'system', text: `❌ Failed to connect to AMQP: ${err.message}` });
  }
}

function handleAmqpDisconnect(reason) {
  realAmqpConnection = null;
  realAmqpChannel = null;
  amqpStatus = 'disconnected';
  broadcast('amqp_status', { status: 'disconnected', error: reason });
  broadcast('log', { source: 'system', text: `⚠️ RabbitMQ connection disconnected: ${reason}` });
}

async function syncTopologyToRealAMQP() {
  if (!realAmqpChannel) return;

  broadcast('log', { source: 'system', text: "Synchronizing local topology to real RabbitMQ..." });

  // Declare Exchanges
  for (const exName of Object.keys(simulation.exchanges)) {
    if (exName === '') continue; // Skip default exchange
    const ex = simulation.exchanges[exName];
    await realAmqpChannel.assertExchange(ex.name, ex.type, { durable: false });
  }

  // Declare Queues & Bindings
  for (const qName of Object.keys(simulation.queues)) {
    await realAmqpChannel.assertQueue(qName, { durable: false });
    
    // Setup consumer on real queue to stream messages back to WebSockets
    setupRealQueueConsumer(qName);
  }

  for (const binding of simulation.bindings) {
    const ex = simulation.exchanges[binding.exchange];
    if (ex && ex.type === 'headers') {
      await realAmqpChannel.bindQueue(binding.queue, binding.exchange, '', binding.headers);
    } else {
      await realAmqpChannel.bindQueue(binding.queue, binding.exchange, binding.routingKey);
    }
  }

  broadcast('log', { source: 'system', text: "✅ Topology synchronization complete." });
}

const activeRealConsumers = new Set();
async function setupRealQueueConsumer(qName) {
  if (!realAmqpChannel || activeRealConsumers.has(qName)) return;

  activeRealConsumers.add(qName);
  broadcast('log', { source: 'system', text: `Listening to real queue '${qName}'...` });

  try {
    await realAmqpChannel.consume(qName, (msg) => {
      if (!msg) return;

      const content = msg.content.toString();
      let payload = content;
      try {
        payload = JSON.parse(content);
      } catch (e) {
        // Leave as string
      }

      const incomingMsg = {
        id: msg.properties.messageId || nextId(),
        exchange: msg.fields.exchange,
        routingKey: msg.fields.routingKey,
        payload: payload,
        headers: msg.properties.headers || {},
        properties: {
          contentType: msg.properties.contentType,
          correlationId: msg.properties.correlationId,
          replyTo: msg.properties.replyTo
        },
        queueName: qName,
        realMessageTag: msg.fields.deliveryTag // Save delivery tag to ack/nack it later
      };

      // Notify clients of message flow
      broadcast('message_queued', { message: incomingMsg, queueName: qName });
      broadcast('log', {
        source: 'rabbitmq',
        text: `📥 Real AMQP: Message received in queue '${qName}'.`
      });

      // Find an active socket consumer to deliver this message
      const activeConsumerWs = [];
      wss.clients.forEach(client => {
        if (client.readyState === WebSocket.OPEN && client.subscribedQueues && client.subscribedQueues.has(qName)) {
          activeConsumerWs.push(client);
        }
      });

      if (activeConsumerWs.length > 0) {
        const randomConsumer = activeConsumerWs[Math.floor(Math.random() * activeConsumerWs.length)];
        
        // Cache in simulation unacked list for mapping UI actions
        if (!simulation.queues[qName].unacked) simulation.queues[qName].unacked = [];
        simulation.queues[qName].unacked.push({ msg: incomingMsg, consumerId: randomConsumer.id });

        broadcast('message_delivered', {
          message: incomingMsg,
          queueName: qName,
          consumerId: randomConsumer.id
        });

        // Send to consumer
        sendToClient(randomConsumer, 'consume_message', { message: incomingMsg, queueName: qName });
      } else {
        // If no browser consumer, we reject or requeue
        broadcast('log', {
          source: 'rabbitmq',
          text: `⚠️ No visual consumers active for queue '${qName}'. Requeuing.`
        });
        realAmqpChannel.nack(msg, false, true);
        activeRealConsumers.delete(qName);
      }
    }, { noAck: false });
  } catch (err) {
    console.error(`Error setting up real consumer for queue ${qName}`, err);
    activeRealConsumers.delete(qName);
  }
}

// --- REST Endpoint to switch mode or get status ---
app.get('/api/status', (req, res) => {
  res.json({
    status: amqpStatus,
    url: amqpUrl ? amqpUrl.replace(/:[^@:]+@/, ':****@') : null, // Hide password
    topology: {
      exchanges: Object.keys(simulation.exchanges).map(k => simulation.exchanges[k]),
      queues: Object.keys(simulation.queues).map(k => ({
        name: simulation.queues[k].name,
        messagesCount: simulation.queues[k].messages.length,
        unackedCount: (simulation.queues[k].unacked || []).length
      })),
      bindings: simulation.bindings
    }
  });
});

app.post('/api/connect', async (req, res) => {
  const { url } = req.body;
  if (!url) return res.status(400).json({ error: "URL is required" });
  
  // Async connect
  connectToRealAMQP(url);
  res.json({ message: "Connecting..." });
});

app.post('/api/disconnect', async (req, res) => {
  if (realAmqpConnection) {
    try {
      await realAmqpChannel.close();
      await realAmqpConnection.close();
      handleAmqpDisconnect("Disconnected by user request.");
      res.json({ message: "Disconnected" });
    } catch (e) {
      res.status(500).json({ error: e.message });
    }
  } else {
    res.json({ message: "Already disconnected" });
  }
});

// --- WebSocket Event Router ---
let clientCounter = 0;
wss.on('connection', (ws) => {
  ws.id = `consumer_${++clientCounter}`;
  ws.subscribedQueues = new Set();
  
  broadcast('log', { source: 'system', text: `👤 Consumer client connected to websocket (ID: ${ws.id})` });
  
  // Send state to newly connected client
  sendToClient(ws, 'welcome', {
    clientId: ws.id,
    amqpStatus,
    amqpUrl: amqpUrl ? amqpUrl.replace(/:[^@:]+@/, ':****@') : null,
    topology: {
      exchanges: Object.keys(simulation.exchanges).map(k => simulation.exchanges[k]),
      queues: Object.keys(simulation.queues).map(k => ({
        name: simulation.queues[k].name,
        messages: simulation.queues[k].messages,
        unacked: simulation.queues[k].unacked || []
      })),
      bindings: simulation.bindings
    }
  });

  ws.on('message', async (messageStr) => {
    try {
      const { type, data } = JSON.parse(messageStr);
      
      switch (type) {
        case 'create_exchange': {
          const { name, exchangeType } = data;
          if (simulation.exchanges[name]) {
            return sendToClient(ws, 'error', { message: `Exchange '${name}' already exists.` });
          }
          simulation.exchanges[name] = { name, type: exchangeType, bindings: [] };
          
          broadcast('state_changed', {
            exchanges: Object.keys(simulation.exchanges).map(k => simulation.exchanges[k]),
            queues: Object.keys(simulation.queues).map(k => ({
              name: simulation.queues[k].name,
              messages: simulation.queues[k].messages,
              unacked: simulation.queues[k].unacked || []
            })),
            bindings: simulation.bindings
          });
          broadcast('log', { source: 'system', text: `🆕 Exchange '${name}' (${exchangeType}) created.` });

          // Synchronize to real RMQ if connected
          if (realAmqpChannel) {
            await realAmqpChannel.assertExchange(name, exchangeType, { durable: false });
          }
          break;
        }

        case 'delete_exchange': {
          const { name } = data;
          if (['', 'amq.direct', 'amq.fanout', 'amq.topic', 'amq.headers'].includes(name)) {
            return sendToClient(ws, 'error', { message: "Cannot delete default exchanges." });
          }
          delete simulation.exchanges[name];
          // Remove associated bindings
          simulation.bindings = simulation.bindings.filter(b => b.exchange !== name);

          broadcast('state_changed', {
            exchanges: Object.keys(simulation.exchanges).map(k => simulation.exchanges[k]),
            queues: Object.keys(simulation.queues).map(k => ({
              name: simulation.queues[k].name,
              messages: simulation.queues[k].messages,
              unacked: simulation.queues[k].unacked || []
            })),
            bindings: simulation.bindings
          });
          broadcast('log', { source: 'system', text: `🗑️ Exchange '${name}' deleted.` });

          if (realAmqpChannel) {
            await realAmqpChannel.deleteExchange(name);
          }
          break;
        }

        case 'create_queue': {
          const { name } = data;
          if (simulation.queues[name]) {
            return sendToClient(ws, 'error', { message: `Queue '${name}' already exists.` });
          }
          simulation.queues[name] = { name, messages: [], unacked: [] };
          
          broadcast('state_changed', {
            exchanges: Object.keys(simulation.exchanges).map(k => simulation.exchanges[k]),
            queues: Object.keys(simulation.queues).map(k => ({
              name: simulation.queues[k].name,
              messages: simulation.queues[k].messages,
              unacked: simulation.queues[k].unacked || []
            })),
            bindings: simulation.bindings
          });
          broadcast('log', { source: 'system', text: `🆕 Queue '${name}' created.` });

          if (realAmqpChannel) {
            await realAmqpChannel.assertQueue(name, { durable: false });
            setupRealQueueConsumer(name);
          }
          break;
        }

        case 'delete_queue': {
          const { name } = data;
          delete simulation.queues[name];
          simulation.bindings = simulation.bindings.filter(b => b.queue !== name);
          
          // Unsubscribe consumers
          wss.clients.forEach(client => {
            if (client.subscribedQueues) client.subscribedQueues.delete(name);
          });

          broadcast('state_changed', {
            exchanges: Object.keys(simulation.exchanges).map(k => simulation.exchanges[k]),
            queues: Object.keys(simulation.queues).map(k => ({
              name: simulation.queues[k].name,
              messages: simulation.queues[k].messages,
              unacked: simulation.queues[k].unacked || []
            })),
            bindings: simulation.bindings
          });
          broadcast('log', { source: 'system', text: `🗑️ Queue '${name}' deleted.` });

          if (realAmqpChannel) {
            await realAmqpChannel.deleteQueue(name);
            activeRealConsumers.delete(name);
          }
          break;
        }

        case 'bind_queue': {
          const { exchange, queue, routingKey, headers } = data;
          
          // Check duplicates
          const exists = simulation.bindings.some(b => 
            b.exchange === exchange && 
            b.queue === queue && 
            b.routingKey === routingKey &&
            JSON.stringify(b.headers || {}) === JSON.stringify(headers || {})
          );

          if (!exists) {
            simulation.bindings.push({ exchange, queue, routingKey, headers });
            broadcast('state_changed', {
              exchanges: Object.keys(simulation.exchanges).map(k => simulation.exchanges[k]),
              queues: Object.keys(simulation.queues).map(k => ({
                name: simulation.queues[k].name,
                messages: simulation.queues[k].messages,
                unacked: simulation.queues[k].unacked || []
              })),
              bindings: simulation.bindings
            });
            broadcast('log', { 
              source: 'system', 
              text: `🔗 Bound Queue '${queue}' to Exchange '${exchange}' with key '${routingKey || ''}'` 
            });

            if (realAmqpChannel) {
              const ex = simulation.exchanges[exchange];
              if (ex && ex.type === 'headers') {
                await realAmqpChannel.bindQueue(queue, exchange, '', headers);
              } else {
                await realAmqpChannel.bindQueue(queue, exchange, routingKey);
              }
            }
          }
          break;
        }

        case 'unbind_queue': {
          const { exchange, queue, routingKey, headers } = data;
          simulation.bindings = simulation.bindings.filter(b => 
            !(b.exchange === exchange && 
              b.queue === queue && 
              b.routingKey === routingKey &&
              JSON.stringify(b.headers || {}) === JSON.stringify(headers || {}))
          );

          broadcast('state_changed', {
            exchanges: Object.keys(simulation.exchanges).map(k => simulation.exchanges[k]),
            queues: Object.keys(simulation.queues).map(k => ({
              name: simulation.queues[k].name,
              messages: simulation.queues[k].messages,
              unacked: simulation.queues[k].unacked || []
            })),
            bindings: simulation.bindings
          });
          broadcast('log', { 
            source: 'system', 
            text: `🔗 Unbound Queue '${queue}' from Exchange '${exchange}' with key '${routingKey || ''}'` 
          });

          if (realAmqpChannel) {
            const ex = simulation.exchanges[exchange];
            if (ex && ex.type === 'headers') {
              await realAmqpChannel.unbindQueue(queue, exchange, '', headers);
            } else {
              await realAmqpChannel.unbindQueue(queue, exchange, routingKey);
            }
          }
          break;
        }

        case 'publish': {
          const { exchange, routingKey, payload, headers, properties } = data;
          const msg = {
            id: nextId(),
            exchange,
            routingKey,
            payload,
            headers: headers || {},
            properties: properties || {},
            timestamp: Date.now()
          };

          broadcast('publish_sent', { message: msg });
          broadcast('log', {
            source: 'producer',
            text: `📤 Published: ${JSON.stringify(payload)} to exchange '${exchange}' (key: '${routingKey}')`
          });

          if (realAmqpChannel) {
            // Real mode: Publish to RabbitMQ
            const buffer = Buffer.from(typeof payload === 'object' ? JSON.stringify(payload) : String(payload));
            const options = {
              messageId: msg.id,
              headers: msg.headers,
              ...msg.properties
            };
            realAmqpChannel.publish(exchange, routingKey, buffer, options);
          } else {
            // Simulated mode: Run simulated router after short delay (for animation sync)
            setTimeout(() => {
              routeMessage(msg);
            }, 800);
          }
          break;
        }

        case 'subscribe': {
          const { queue } = data;
          ws.subscribedQueues.add(queue);
          broadcast('log', { source: 'system', text: `👤 Consumer ${ws.id} subscribed to Queue '${queue}'` });
          
          // Deliver queued messages if any exist
          if (!realAmqpChannel) {
            dispatchToConsumer(queue);
          }
          break;
        }

        case 'unsubscribe': {
          const { queue } = data;
          ws.subscribedQueues.delete(queue);
          broadcast('log', { source: 'system', text: `👤 Consumer ${ws.id} unsubscribed from Queue '${queue}'` });
          break;
        }

        case 'ack': {
          const { messageId, queueName } = data;
          const queue = simulation.queues[queueName];
          if (!queue) return;

          // Find message in unacked queue list
          const index = (queue.unacked || []).findIndex(item => item.msg.id === messageId);
          if (index !== -1) {
            const { msg } = queue.unacked.splice(index, 1)[0];
            
            broadcast('message_acked', { messageId, queueName, consumerId: ws.id });
            broadcast('log', {
              source: 'simulation',
              text: `✅ Message ${messageId} ACKed by Consumer ${ws.id}.`
            });

            // If real mode, send ACK to RabbitMQ broker
            if (realAmqpChannel && msg.realMessageTag !== undefined) {
              // Note: We need a mapping to the real delivery tag
              try {
                // Find and acknowledge the actual message
                // In amqplib, we must acknowledge using the delivery tag on the channel it was received.
                // Since setupRealQueueConsumer runs on realAmqpChannel, we use it directly:
                realAmqpChannel.ack({ fields: { deliveryTag: msg.realMessageTag } });
                broadcast('log', {
                  source: 'rabbitmq',
                  text: `✅ Real AMQP: Message tag ${msg.realMessageTag} ACKed.`
                });
              } catch (err) {
                console.error("Real AMQP ACK Error:", err);
              }
            }
          }
          
          // Push any waiting messages
          if (!realAmqpChannel) {
            dispatchToConsumer(queueName);
          }
          break;
        }

        case 'nack': {
          const { messageId, queueName, requeue } = data;
          const queue = simulation.queues[queueName];
          if (!queue) return;

          const index = (queue.unacked || []).findIndex(item => item.msg.id === messageId);
          if (index !== -1) {
            const { msg } = queue.unacked.splice(index, 1)[0];
            
            broadcast('message_nacked', { messageId, queueName, consumerId: ws.id, requeue });
            broadcast('log', {
              source: 'simulation',
              text: `❌ Message ${messageId} NACKed by Consumer ${ws.id} (requeue: ${requeue}).`
            });

            if (requeue) {
              // Requeue at the front of the queue
              queue.messages.unshift(msg);
              broadcast('message_queued', { message: msg, queueName });
              
              if (!realAmqpChannel) {
                dispatchToConsumer(queueName);
              }
            }

            // Real RabbitMQ nack
            if (realAmqpChannel && msg.realMessageTag !== undefined) {
              try {
                realAmqpChannel.nack({ fields: { deliveryTag: msg.realMessageTag } }, false, requeue);
                broadcast('log', {
                  source: 'rabbitmq',
                  text: `❌ Real AMQP: Message tag ${msg.realMessageTag} NACKed (requeue: ${requeue}).`
                });
              } catch (err) {
                console.error("Real AMQP NACK Error:", err);
              }
            }
          }
          break;
        }
      }
    } catch (err) {
      console.error("Error processing ws message:", err);
      sendToClient(ws, 'error', { message: "Internal server error processing payload." });
    }
  });

  ws.on('close', () => {
    broadcast('log', { source: 'system', text: `👤 Consumer client disconnected (ID: ${ws.id})` });
    // Remove client from subscriptions
    ws.subscribedQueues.clear();
    
    // Requeue any unacked messages this consumer had
    Object.keys(simulation.queues).forEach(qName => {
      const queue = simulation.queues[qName];
      if (queue.unacked) {
        const toRequeue = [];
        queue.unacked = queue.unacked.filter(item => {
          if (item.consumerId === ws.id) {
            toRequeue.push(item.msg);
            return false;
          }
          return true;
        });

        toRequeue.forEach(msg => {
          queue.messages.unshift(msg); // Put back
          broadcast('message_queued', { message: msg, queueName: qName });
          broadcast('log', {
            source: 'simulation',
            text: `🔄 Requeued message ${msg.id} because Consumer ${ws.id} disconnected before ACK.`
          });
          
          if (realAmqpChannel && msg.realMessageTag !== undefined) {
            try {
              realAmqpChannel.nack({ fields: { deliveryTag: msg.realMessageTag } }, false, true);
            } catch (err) {
              console.error("Error nacking on consumer disconnect", err);
            }
          }
        });

        if (toRequeue.length > 0 && !realAmqpChannel) {
          dispatchToConsumer(qName);
        }
      }
    });
  });
});

// Start the server
server.listen(PORT, () => {
  console.log(`Server is running on http://localhost:${PORT}`);
  
  // If AMQP URL was provided in environment, connect to it
  if (amqpUrl) {
    connectToRealAMQP(amqpUrl);
  }
});
