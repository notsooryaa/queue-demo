// --- App State ---
let ws = null;
let clientId = null;
let currentMode = 'simulated'; // 'simulated' | 'real'
let topology = { exchanges: [], queues: [], bindings: [] };
let activeTab = 'tabCode';
let activeExplainerTab = 'exExchanges';

// DOM Elements Cache
const modeBadge = document.getElementById('modeBadge');
const modeText = modeBadge.querySelector('.mode-text');
const rmqUrlInput = document.getElementById('rmqUrlInput');
const connectBtn = document.getElementById('connectBtn');
const disconnectBtn = document.getElementById('disconnectBtn');
const logConsole = document.getElementById('logConsole');

const exNameInput = document.getElementById('exName');
const exTypeSelect = document.getElementById('exType');
const exchangeForm = document.getElementById('exchangeForm');

const queueNameInput = document.getElementById('queueName');
const queueForm = document.getElementById('queueForm');

const bindExchangeSelect = document.getElementById('bindExchange');
const bindQueueSelect = document.getElementById('bindQueue');
const bindRoutingKeyInput = document.getElementById('bindRoutingKey');
const bindHeadersTextarea = document.getElementById('bindHeaders');
const bindingForm = document.getElementById('bindingForm');
const routingKeyGroup = document.getElementById('routingKeyGroup');
const headersGroup = document.getElementById('headersGroup');

const pubExchangeSelect = document.getElementById('pubExchange');
const pubRoutingKeyInput = document.getElementById('pubRoutingKey');
const pubMessageTextarea = document.getElementById('pubMessage');
const pubHeadersInput = document.getElementById('pubHeaders');
const publishForm = document.getElementById('publishForm');

const exchangeList = document.getElementById('exchangeList');
const queueList = document.getElementById('queueList');
const consumerList = document.getElementById('consumerList');
const canvasConnections = document.getElementById('canvasConnections');
const canvasContainer = document.getElementById('canvasContainer');

const codeViewer = document.getElementById('codeViewer');
const codeExplanation = document.getElementById('codeExplanation');
const copyCodeBtn = document.getElementById('copyCodeBtn');

// Modal Elements
const ackModal = document.getElementById('ackModal');
const modalConsumerId = document.getElementById('modalConsumerId');
const inspectMsgId = document.getElementById('inspectMsgId');
const inspectExchange = document.getElementById('inspectExchange');
const inspectKey = document.getElementById('inspectKey');
const inspectHeaders = document.getElementById('inspectHeaders');
const inspectPayload = document.getElementById('inspectPayload');
const ackActionBtn = document.getElementById('ackActionBtn');
const nackRequeueActionBtn = document.getElementById('nackRequeueActionBtn');
const nackDiscardActionBtn = document.getElementById('nackDiscardActionBtn');
const modalClose = document.getElementById('modalClose');

// --- WebSocket Setup ---
function initWebSocket() {
  const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
  const host = window.location.host;
  
  ws = new WebSocket(`${protocol}//${host}`);

  ws.onopen = () => {
    addLog('system', '🔌 Connected to Sandbox Server');
  };

  ws.onmessage = (event) => {
    const packet = JSON.parse(event.data);
    handleServerEvent(packet.type, packet.data);
  };

  ws.onclose = () => {
    addLog('system', '❌ WebSocket connection lost. Reconnecting in 3s...');
    setTimeout(initWebSocket, 3000);
  };

  ws.onerror = (err) => {
    console.error('WS Error:', err);
  };
}

// --- WebSocket Event Router ---
function handleServerEvent(type, data) {
  switch (type) {
    case 'welcome':
      clientId = data.clientId;
      updateAmqpStatus(data.amqpStatus, data.amqpUrl);
      updateTopology(data.topology);
      addLog('system', `👋 Session active. Consumer ID: ${clientId}`);
      break;

    case 'amqp_status':
      updateAmqpStatus(data.status, data.url);
      break;

    case 'state_changed':
      updateTopology(data);
      break;

    case 'log':
      addLog(data.source, data.text);
      break;

    case 'publish_sent':
      animatePublish(data.message);
      break;

    case 'routing_miss':
      addLog('rabbitmq', `⚠️ Message ${data.message.id} missed routing logic: ${data.reason}`);
      break;

    case 'message_queued':
      // Update queue message count locally
      updateQueueCount(data.queueName, 1);
      animateEnqueue(data.message, data.queueName);
      break;

    case 'message_delivered':
      updateQueueCount(data.queueName, -1);
      animateDelivery(data.message, data.queueName, data.consumerId);
      break;

    case 'consume_message':
      showAckModal(data.message, data.queueName);
      break;

    case 'message_acked':
      addLog('system', `✅ Message ${data.messageId} acknowledged and discarded from '${data.queueName}'`);
      break;

    case 'message_nacked':
      addLog('system', `❌ Message ${data.messageId} NACKed (requeued: ${data.requeue})`);
      break;

    case 'error':
      alert(`AMQP Error: ${data.message}`);
      break;
  }
}

// --- Mode Connection Actions ---
connectBtn.addEventListener('click', () => {
  const url = rmqUrlInput.value.trim();
  if (!url) {
    alert("Please provide a valid AMQP connection URL.");
    return;
  }
  fetch('/api/connect', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ url })
  });
});

disconnectBtn.addEventListener('click', () => {
  fetch('/api/disconnect', { method: 'POST' });
});

function updateAmqpStatus(status, url) {
  currentMode = (status === 'connected') ? 'real' : 'simulated';
  
  if (status === 'connected') {
    modeBadge.className = 'mode-badge real';
    modeText.textContent = `Real Mode: Connected`;
    rmqUrlInput.value = url || '';
    rmqUrlInput.disabled = true;
    connectBtn.classList.add('hidden');
    disconnectBtn.classList.remove('hidden');
  } else if (status === 'connecting') {
    modeBadge.className = 'mode-badge simulated';
    modeText.textContent = `Connecting...`;
    rmqUrlInput.disabled = true;
    connectBtn.disabled = true;
  } else {
    modeBadge.className = 'mode-badge simulated';
    modeText.textContent = `Simulation Mode`;
    rmqUrlInput.disabled = false;
    connectBtn.disabled = false;
    connectBtn.classList.remove('hidden');
    disconnectBtn.classList.add('hidden');
  }
}

// --- DOM Rendering & Topology Manager ---
function updateTopology(newTopology) {
  topology = newTopology;
  
  // Render dropdowns
  populateDropdown(bindExchangeSelect, topology.exchanges, 'name', 'name');
  populateDropdown(bindQueueSelect, topology.queues, 'name', 'name');
  populateDropdown(pubExchangeSelect, topology.exchanges, 'name', 'name', { includeDefault: true });

  // Render Exchange List
  exchangeList.innerHTML = '';
  topology.exchanges.forEach(ex => {
    const isDefault = ex.name === '';
    const displayName = isDefault ? 'Default Exchange' : ex.name;
    const typeLabel = isDefault ? 'direct' : ex.type;
    
    const div = document.createElement('div');
    div.className = `node exchange-node ${isDefault ? 'default-exchange' : ''}`;
    div.id = `node-ex-${ex.name.replace(/\./g, '_')}`;
    div.dataset.name = ex.name;
    div.innerHTML = `
      <div class="node-icon">${isDefault ? '⚙️' : '🔀'}</div>
      <div class="node-info">
        <h4>${displayName}</h4>
        <p>${typeLabel.toUpperCase()}</p>
      </div>
      ${!isDefault ? `<button class="node-action" onclick="deleteExchange(event, '${ex.name}')">&times;</button>` : ''}
    `;
    div.addEventListener('click', () => showExchangeCode(ex));
    exchangeList.appendChild(div);
  });

  // Render Queue List
  queueList.innerHTML = '';
  topology.queues.forEach(q => {
    const msgCount = q.messages ? q.messages.length : (q.messagesCount || 0);
    const div = document.createElement('div');
    div.className = 'node queue-node';
    div.id = `node-q-${q.name.replace(/\./g, '_')}`;
    div.dataset.name = q.name;
    div.innerHTML = `
      <div class="node-icon">📥</div>
      <div class="node-info">
        <h4>${q.name}</h4>
        <p>Messages: <span class="q-count">${msgCount}</span></p>
      </div>
      <div class="queue-badge">${msgCount}</div>
      <button class="node-action" onclick="deleteQueue(event, '${q.name}')">&times;</button>
    `;
    div.addEventListener('click', () => showQueueCode(q));
    queueList.appendChild(div);
  });

  // Render Consumer List
  consumerList.innerHTML = '';
  // Standard Consumer in browser (clientId)
  if (clientId) {
    const div = document.createElement('div');
    div.className = 'node consumer-node active-client';
    div.id = `node-c-${clientId}`;
    div.innerHTML = `
      <div class="node-icon">👤</div>
      <div class="node-info">
        <h4>Demo Browser Worker</h4>
        <p>${clientId} (Self)</p>
      </div>
    `;
    
    // Add subsciptions toggler
    const subContainer = document.createElement('div');
    subContainer.className = 'consumer-subs-list';
    topology.queues.forEach(q => {
      // Find out if browser consumer is subscribed
      // For simulated, check state on WS or simulation
      // We will allow toggle checkbox
      const label = document.createElement('label');
      label.className = 'sub-toggle-label';
      
      const isSubbed = ws && ws.subscribedQueues && ws.subscribedQueues.has(q.name);
      
      label.innerHTML = `
        <input type="checkbox" ${isSubbed ? 'checked' : ''} onchange="toggleSubscription(this, '${q.name}')">
        <span>Consume '${q.name}'</span>
      `;
      subContainer.appendChild(label);
    });
    
    div.appendChild(subContainer);
    consumerList.appendChild(div);
  }

  // Redraw path connections
  setTimeout(renderConnections, 100);
}

function populateDropdown(selectElement, items, textKey, valueKey, options = {}) {
  const currentVal = selectElement.value;
  selectElement.innerHTML = '';
  
  if (options.includeDefault) {
    const opt = document.createElement('option');
    opt.value = '';
    opt.textContent = '(AMQP Default / Direct)';
    selectElement.appendChild(opt);
  }

  items.forEach(item => {
    if (item[valueKey] === '') return; // Skip default since we custom render it
    const opt = document.createElement('option');
    opt.value = item[valueKey];
    opt.textContent = item[textKey];
    selectElement.appendChild(opt);
  });

  // Restore previous selection if possible
  selectElement.value = currentVal;
}

// Toggle exchange headers field
exTypeSelect.addEventListener('change', () => {
  if (exTypeSelect.value === 'headers') {
    // If headers exchange binding, update forms
    headersGroup.classList.remove('hidden');
    routingKeyGroup.classList.add('hidden');
  } else {
    headersGroup.classList.add('hidden');
    routingKeyGroup.classList.remove('hidden');
  }
});

// Update sub-form fields based on selected exchange for binding
bindExchangeSelect.addEventListener('change', () => {
  const selectedEx = topology.exchanges.find(ex => ex.name === bindExchangeSelect.value);
  if (selectedEx && selectedEx.type === 'headers') {
    headersGroup.classList.remove('hidden');
    routingKeyGroup.classList.add('hidden');
  } else {
    headersGroup.classList.add('hidden');
    routingKeyGroup.classList.remove('hidden');
  }
});

// --- Node API operations ---
function deleteExchange(event, name) {
  event.stopPropagation();
  if (confirm(`Delete exchange '${name}'?`)) {
    sendPacket('delete_exchange', { name });
  }
}

function deleteQueue(event, name) {
  event.stopPropagation();
  if (confirm(`Delete queue '${name}'?`)) {
    sendPacket('delete_queue', { name });
  }
}

function toggleSubscription(checkbox, queueName) {
  if (checkbox.checked) {
    if (!ws.subscribedQueues) ws.subscribedQueues = new Set();
    ws.subscribedQueues.add(queueName);
    sendPacket('subscribe', { queue: queueName });
  } else {
    if (ws.subscribedQueues) ws.subscribedQueues.delete(queueName);
    sendPacket('unsubscribe', { queue: queueName });
  }
  showConsumerCode(queueName, checkbox.checked);
}

function updateQueueCount(queueName, delta) {
  const qDiv = document.querySelector(`.node.queue-node[data-name="${queueName}"]`);
  if (qDiv) {
    const badge = qDiv.querySelector('.queue-badge');
    const textSpan = qDiv.querySelector('.q-count');
    let currentVal = parseInt(badge.textContent) || 0;
    currentVal = Math.max(0, currentVal + delta);
    badge.textContent = currentVal;
    textSpan.textContent = currentVal;

    // Trigger pulse micro-animation
    qDiv.classList.add('pulse');
    setTimeout(() => qDiv.classList.remove('pulse'), 400);
  }
}

// --- Drawing Connection Paths (SVG Curves) ---
function renderConnections() {
  canvasConnections.innerHTML = '';
  const containerRect = canvasContainer.getBoundingClientRect();

  // Helper to get coordinates of a DOM node connector relative to the canvas container
  function getConnector(elementId, side) {
    const el = document.getElementById(elementId);
    if (!el) return null;
    const rect = el.getBoundingClientRect();
    
    const x = (side === 'left') ? (rect.left - containerRect.left) : (rect.right - containerRect.left);
    const y = rect.top - containerRect.top + (rect.height / 2);
    return { x, y };
  }

  // Draw Producer -> Exchange connections
  const producerConn = getConnector('nodeProducer', 'right');
  if (producerConn) {
    topology.exchanges.forEach(ex => {
      const exId = `node-ex-${ex.name.replace(/\./g, '_')}`;
      const exConn = getConnector(exId, 'left');
      if (exConn) {
        drawBezierCurve(producerConn, exConn, 'flow-path active', `prod-to-${ex.name}`);
      }
    });
  }

  // Draw Exchange -> Queue connections based on active bindings
  topology.bindings.forEach(binding => {
    const exId = `node-ex-${binding.exchange.replace(/\./g, '_')}`;
    const qId = `node-q-${binding.queue.replace(/\./g, '_')}`;
    
    const exConn = getConnector(exId, 'right');
    const qConn = getConnector(qId, 'left');
    
    if (exConn && qConn) {
      const label = binding.routingKey || (binding.headers ? JSON.stringify(binding.headers) : '');
      const pathId = `ex-${binding.exchange}-to-q-${binding.queue}-${label.replace(/[^a-zA-Z0-9]/g, '_')}`;
      drawBezierCurve(exConn, qConn, 'flow-path', pathId, label);
    }
  });

  // Draw Queue -> Consumer connections
  if (clientId) {
    topology.queues.forEach(q => {
      // Draw if active browser worker is subscribed
      const isSubscribed = ws && ws.subscribedQueues && ws.subscribedQueues.has(q.name);
      if (isSubscribed) {
        const qId = `node-q-${q.name.replace(/\./g, '_')}`;
        const cId = `node-c-${clientId}`;
        
        const qConn = getConnector(qId, 'right');
        const cConn = getConnector(cId, 'left');
        
        if (qConn && cConn) {
          drawBezierCurve(qConn, cConn, 'flow-path active', `q-${q.name}-to-c-${clientId}`);
        }
      }
    });
  }
}

function drawBezierCurve(start, end, className, id, label = '') {
  const path = document.createElementNS('http://www.w3.org/2000/svg', 'path');
  
  // Control points calculation for nice smooth S-curve
  const controlOffset = Math.abs(end.x - start.x) * 0.5;
  const cp1x = start.x + controlOffset;
  const cp1y = start.y;
  const cp2x = end.x - controlOffset;
  const cp2y = end.y;
  
  const d = `M ${start.x} ${start.y} C ${cp1x} ${cp1y}, ${cp2x} ${cp2y}, ${end.x} ${end.y}`;
  
  path.setAttribute('d', d);
  path.setAttribute('class', className);
  path.setAttribute('id', id);
  canvasConnections.appendChild(path);

  // Draw label text on path if specified
  if (label) {
    const text = document.createElementNS('http://www.w3.org/2000/svg', 'text');
    const textPath = document.createElementNS('http://www.w3.org/2000/svg', 'textPath');
    
    textPath.setAttributeNS('http://www.w3.org/1999/xlink', 'href', `#${id}`);
    textPath.setAttribute('startOffset', '50%');
    textPath.setAttribute('text-anchor', 'middle');
    textPath.textContent = label.length > 20 ? label.slice(0, 17) + '...' : label;
    
    text.appendChild(textPath);
    text.setAttribute('fill', 'var(--color-text-muted)');
    text.setAttribute('font-size', '10px');
    text.setAttribute('font-weight', '500');
    text.setAttribute('dy', '-5');
    canvasConnections.appendChild(text);
  }
}

// --- Particle Flow Animations ---
function animatePublish(msg) {
  // Find connection from Producer to exchange
  const ex = msg.exchange;
  const pathId = `prod-to-${ex}`;
  const path = document.getElementById(pathId);
  
  if (path) {
    createParticle(path, 'var(--color-producer)');
  }
}

function animateEnqueue(msg, queueName) {
  // Find path Exchange -> Queue. We might have multiple bindings, match routing key
  const ex = msg.exchange;
  
  // Find matching binding paths
  const paths = Array.from(canvasConnections.querySelectorAll('path'))
    .filter(p => p.id.startsWith(`ex-${ex}-to-q-${queueName}-`));

  if (paths.length > 0) {
    paths.forEach(path => {
      createParticle(path, 'var(--color-exchange)');
    });
  } else if (ex === '') {
    // Default exchange (direct virtual routing line)
    // Draw temporary connection line to run particle if no binding exists
    const exId = `node-ex-`;
    const qId = `node-q-${queueName.replace(/\./g, '_')}`;
    
    const exEl = document.getElementById(exId);
    const qEl = document.getElementById(qId);
    if (exEl && qEl) {
      // Just temporarily draw and slide particle
      const containerRect = canvasContainer.getBoundingClientRect();
      const exRect = exEl.getBoundingClientRect();
      const qRect = qEl.getBoundingClientRect();
      
      const start = { x: exRect.right - containerRect.left, y: exRect.top - containerRect.top + exRect.height/2 };
      const end = { x: qRect.left - containerRect.left, y: qRect.top - containerRect.top + qRect.height/2 };
      
      const tempPath = document.createElementNS('http://www.w3.org/2000/svg', 'path');
      const d = `M ${start.x} ${start.y} C ${(start.x+end.x)/2} ${start.y}, ${(start.x+end.x)/2} ${end.y}, ${end.x} ${end.y}`;
      tempPath.setAttribute('d', d);
      canvasConnections.appendChild(tempPath);
      createParticle(tempPath, 'var(--color-exchange)', () => {
        canvasConnections.removeChild(tempPath);
      });
    }
  }
}

function animateDelivery(msg, queueName, consumerId) {
  const pathId = `q-${queueName}-to-c-${consumerId}`;
  const path = document.getElementById(pathId);
  if (path) {
    createParticle(path, 'var(--color-consumer)');
  }
}

function createParticle(pathElement, color, onComplete = null) {
  const d = pathElement.getAttribute('d');
  
  // Create HTML div overlay particle
  const particle = document.createElement('div');
  particle.className = 'message-particle';
  particle.style.position = 'absolute';
  particle.style.top = '0';
  particle.style.left = '0';
  particle.style.width = '10px';
  particle.style.height = '10px';
  particle.style.borderRadius = '50%';
  particle.style.backgroundColor = color;
  particle.style.boxShadow = `0 0 10px ${color}, 0 0 20px ${color}`;
  particle.style.zIndex = '50';
  
  // Use offset-path to move particle along SVG curve
  particle.style.offsetPath = `path('${d}')`;
  
  canvasContainer.appendChild(particle);
  
  // Remove after animation completes
  particle.addEventListener('animationend', () => {
    particle.remove();
    if (onComplete) onComplete();
  });
}

// --- Terminal Logs Console ---
function addLog(source, text) {
  const line = document.createElement('div');
  line.className = `log-line ${source}-log`;
  
  const timestamp = new Date().toLocaleTimeString();
  line.innerHTML = `<span style="color: #64748b">[${timestamp}]</span> <strong>[${source}]</strong> ${text}`;
  
  logConsole.appendChild(line);
  logConsole.scrollTop = logConsole.scrollHeight;

  // Max 100 logs
  while (logConsole.childElementCount > 100) {
    logConsole.removeChild(logConsole.firstChild);
  }
}

document.getElementById('clearLogsBtn').addEventListener('click', () => {
  logConsole.innerHTML = '';
});

// --- Dynamic Code Preview Console ---
function showExchangeCode(exchange) {
  const isDefault = exchange.name === '';
  const cleanName = isDefault ? '""' : `'${exchange.name}'`;
  
  codeExplanation.innerHTML = `This demonstrates how to declare (assert) an exchange using the <code>amqplib</code> channel. Asserting an exchange is idempotent: if it doesn't exist, it's created; if it does, the connection verified.`;
  
  if (isDefault) {
    codeViewer.innerHTML = `// The default exchange is pre-declared by RabbitMQ
// It is a direct exchange with no name
// You cannot declare or delete it.

// To publish to the default exchange:
channel.publish('', routingKey, Buffer.from(message));`;
    return;
  }

  codeViewer.innerHTML = `const amqp = require('amqplib');

async function declareExchange() {
  const conn = await amqp.connect('${currentMode === 'real' ? rmqUrlInput.value || 'amqp://localhost' : 'amqp://localhost'}');
  const channel = await conn.createChannel();
  
  const exchangeName = ${cleanName};
  const type = '${exchange.type}';
  
  // Assert exchange (creates if not exists)
  await channel.assertExchange(exchangeName, type, {
    durable: false // transient for sandbox demo
  });
  
  console.log(\`Exchange \${exchangeName} declared.\`);
}`;
}

function showQueueCode(queue) {
  codeExplanation.innerHTML = `This displays how to assert a queue. Like exchanges, queues are asserted so that worker consumer clients can guarantee that the queue buffers exist in RabbitMQ before binding or listening.`;
  codeViewer.innerHTML = `const amqp = require('amqplib');

async function declareQueue() {
  const conn = await amqp.connect('${currentMode === 'real' ? rmqUrlInput.value || 'amqp://localhost' : 'amqp://localhost'}');
  const channel = await conn.createChannel();
  
  const queueName = '${queue.name}';
  
  // Assert queue (creates if not exists)
  const qInfo = await channel.assertQueue(queueName, {
    durable: false // transient for sandbox demo
  });
  
  console.log(\`Queue \${qInfo.queue} ready. Messages count: \${qInfo.messageCount}\`);
}`;
}

function showConsumerCode(queueName, active) {
  codeExplanation.innerHTML = `This script runs a message Consumer. It registers a listener with <code>channel.consume()</code>. Standard practice is to set <code>noAck: false</code>, requiring the worker to send a <code>channel.ack(msg)</code> once processing finishes.`;
  
  if (!active) {
    codeViewer.innerHTML = `// Select the checkbox "Consume '${queueName}'" to start the worker
// and view the live channel consumer logic.`;
    return;
  }

  codeViewer.innerHTML = `const amqp = require('amqplib');

async function startConsumer() {
  const conn = await amqp.connect('${currentMode === 'real' ? rmqUrlInput.value || 'amqp://localhost' : 'amqp://localhost'}');
  const channel = await conn.createChannel();
  
  const queueName = '${queueName}';
  
  console.log(\`Waiting for messages in \${queueName}...\`);
  
  // Consume message callback
  await channel.consume(queueName, (msg) => {
    if (msg !== null) {
      console.log(\`[Received]: \${msg.content.toString()}\`);
      
      // Perform task logic ...
      
      // Acknowledge receipt (Deletes message from queue)
      channel.ack(msg);
    }
  }, {
    noAck: false // Force worker to acknowledge manually
  });
}`;
}

// Trigger copying code
copyCodeBtn.addEventListener('click', () => {
  navigator.clipboard.writeText(codeViewer.textContent)
    .then(() => {
      const originalSvg = copyCodeBtn.innerHTML;
      copyCodeBtn.innerHTML = `<span style="font-size: 10px; color: var(--color-producer)">Copied!</span>`;
      setTimeout(() => copyCodeBtn.innerHTML = originalSvg, 1500);
    })
    .catch(err => console.error("Clipboard copy failed:", err));
});

// Tab Handlers
document.querySelectorAll('.tab-btn').forEach(btn => {
  btn.addEventListener('click', () => {
    document.querySelectorAll('.tab-btn').forEach(b => b.classList.remove('active'));
    document.querySelectorAll('.tab-pane').forEach(p => p.classList.remove('active'));
    
    btn.classList.add('active');
    document.getElementById(btn.dataset.tab).classList.add('active');
  });
});

// Explainer Tabs Handlers
document.querySelectorAll('.explainer-tab').forEach(tab => {
  tab.addEventListener('click', () => {
    document.querySelectorAll('.explainer-tab').forEach(t => t.classList.remove('active'));
    document.querySelectorAll('.explainer-pane').forEach(p => p.classList.remove('active'));
    
    tab.classList.add('active');
    document.getElementById(tab.dataset.ex).classList.add('active');
  });
});

// --- Modal Consumer ACK Handlers ---
let currentInspectedMsg = null;
let currentInspectedQueue = null;

function showAckModal(msg, queueName) {
  currentInspectedMsg = msg;
  currentInspectedQueue = queueName;

  modalConsumerId.textContent = clientId;
  inspectMsgId.textContent = msg.id;
  inspectExchange.textContent = msg.exchange === '' ? '(Default)' : msg.exchange;
  inspectKey.textContent = msg.routingKey || '(none)';
  
  inspectHeaders.textContent = JSON.stringify(msg.headers || {}, null, 2);
  
  if (typeof msg.payload === 'object') {
    inspectPayload.textContent = JSON.stringify(msg.payload, null, 2);
  } else {
    inspectPayload.textContent = String(msg.payload);
  }

  ackModal.classList.remove('hidden');
}

function hideAckModal() {
  ackModal.classList.add('hidden');
  currentInspectedMsg = null;
  currentInspectedQueue = null;
}

modalClose.addEventListener('click', hideAckModal);

ackActionBtn.addEventListener('click', () => {
  if (currentInspectedMsg) {
    sendPacket('ack', {
      messageId: currentInspectedMsg.id,
      queueName: currentInspectedQueue
    });
    hideAckModal();
  }
});

nackRequeueActionBtn.addEventListener('click', () => {
  if (currentInspectedMsg) {
    sendPacket('nack', {
      messageId: currentInspectedMsg.id,
      queueName: currentInspectedQueue,
      requeue: true
    });
    hideAckModal();
  }
});

nackDiscardActionBtn.addEventListener('click', () => {
  if (currentInspectedMsg) {
    sendPacket('nack', {
      messageId: currentInspectedMsg.id,
      queueName: currentInspectedQueue,
      requeue: false
    });
    hideAckModal();
  }
});

// --- Form Submissions ---
exchangeForm.addEventListener('submit', () => {
  const name = exNameInput.value.trim();
  const type = exTypeSelect.value;
  if (!name) return;

  sendPacket('create_exchange', { name, exchangeType: type });
  
  // Show code preview
  showExchangeCode({ name, type });
  exNameInput.value = '';
});

queueForm.addEventListener('submit', () => {
  const name = queueNameInput.value.trim();
  if (!name) return;

  sendPacket('create_queue', { name });
  showQueueCode({ name });
  queueNameInput.value = '';
});

bindingForm.addEventListener('submit', () => {
  const exchange = bindExchangeSelect.value;
  const queue = bindQueueSelect.value;
  const routingKey = bindRoutingKeyInput.value.trim();
  let headers = null;

  const ex = topology.exchanges.find(e => e.name === exchange);
  if (ex && ex.type === 'headers') {
    try {
      headers = JSON.parse(bindHeadersTextarea.value.trim() || '{}');
    } catch (e) {
      alert("Invalid JSON format for binding headers!");
      return;
    }
  }

  sendPacket('bind_queue', { exchange, queue, routingKey, headers });
  
  // Update code preview to show bind code
  codeExplanation.innerHTML = `This explains how to bind a queue to an exchange. The exchange will use this binding (and optional routing/binding key) to direct messages.`;
  codeViewer.innerHTML = `const amqp = require('amqplib');

async function bindQueue() {
  const conn = await amqp.connect('${currentMode === 'real' ? rmqUrlInput.value || 'amqp://localhost' : 'amqp://localhost'}');
  const channel = await conn.createChannel();
  
  const exchange = '${exchange}';
  const queue = '${queue}';
  const routingKey = '${routingKey || ''}';
  
  // Create binding
  await channel.bindQueue(queue, exchange, routingKey, ${headers ? JSON.stringify(headers) : 'undefined'});
  
  console.log(\`Queue \${queue} bound to exchange \${exchange}.\`);
}`;
  
  bindRoutingKeyInput.value = '';
  bindHeadersTextarea.value = '';
});

publishForm.addEventListener('submit', () => {
  const exchange = pubExchangeSelect.value;
  const routingKey = pubRoutingKeyInput.value.trim();
  const messageText = pubMessageTextarea.value.trim();
  let headers = null;

  try {
    headers = pubHeadersInput.value.trim() ? JSON.parse(pubHeadersInput.value.trim()) : null;
  } catch (e) {
    alert("Invalid JSON format for message headers!");
    return;
  }

  let payload = messageText;
  try {
    payload = JSON.parse(messageText);
  } catch (e) {
    // Keep as string
  }

  sendPacket('publish', { exchange, routingKey, payload, headers });

  // Update code preview to show publish code
  codeExplanation.innerHTML = `This displays how to publish a message. Remember: you ALWAYS publish to an exchange, never a queue directly (the default exchange is empty string <code>""</code>).`;
  codeViewer.innerHTML = `const amqp = require('amqplib');

async function publishMessage() {
  const conn = await amqp.connect('${currentMode === 'real' ? rmqUrlInput.value || 'amqp://localhost' : 'amqp://localhost'}');
  const channel = await conn.createChannel();
  
  const exchange = '${exchange}';
  const routingKey = '${routingKey}';
  const content = Buffer.from(${typeof payload === 'object' ? JSON.stringify(JSON.stringify(payload)) : `'${payload}'`});
  
  // Publish options
  const options = {
    messageId: 'msg_${Date.now()}',
    headers: ${headers ? JSON.stringify(headers) : 'undefined'}
  };
  
  channel.publish(exchange, routingKey, content, options);
  
  console.log('Message sent.');
}`;
});

// --- Demo Scenario Reloader ---
document.getElementById('resetDemoBtn').addEventListener('click', () => {
  if (confirm("Reset layout and load the standard 'Microservices Logger' scenario?")) {
    setupLoggerDemo();
  }
});

document.getElementById('clearTopologyBtn').addEventListener('click', () => {
  if (confirm("Delete all non-default exchanges and queues?")) {
    clearTopology();
  }
});

function sendPacket(type, data) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify({ type, data }));
  }
}

function clearTopology() {
  // Delete custom queues
  topology.queues.forEach(q => {
    sendPacket('delete_queue', { name: q.name });
  });
  // Delete custom exchanges
  topology.exchanges.forEach(ex => {
    if (ex.name !== '' && !ex.name.startsWith('amq.')) {
      sendPacket('delete_exchange', { name: ex.name });
    }
  });
}

function setupLoggerDemo() {
  clearTopology();
  
  setTimeout(() => {
    // Declare logs exchange
    sendPacket('create_exchange', { name: 'amq.topic', exchangeType: 'topic' }); // (already default, but good to focus)
    sendPacket('create_exchange', { name: 'logs-exchange', exchangeType: 'topic' });
    
    // Declare queues
    sendPacket('create_queue', { name: 'critical-alerts' });
    sendPacket('create_queue', { name: 'all-logs' });
    
    // Create bindings
    setTimeout(() => {
      sendPacket('bind_queue', { exchange: 'logs-exchange', queue: 'critical-alerts', routingKey: '*.error', headers: null });
      sendPacket('bind_queue', { exchange: 'logs-exchange', queue: 'all-logs', routingKey: '#', headers: null });
      
      // Auto-subscribe the client consumer to critical-alerts queue to demonstrate manual ack
      setTimeout(() => {
        const checkbox = document.querySelector(`.sub-toggle-label input`);
        if (checkbox) {
          checkbox.checked = true;
          toggleSubscription(checkbox, 'critical-alerts');
        }
      }, 500);

      // Prepopulate publish form
      pubExchangeSelect.value = 'logs-exchange';
      pubRoutingKeyInput.value = 'payment.error';
      pubMessageTextarea.value = '{"code": 500, "message": "Database transaction failed", "service": "payment-api"}';
      
      addLog('system', "💡 Demo Scenario Loaded: Published logs to 'logs-exchange' matching '*.error' will route to both queues. General logs matching '#' will only route to 'all-logs'.");
    }, 300);
  }, 200);
}

// Draw paths when window size changes
window.addEventListener('resize', renderConnections);

// --- Initialization ---
initWebSocket();
setTimeout(setupLoggerDemo, 1000); // Load default scenario on load
