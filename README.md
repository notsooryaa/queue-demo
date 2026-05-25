# RabbitMQ Interactive Learning Sandbox

Welcome to the **RabbitMQ Interactive Learning Sandbox**! This workspace is designed as a visual, real-time tool to help you master the key architectural concepts of RabbitMQ, including Exchanges (Direct, Fanout, Topic, Headers), Queues, Bindings, and Consumer Acknowledgements (ACK/NACK).

The application runs in two modes:
1. **Simulation Mode (Default)**: Runs an in-memory RabbitMQ broker simulation inside the Node.js server. **No installation required!** You can start the server immediately, open the dashboard in your browser, and watch messages route, enqueue, and get consumed interactively.
2. **Real AMQP Mode**: Connects the dashboard and visualizer to a live RabbitMQ server (e.g., a free instance on CloudAMQP or a local installation). This maps real AMQP events directly to the visual flow animations in your browser!

---

## 🚀 Quick Start (Running the Visual Sandbox)

### 1. Install Dependencies
Run the following command in the project root:
```bash
npm install
```

### 2. Start the Server
Start the Node.js server:
```bash
npm start
```
This runs the application on **[http://localhost:3000](http://localhost:3000)**.

### 3. Open the Sandbox Dashboard
Open your web browser and go to `http://localhost:3000`. You will be greeted by a dark-mode interactive console with a preloaded logger demo scenario:
- **Exchanges Column**: Displays declared exchanges (like `logs-exchange`).
- **Queues Column**: Displays queues (like `critical-alerts` and `all-logs`).
- **Bindings Lines**: Visual curves connecting exchanges to queues, representing matching routing/binding keys.
- **Message Particles**: Glowing circles that travel along connections when you publish messages.

---

## 🎨 Interactive Features in the Dashboard

- **Mode Controller (Header)**: Enter a real RabbitMQ AMQP connection string to switch from simulation to real live events.
- **Declare Exchange Form**: Create custom `direct`, `fanout`, `topic`, or `headers` exchanges.
- **Declare Queue Form**: Create message buffers.
- **Bind Queue Form**: Establish routing links from exchanges to queues.
- **Publish Message Form**: Send text or JSON payloads to specific exchanges.
- **Dynamic Code Snippet Viewer (Right Column)**: Click on any exchange, queue, binding, or consumer in the dashboard to see the **exact Node.js `amqplib` code** required to write that action programmatically.
- **Interactive ACK Modal**: Enable the browser worker checkbox on a queue, publish a message that routes to it, and a dialog will pop up asking if you want to **ACK** (acknowledge success/delete), **NACK + Requeue** (retry/retry), or **NACK + Discard** (fail). Watch how the queue counts increase and decrease in real-time!

---

## 💻 Running the Standalone CLI Demo Scripts

We have provided two clean, production-ready Node.js scripts in the `demo/` directory.

> [!TIP]
> If you don't have a local RabbitMQ server running, you can create a free account on [CloudAMQP](https://www.cloudamqp.com/). It takes 60 seconds and gives you a free AMQPS connection URL (e.g., `amqps://username:password@host.rmq.cloudamqp.com/vhost`).

### 1. Start the Consumer
Open a terminal window and run:
```bash
node demo/consumer.js "YOUR_AMQP_URL_HERE"
```
*(If you leave the URL blank, it defaults to `amqp://localhost`)*. It will declare the queue `critical-alerts` and bind it to the exchange `logs-exchange` with the pattern `*.error`, then wait for messages.

### 2. Publish a Message
Open a second terminal window and run:
```bash
node demo/producer.js "YOUR_AMQP_URL_HERE"
```
The producer will publish a message containing payment failure details to `logs-exchange` with the routing key `payment.error`.

### 3. Observe the flow
In the consumer's terminal, you will see the message arrive, display its details, and get acknowledged (ACK) after a half-second processing delay.

---

## 📘 Essential RabbitMQ Concepts Reference

### Exchanges
Exchanges act as routing agents. Producers publish messages to exchanges, which then distribute copies to queues based on binding configurations:
- **Direct Exchange**: Message routing key must match the binding key exactly.
- **Fanout Exchange**: Ignores routing keys. Duplicates and broadcasts the message to every bound queue.
- **Topic Exchange**: Performs wildcard routing.
  - `*` (star) matches exactly one word (e.g. `order.*` matches `order.created` but not `order.created.payment`).
  - `#` (hash) matches zero or more words (e.g. `order.#` matches `order.created` and `order.created.payment`).
- **Headers Exchange**: Routes messages using message headers attributes rather than routing keys. Uses the binding argument `x-match` set to `all` or `any`.

### Queues & Bindings
- **Queues** store messages. Multiple consumers can subscribe to a single queue; RabbitMQ will round-robin messages among them to scale processing.
- **Bindings** are the rules that link exchanges to queues.

### Message Acknowledgements
- **ACK (`channel.ack(msg)`)**: Worker processed message successfully. The broker can delete it.
- **NACK (`channel.nack(msg, requeue)`)**: Processing failed. If `requeue = true`, RabbitMQ puts the message back at the head of the queue. If `false`, it's deleted or sent to a Dead Letter Exchange (DLX).
