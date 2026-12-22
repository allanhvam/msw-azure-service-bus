# msw-azure-service-bus

TypeScript Azure Service Bus WebSocket AMQP emulator for local testing with MSW

> Disclaimer: Primarily coded by Codex and Opus; supports queues, topics & subscriptions (fan-out), message sessions, `ServiceBusAdministrationClient`, and both MSW WebSockets and raw AMQP TCP.

## Usage

1. Install `msw` (https://mswjs.io/docs/getting-started)
2. Install `msw-azure-service-bus`
3. Import `handlers` from `msw-azure-service-bus` and pass the handlers to your MSW setup

### Setup

```ts
import { setupServer } from "msw/node";
import { handlers } from "msw-azure-service-bus";

export const server = setupServer(
	...handlers({
		options: {
			verbose: false,
			lockDurationInMs: 60_000,
			maxDeliveryCount: 10,
		},
	}),
);
```

### `@azure/service-bus` WebSocket requirement

`msw-azure-service-bus` emulates the Service Bus WebSocket AMQP endpoint (`wss://.../$servicebus/websocket`).
When creating `ServiceBusClient`, configure `webSocketOptions` so the SDK uses WebSockets.

```ts
import { ServiceBusClient } from "@azure/service-bus";

const connectionString =
	"Endpoint=sb://mock.servicebus.windows.net/;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=mock-key";

const client = new ServiceBusClient(connectionString, {
	webSocketOptions: {
		webSocket: WebSocket,
	},
});

const queueName = "orders";
const sender = client.createSender(queueName);
await sender.sendMessages({ messageId: "1", body: "hello" });
await sender.close();

const receiver = client.createReceiver(queueName, { receiveMode: "receiveAndDelete" });
const messages = await receiver.receiveMessages(1, { maxWaitTimeInMs: 10_000 });
await receiver.close();

console.log(messages[0]?.body);
await client.close();
```

## Options

The `handlers` function accepts an `options` object:

- `verbose` (`boolean`): Enables emulator request logging (default: `false`)
- `lockDurationInMs` (`number`): Lock duration for emulated queue messages (default: `60000`)
- `maxDeliveryCount` (`number`): Max delivery attempts before dead-letter behavior (default: `10`)
- `tier` (`"basic" | "standard" | "premium"`): Namespace tier for message-size quotas (default: `"basic"`)

## Raw AMQP TCP Server (`msw-azure-service-bus/tcp`)

For external processes or SDKs that connect over raw AMQP TCP (`UseDevelopmentEmulator=true`, e.g. .NET `Azure.Messaging.ServiceBus` or `@azure/service-bus` without `webSocketOptions`), use the `msw-azure-service-bus/tcp` subpath export. It talks directly to the emulator without needing MSW:

```ts
import { ServiceBusClient } from "@azure/service-bus";
import { createTcpServer } from "msw-azure-service-bus/tcp";

const server = await createTcpServer({
	host: "127.0.0.1",
	port: 5672, // or 0 for an ephemeral port in parallel tests
});

// "Endpoint=sb://127.0.0.1:5672/;SharedAccessKeyName=...;SharedAccessKey=...;UseDevelopmentEmulator=true;"
const client = new ServiceBusClient(server.connectionString);

const sender = client.createSender("orders");
await sender.sendMessages({ messageId: "1", body: "hello" });
await sender.close();

await client.close();
await server.close();
```

## Administration API (`ServiceBusAdministrationClient`)

Both MSW (`handlers()`) and `msw-azure-service-bus/tcp` emulate the Service Bus Atom XML Administration API for `ServiceBusAdministrationClient` (namespace properties, queues, topics, subscriptions, rules, and live message counts):

- **MSW:** Works automatically with `handlers()` — instantiate `new ServiceBusAdministrationClient(connectionString)` directly.
- **TCP:** Pass `admin: { port: 5300 }` (or `{ port: 0, tls: { key, cert } }` for HTTPS) to `createTcpServer(...)`, or use `createAdminServer(...)` from `msw-azure-service-bus/tcp`. The admin server shares the same live queue state as the AMQP TCP server.
