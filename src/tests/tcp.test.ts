import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { createConnection } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, test } from "node:test";
import { ServiceBusAdministrationClient, ServiceBusClient } from "@azure/service-bus";
import { concatBytes, encodeAmqpFrame, encodeDescribedList, encodeString } from "../amqp/codec.js";
import { AMQP_HEADER_PREFIX } from "../amqp/frame.js";
import { AmqpFrameReader } from "../amqp/frameReader.js";
import { createServiceBusEmulator, createTcpServer } from "../tcp/index.js";
import { makeQueueName } from "./servicebus.testUtils.js";

const AMQP_HEADER = new Uint8Array([...AMQP_HEADER_PREFIX, 0x00, 0x01, 0x00, 0x00]);
const AMQP_HEARTBEAT = new Uint8Array([0x00, 0x00, 0x00, 0x08, 0x02, 0x00, 0x00, 0x00]);

describe("AmqpFrameReader", () => {
  test("reassembles split chunks and separates coalesced frames", () => {
    const reader = new AmqpFrameReader();
    const openFrame = encodeAmqpFrame(0, encodeDescribedList(0x10, [encodeString("test-client")]));
    const combined = concatBytes(AMQP_HEADER, openFrame, AMQP_HEARTBEAT);

    const emitted: Uint8Array[] = [];
    for (let index = 0; index < combined.length; index += 3) {
      emitted.push(...reader.push(combined.subarray(index, index + 3)));
    }

    assert.equal(emitted.length, 3);
    assert.deepEqual(emitted[0], AMQP_HEADER);
    assert.deepEqual(emitted[1], openFrame);
    assert.deepEqual(emitted[2], AMQP_HEARTBEAT);
  });

  test("throws on invalid frame sizes", () => {
    const reader = new AmqpFrameReader({ maxFrameSize: 1024 });

    assert.throws(
      () => reader.push(new Uint8Array([0x00, 0x00, 0x00, 0x04, 0x02, 0x00, 0x00, 0x00])),
      /Invalid AMQP frame length: 4/,
    );

    assert.throws(
      () => reader.push(new Uint8Array([0x00, 0x00, 0x08, 0x00, 0x02, 0x00, 0x00, 0x00])),
      /Invalid AMQP frame length: 2048/,
    );
  });
});

describe("Raw AMQP TCP server (msw-azure-service-bus/tcp)", () => {
  test("sends and receives messages with @azure/service-bus over raw TCP without MSW", { timeout: 20_000 }, async () => {
    const tcpServer = await createTcpServer({ port: 0 });
    const queueName = makeQueueName("tcp-basic");

    try {
      assert.ok(tcpServer.port > 0);
      assert.match(tcpServer.connectionString, /UseDevelopmentEmulator=true;/);

      const client = new ServiceBusClient(tcpServer.connectionString);
      try {
        const sender = client.createSender(queueName);
        await sender.sendMessages({
          messageId: "tcp-1",
          body: { hello: "tcp" },
          contentType: "application/json",
        });
        await sender.close();

        const receiver = client.createReceiver(queueName, { receiveMode: "peekLock" });
        const [message] = await receiver.receiveMessages(1, { maxWaitTimeInMs: 5_000 });
        assert.ok(message);
        assert.equal(message.messageId, "tcp-1");
        assert.deepEqual(message.body, { hello: "tcp" });
        await receiver.completeMessage(message);
        await receiver.close();
      } finally {
        await client.close();
      }
    } finally {
      await tcpServer.close();
    }
  });

  test("wakes a waiting receiver on another TCP connection when a message is published", { timeout: 20_000 }, async () => {
    const tcpServer = await createTcpServer({ port: 0 });
    const queueName = makeQueueName("tcp-cross-conn");
    const receiverClient = new ServiceBusClient(tcpServer.connectionString);
    const senderClient = new ServiceBusClient(tcpServer.connectionString);

    try {
      const receiver = receiverClient.createReceiver(queueName, { receiveMode: "receiveAndDelete" });
      const sender = senderClient.createSender(queueName);

      try {
        const receivePromise = receiver.receiveMessages(1, { maxWaitTimeInMs: 5_000 });
        await new Promise((resolve) => setTimeout(resolve, 150));

        await sender.sendMessages({ messageId: "cross-1", body: "wake-up" });

        const [message] = await receivePromise;
        assert.ok(message);
        assert.equal(message.messageId, "cross-1");
        assert.equal(message.body, "wake-up");
      } finally {
        await sender.close();
        await receiver.close();
      }
    } finally {
      await senderClient.close();
      await receiverClient.close();
      await tcpServer.close();
    }
  });

  test("ignores 8-byte AMQP heartbeat frames on raw TCP sockets", { timeout: 10_000 }, async () => {
    const tcpServer = await createTcpServer({ port: 0 });

    try {
      const reader = new AmqpFrameReader();
      const received: Uint8Array[] = [];

      const socket = createConnection({ host: tcpServer.host, port: tcpServer.port });
      await new Promise<void>((resolve, reject) => {
        socket.once("connect", () => resolve());
        socket.once("error", reject);
      });

      const waitForFrames = (count: number) =>
        new Promise<void>((resolve, reject) => {
          if (received.length >= count) {
            resolve();
            return;
          }

          const onData = (chunk: Buffer) => {
            received.push(...reader.push(chunk));
            if (received.length >= count) {
              socket.off("data", onData);
              socket.off("error", onError);
              resolve();
            }
          };
          const onError = (error: Error) => {
            socket.off("data", onData);
            reject(error);
          };

          socket.on("data", onData);
          socket.once("error", onError);
        });

      const openFrame = encodeAmqpFrame(0, encodeDescribedList(0x10, [encodeString("heartbeat-test")]));
      const closeFrame = encodeAmqpFrame(0, encodeDescribedList(0x18, []));

      // Send coalesced header + open + heartbeat, wait for header + open response
      const openResponseReady = waitForFrames(2);
      socket.write(Buffer.from(concatBytes(AMQP_HEADER, openFrame, AMQP_HEARTBEAT)));
      await openResponseReady;

      // Send another heartbeat and ensure the server stays open and replies cleanly to close
      socket.write(Buffer.from(AMQP_HEARTBEAT));
      const closeResponseReady = waitForFrames(3);
      socket.write(Buffer.from(closeFrame));
      await closeResponseReady;

      // Clean close response (no AMQP error payload, unlike an amqp:decode-error close)
      assert.deepEqual(received[2], closeFrame);

      socket.destroy();
    } finally {
      await tcpServer.close();
    }
  });

  test("supports explicit emulator sharing and reset() across TCP servers", { timeout: 20_000 }, async () => {
    const emulator = createServiceBusEmulator({ lockDurationInMs: 5_000 });
    const serverA = await createTcpServer({ port: 0, emulator });
    const serverB = await createTcpServer({ port: 0, emulator });
    const queueName = makeQueueName("shared-tcp");

    try {
      const clientA = new ServiceBusClient(serverA.connectionString);
      const clientB = new ServiceBusClient(serverB.connectionString);

      try {
        const sender = clientA.createSender(queueName);
        await sender.sendMessages({ messageId: "shared-1", body: "hello-shared" });
        await sender.close();

        const receiver = clientB.createReceiver(queueName, { receiveMode: "receiveAndDelete" });
        const [received] = await receiver.receiveMessages(1, { maxWaitTimeInMs: 5_000 });
        await receiver.close();

        assert.ok(received);
        assert.equal(received.messageId, "shared-1");
        assert.equal(received.body, "hello-shared");
      } finally {
        await clientA.close();
        await clientB.close();
      }
    } finally {
      await serverA.close();
      await serverB.close();
    }
  });

  test("serves Administration HTTP API alongside raw AMQP TCP with live message counts", { timeout: 20_000 }, async () => {
    const tcpServer = await createTcpServer({
      port: 0,
      admin: { port: 0 },
    });
    const queueName = makeQueueName("tcp-admin-http");

    try {
      assert.ok(tcpServer.adminPort && tcpServer.adminPort > 0);
      assert.ok(tcpServer.adminUrl?.startsWith("http://127.0.0.1:"));
      assert.ok(tcpServer.adminConnectionString);

      const adminClient = new ServiceBusAdministrationClient(tcpServer.adminConnectionString);
      adminClient.pipeline.addPolicy({
        name: "httpRewritePolicy",
        sendRequest(request, next) {
          request.url = request.url.replace(/^https:/, "http:");
          request.allowInsecureConnection = true;
          return next(request);
        },
      });

      await adminClient.createQueue(queueName, { maxDeliveryCount: 6 });

      const sbClient = new ServiceBusClient(tcpServer.connectionString);
      try {
        const sender = sbClient.createSender(queueName);
        await sender.sendMessages([
          { messageId: "tcp-admin-1", body: "payload-1" },
          { messageId: "tcp-admin-2", body: "payload-2" },
        ]);
        await sender.close();

        const runtime = await adminClient.getQueueRuntimeProperties(queueName);
        assert.equal(runtime.activeMessageCount, 2);
        assert.equal(runtime.deadLetterMessageCount, 0);
        assert.equal(runtime.totalMessageCount, 2);

        const receiver = sbClient.createReceiver(queueName, { receiveMode: "receiveAndDelete" });
        const messages = await receiver.receiveMessages(2, { maxWaitTimeInMs: 5_000 });
        await receiver.close();
        assert.equal(messages.length, 2);

        const afterDrain = await adminClient.getQueueRuntimeProperties(queueName);
        assert.equal(afterDrain.activeMessageCount, 0);
        assert.equal(afterDrain.totalMessageCount, 0);
      } finally {
        await sbClient.close();
      }
    } finally {
      await tcpServer.close();
    }
  });

  test("serves Administration HTTPS API directly for ServiceBusAdministrationClient when TLS is configured", { timeout: 20_000 }, async () => {
    const certDir = mkdtempSync(join(tmpdir(), "sb-admin-tls-"));
    const keyPath = join(certDir, "key.pem");
    const certPath = join(certDir, "cert.pem");

    try {
      execFileSync("openssl", [
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-keyout",
        keyPath,
        "-out",
        certPath,
        "-days",
        "1",
        "-nodes",
        "-subj",
        "/CN=127.0.0.1",
        "-addext",
        "subjectAltName=IP:127.0.0.1",
      ], { stdio: "ignore" });

      const tls = {
        key: readFileSync(keyPath),
        cert: readFileSync(certPath),
      };

      const tcpServer = await createTcpServer({
        port: 0,
        admin: { port: 0, tls },
      });
      const queueName = makeQueueName("tcp-admin-https");

      try {
        assert.ok(tcpServer.adminUrl?.startsWith("https://127.0.0.1:"));
        assert.ok(tcpServer.adminConnectionString);

        const adminClient = new ServiceBusAdministrationClient(tcpServer.adminConnectionString, {
          tlsOptions: { ca: tls.cert },
        });

        await adminClient.createQueue(queueName);
        const sbClient = new ServiceBusClient(tcpServer.connectionString);
        try {
          const sender = sbClient.createSender(queueName);
          await sender.sendMessages({ messageId: "tls-1", body: "secure-admin" });
          await sender.close();

          const runtime = await adminClient.getQueueRuntimeProperties(queueName);
          assert.equal(runtime.activeMessageCount, 1);
          assert.equal(runtime.totalMessageCount, 1);
        } finally {
          await sbClient.close();
        }
      } finally {
        await tcpServer.close();
      }
    } finally {
      rmSync(certDir, { recursive: true, force: true });
    }
  });
});
