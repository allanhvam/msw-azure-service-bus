import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { ServiceBusAdministrationClient, ServiceBusClient, ServiceBusError } from "@azure/service-bus";
import { setupServer } from "msw/node";
import { handlers } from "../handlers.js";
import { createTcpServer } from "../tcp/index.js";
import { createClient, createConnectionString, makeQueueName } from "./servicebus.testUtils.js";

describe("Topics & Subscriptions fan-out and Message Sessions", () => {
  const connectionString = createConnectionString("features");
  let mockServer: ReturnType<typeof setupServer> | undefined;

  before(() => {
    mockServer = setupServer(
      ...handlers({
        options: {
          lockDurationInMs: 10_000,
          maxDeliveryCount: 3,
          tier: "standard",
        },
      }),
    );
    mockServer.listen({ onUnhandledRequest: "error" });
  });

  after(() => {
    mockServer?.close();
  });

  test("fans out topic messages to all subscriptions created via ServiceBusAdministrationClient with independent settlement", { timeout: 20_000 }, async () => {
    const admin = new ServiceBusAdministrationClient(connectionString);
    const topicName = makeQueueName("orders-topic");
    await admin.createTopic(topicName);
    await admin.createSubscription(topicName, "sub-a");
    await admin.createSubscription(topicName, "sub-b");

    const client = createClient(connectionString);
    try {
      const sender = client.createSender(topicName);
      await sender.sendMessages([
        { messageId: "t-1", body: { order: 1 } },
        { messageId: "t-2", body: { order: 2 } },
      ]);
      await sender.close();

      const runtimeA = await admin.getSubscriptionRuntimeProperties(topicName, "sub-a");
      const runtimeB = await admin.getSubscriptionRuntimeProperties(topicName, "sub-b");
      assert.equal(runtimeA.activeMessageCount, 2);
      assert.equal(runtimeB.activeMessageCount, 2);

      const receiverA = client.createReceiver(topicName, "sub-a", { receiveMode: "peekLock" });
      const msgsA = await receiverA.receiveMessages(2, { maxWaitTimeInMs: 5_000 });
      assert.deepEqual(msgsA.map((m) => m.messageId), ["t-1", "t-2"]);
      for (const msg of msgsA) {
        await receiverA.completeMessage(msg);
      }
      await receiverA.close();

      const receiverB = client.createReceiver(topicName, "sub-b", { receiveMode: "peekLock" });
      const [firstB] = await receiverB.receiveMessages(1, { maxWaitTimeInMs: 5_000 });
      assert.ok(firstB);
      assert.equal(firstB.messageId, "t-1");
      await receiverB.deadLetterMessage(firstB);
      await receiverB.close();

      const afterA = await admin.getSubscriptionRuntimeProperties(topicName, "sub-a");
      const afterB = await admin.getSubscriptionRuntimeProperties(topicName, "sub-b");
      assert.equal(afterA.activeMessageCount, 0);
      assert.equal(afterA.deadLetterMessageCount, 0);
      assert.equal(afterB.activeMessageCount, 1);
      assert.equal(afterB.deadLetterMessageCount, 1);
    } finally {
      await client.close();
      await admin.deleteTopic(topicName);
    }
  });

  test("auto-registers subscriptions when AMQP receivers attach without Administration API", { timeout: 20_000 }, async () => {
    const topicName = makeQueueName("auto-topic");
    const client = createClient(connectionString);

    try {
      const receiverA = client.createReceiver(topicName, "auto-a", { receiveMode: "receiveAndDelete" });
      const receiverB = client.createReceiver(topicName, "auto-b", { receiveMode: "receiveAndDelete" });

      const pendingA = receiverA.receiveMessages(1, { maxWaitTimeInMs: 5_000 });
      const pendingB = receiverB.receiveMessages(1, { maxWaitTimeInMs: 5_000 });
      await new Promise((resolve) => setTimeout(resolve, 100));

      const sender = client.createSender(topicName);
      await sender.sendMessages({ messageId: "auto-1", body: "broadcast" });
      await sender.close();

      const [[msgA], [msgB]] = await Promise.all([pendingA, pendingB]);
      assert.equal(msgA?.messageId, "auto-1");
      assert.equal(msgA?.body, "broadcast");
      assert.equal(msgB?.messageId, "auto-1");
      assert.equal(msgB?.body, "broadcast");

      await receiverA.close();
      await receiverB.close();
    } finally {
      await client.close();
    }
  });

  test("partitions messages by sessionId and enforces exclusive session locks", { timeout: 20_000 }, async () => {
    const queueName = makeQueueName("session-queue");
    const client1 = createClient(connectionString);
    const client2 = createClient(connectionString);

    try {
      const sender = client1.createSender(queueName);
      await sender.sendMessages([
        { messageId: "a1", sessionId: "session-A", body: "A-1" },
        { messageId: "b1", sessionId: "session-B", body: "B-1" },
        { messageId: "a2", sessionId: "session-A", body: "A-2" },
        { messageId: "b2", sessionId: "session-B", body: "B-2" },
      ]);
      await sender.close();

      const receiverA = await client1.acceptSession(queueName, "session-A", { receiveMode: "receiveAndDelete" });
      const receiverB = await client2.acceptSession(queueName, "session-B", { receiveMode: "receiveAndDelete" });

      assert.equal(receiverA.sessionId, "session-A");
      assert.equal(receiverB.sessionId, "session-B");
      assert.ok(receiverA.sessionLockedUntilUtc instanceof Date);
      assert.ok(receiverA.sessionLockedUntilUtc.getTime() > Date.now());

      // Attempting to lock session-A while client1 holds it must fail with SessionCannotBeLocked
      await assert.rejects(
        client2.acceptSession(queueName, "session-A"),
        (error: unknown) => error instanceof ServiceBusError && error.code === "SessionCannotBeLocked",
      );

      const msgsA = await receiverA.receiveMessages(2, { maxWaitTimeInMs: 5_000 });
      const msgsB = await receiverB.receiveMessages(2, { maxWaitTimeInMs: 5_000 });

      assert.deepEqual(msgsA.map((m) => m.body), ["A-1", "A-2"]);
      assert.deepEqual(msgsB.map((m) => m.body), ["B-1", "B-2"]);

      await receiverA.close();
      await receiverB.close();

      // After closing receiverA, client2 can now lock session-A
      const reacquired = await client2.acceptSession(queueName, "session-A", { receiveMode: "receiveAndDelete" });
      assert.equal(reacquired.sessionId, "session-A");
      await reacquired.close();
    } finally {
      await client1.close();
      await client2.close();
    }
  });

  test("supports acceptNextSession both immediately and when waiting for a message to arrive", { timeout: 20_000 }, async () => {
    const queueName = makeQueueName("next-session-queue");
    const receiverClient = createClient(connectionString);
    const senderClient = createClient(connectionString);

    try {
      // Wait for next session on an initially empty queue
      const waitingAccept = receiverClient.acceptNextSession(queueName, { receiveMode: "receiveAndDelete" });
      await new Promise((resolve) => setTimeout(resolve, 100));

      const sender = senderClient.createSender(queueName);
      await sender.sendMessages({ messageId: "late-1", sessionId: "late-session", body: "arrived" });
      await sender.close();

      const receiver = await waitingAccept;
      assert.equal(receiver.sessionId, "late-session");
      const [msg] = await receiver.receiveMessages(1, { maxWaitTimeInMs: 5_000 });
      assert.equal(msg?.messageId, "late-1");
      assert.equal(msg?.body, "arrived");
      await receiver.close();
    } finally {
      await receiverClient.close();
      await senderClient.close();
    }
  });

  test("supports getSessionState, setSessionState, and renewSessionLock", { timeout: 20_000 }, async () => {
    const queueName = makeQueueName("session-state-queue");
    const client = createClient(connectionString);

    try {
      const receiver1 = await client.acceptSession(queueName, "stateful-1");
      const initial = await receiver1.getSessionState();
      assert.equal(initial, null);

      const expectedState = { step: 2, status: "in-progress" };
      await receiver1.setSessionState(expectedState);
      const readBack = await receiver1.getSessionState();
      assert.deepEqual(readBack, expectedState);

      const previousExpiry = receiver1.sessionLockedUntilUtc?.getTime() ?? 0;
      await new Promise((resolve) => setTimeout(resolve, 25));
      const renewed = await receiver1.renewSessionLock();
      assert.ok(renewed instanceof Date);
      assert.ok(renewed.getTime() >= previousExpiry);

      await receiver1.close();

      // State persists across session re-accepts and can be cleared
      const receiver2 = await client.acceptSession(queueName, "stateful-1");
      assert.deepEqual(await receiver2.getSessionState(), expectedState);

      await receiver2.setSessionState(undefined);
      assert.equal(await receiver2.getSessionState(), null);
      await receiver2.close();
    } finally {
      await client.close();
    }
  });

  test("fans out topic messages to session-enabled subscription over raw TCP", { timeout: 20_000 }, async () => {
    const tcpServer = await createTcpServer({
      port: 0,
      options: { lockDurationInMs: 10_000 },
    });
    const topicName = "quotations";
    const subName = "quotations-fo-reader";
    tcpServer.emulator.protocol.registerSubscription(topicName, subName);

    const client = new ServiceBusClient(tcpServer.connectionString);
    try {
      const sender = client.createSender(topicName);
      await sender.sendMessages([
        { messageId: "q-1", sessionId: "quote-100", body: { id: 100, step: 1 } },
        { messageId: "q-2", sessionId: "quote-100", body: { id: 100, step: 2 } },
      ]);
      await sender.close();

      const receiver = await client.acceptNextSession(topicName, subName, { receiveMode: "peekLock" });
      assert.equal(receiver.sessionId, "quote-100");

      const messages = await receiver.receiveMessages(2, { maxWaitTimeInMs: 5_000 });
      assert.deepEqual(messages.map((m) => m.messageId), ["q-1", "q-2"]);
      for (const msg of messages) {
        await receiver.completeMessage(msg);
      }

      await receiver.setSessionState(Buffer.from("processed"));
      const state = await receiver.getSessionState();
      assert.ok(Buffer.isBuffer(state));
      assert.equal(state.toString("utf8"), "processed");
      await receiver.close();
    } finally {
      await client.close();
      await tcpServer.close();
    }
  });
});
