import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { ServiceBusAdministrationClient, ServiceBusClient } from "@azure/service-bus";
import { setupServer } from "msw/node";
import { handlers } from "../handlers.js";
import { createConnectionString, makeQueueName } from "./servicebus.testUtils.js";

describe("ServiceBusAdministrationClient - MSW handlers", () => {
  const connectionString = createConnectionString("admin");
  let mockServer: ReturnType<typeof setupServer> | undefined;
  let adminClient: ServiceBusAdministrationClient;

  before(() => {
    mockServer = setupServer(
      ...handlers({
        options: {
          lockDurationInMs: 5_000,
          maxDeliveryCount: 5,
          tier: "standard",
        },
      }),
    );
    mockServer.listen({ onUnhandledRequest: "error" });
    adminClient = new ServiceBusAdministrationClient(connectionString);
  });

  after(() => {
    mockServer?.close();
  });

  test("gets namespace properties reflecting emulator tier", async () => {
    const ns = await adminClient.getNamespaceProperties();
    assert.equal(ns.name, "mock");
    assert.equal(ns.messagingSku, "Standard");
    assert.ok(ns.createdAt instanceof Date);
    assert.ok(ns.modifiedAt instanceof Date);
  });

  test("supports full queue CRUD, error codes, and paginated listing", async () => {
    const queueA = makeQueueName("admin-q-a");
    const queueB = makeQueueName("admin-q-b");
    const queueC = makeQueueName("admin-q-c");

    assert.equal(await adminClient.queueExists(queueA), false);

    const created = await adminClient.createQueue(queueA, {
      maxDeliveryCount: 7,
      requiresSession: true,
      userMetadata: "orders-meta",
      lockDuration: "PT45S",
    });
    assert.equal(created.name, queueA);
    assert.equal(created.maxDeliveryCount, 7);
    assert.equal(created.requiresSession, true);
    assert.equal(created.userMetadata, "orders-meta");
    assert.equal(created.lockDuration, "PT45S");
    assert.equal(await adminClient.queueExists(queueA), true);

    await assert.rejects(
      adminClient.createQueue(queueA),
      (error: unknown) =>
        typeof error === "object"
        && error !== null
        && "code" in error
        && (error as { code: unknown }).code === "MessageEntityAlreadyExistsError",
    );

    const fetched = await adminClient.getQueue(queueA);
    fetched.userMetadata = "updated-meta";
    fetched.maxDeliveryCount = 12;
    const updated = await adminClient.updateQueue(fetched);
    assert.equal(updated.userMetadata, "updated-meta");
    assert.equal(updated.maxDeliveryCount, 12);

    await adminClient.createQueue(queueB);
    await adminClient.createQueue(queueC);

    const pages: string[][] = [];
    for await (const page of adminClient.listQueues().byPage({ maxPageSize: 2 })) {
      pages.push(page.map((entry) => entry.name));
    }

    assert.ok(pages.length >= 2);
    const listedNames = pages.flat();
    assert.ok(listedNames.includes(queueA));
    assert.ok(listedNames.includes(queueB));
    assert.ok(listedNames.includes(queueC));

    await adminClient.deleteQueue(queueA);
    assert.equal(await adminClient.queueExists(queueA), false);

    await assert.rejects(
      adminClient.getQueue(queueA),
      (error: unknown) =>
        typeof error === "object"
        && error !== null
        && "code" in error
        && (error as { code: unknown }).code === "MessageEntityNotFoundError",
    );

    await adminClient.deleteQueue(queueB);
    await adminClient.deleteQueue(queueC);
  });

  test("reflects live active and dead-letter message counts from AMQP operations", { timeout: 20_000 }, async () => {
    const queueName = makeQueueName("admin-live-counts");
    const sbClient = new ServiceBusClient(connectionString, {
      webSocketOptions: { webSocket: WebSocket },
    });

    try {
      const sender = sbClient.createSender(queueName);
      await sender.sendMessages([
        { messageId: "m-1", body: "hello-1" },
        { messageId: "m-2", body: "hello-2" },
      ]);
      await sender.close();

      // Queue created implicitly by AMQP send should be visible via Admin API
      assert.equal(await adminClient.queueExists(queueName), true);

      const beforeReceive = await adminClient.getQueueRuntimeProperties(queueName);
      assert.equal(beforeReceive.name, queueName);
      assert.equal(beforeReceive.activeMessageCount, 2);
      assert.equal(beforeReceive.deadLetterMessageCount, 0);
      assert.equal(beforeReceive.totalMessageCount, 2);
      assert.ok((beforeReceive.sizeInBytes ?? 0) > 0);

      const receiver = sbClient.createReceiver(queueName, { receiveMode: "peekLock" });
      const [first, second] = await receiver.receiveMessages(2, { maxWaitTimeInMs: 5_000 });
      assert.ok(first);
      assert.ok(second);

      // While peek-locked, messages remain active until settled
      const whileLocked = await adminClient.getQueueRuntimeProperties(queueName);
      assert.equal(whileLocked.activeMessageCount, 2);

      await receiver.completeMessage(first);
      await receiver.deadLetterMessage(second);
      await receiver.close();

      const afterSettle = await adminClient.getQueueRuntimeProperties(queueName);
      assert.equal(afterSettle.activeMessageCount, 0);
      assert.equal(afterSettle.deadLetterMessageCount, 1);
      assert.equal(afterSettle.totalMessageCount, 1);

      const runtimeList: string[] = [];
      for await (const item of adminClient.listQueuesRuntimeProperties()) {
        if (item.name === queueName) {
          assert.equal(item.deadLetterMessageCount, 1);
        }
        runtimeList.push(item.name);
      }
      assert.ok(runtimeList.includes(queueName));
    } finally {
      await sbClient.close();
      await adminClient.deleteQueue(queueName);
    }
  });

  test("supports topic, subscription, and rule CRUD (SQL and Correlation filters)", async () => {
    const topicName = makeQueueName("admin-topic");
    const subName = "orders-sub";

    assert.equal(await adminClient.topicExists(topicName), false);
    const topic = await adminClient.createTopic(topicName, {
      userMetadata: "topic-meta",
      supportOrdering: true,
    });
    assert.equal(topic.name, topicName);
    assert.equal(topic.userMetadata, "topic-meta");
    assert.equal(await adminClient.topicExists(topicName), true);

    topic.userMetadata = "topic-meta-v2";
    const updatedTopic = await adminClient.updateTopic(topic);
    assert.equal(updatedTopic.userMetadata, "topic-meta-v2");

    const sub = await adminClient.createSubscription(topicName, subName, {
      requiresSession: true,
      maxDeliveryCount: 8,
    });
    assert.equal(sub.topicName, topicName);
    assert.equal(sub.subscriptionName, subName);
    assert.equal(sub.requiresSession, true);
    assert.equal(sub.maxDeliveryCount, 8);
    assert.equal(await adminClient.subscriptionExists(topicName, subName), true);

    const topicRuntime = await adminClient.getTopicRuntimeProperties(topicName);
    assert.equal(topicRuntime.subscriptionCount, 1);

    const subRuntime = await adminClient.getSubscriptionRuntimeProperties(topicName, subName);
    assert.equal(subRuntime.activeMessageCount, 0);
    assert.equal(subRuntime.totalMessageCount, 0);

    // Default rule is created automatically
    assert.equal(await adminClient.ruleExists(topicName, subName, "$Default"), true);
    const defaultRule = await adminClient.getRule(topicName, subName, "$Default");
    assert.deepEqual(defaultRule.filter, { sqlExpression: "1=1", sqlParameters: undefined });

    // SQL rule with parameters and SQL action
    const sqlRule = await adminClient.createRule(
      topicName,
      subName,
      "high-priority",
      {
        sqlExpression: "priority >= @minPriority AND region = @region",
        sqlParameters: { minPriority: 5, region: "eu" },
      },
      {
        sqlExpression: "SET routed = @flag",
        sqlParameters: { flag: true },
      },
    );
    assert.equal(sqlRule.name, "high-priority");
    assert.deepEqual(sqlRule.filter, {
      sqlExpression: "priority >= @minPriority AND region = @region",
      sqlParameters: { minPriority: 5, region: "eu" },
    });
    assert.deepEqual(sqlRule.action, {
      sqlExpression: "SET routed = @flag",
      sqlParameters: { flag: true },
    });

    // Correlation rule
    const corrRule = await adminClient.createRule(topicName, subName, "by-correlation", {
      correlationId: "corr-42",
      subject: "order.created",
      applicationProperties: { tenant: "acme", active: true },
    });
    assert.equal(corrRule.name, "by-correlation");
    assert.deepEqual(corrRule.filter, {
      correlationId: "corr-42",
      subject: "order.created",
      to: undefined,
      replyTo: undefined,
      replyToSessionId: undefined,
      sessionId: undefined,
      messageId: undefined,
      contentType: undefined,
      applicationProperties: { tenant: "acme", active: true },
    });

    const ruleNames: string[] = [];
    for await (const rule of adminClient.listRules(topicName, subName)) {
      ruleNames.push(rule.name);
    }
    assert.deepEqual(ruleNames.sort(), ["$Default", "by-correlation", "high-priority"]);

    await adminClient.deleteRule(topicName, subName, "by-correlation");
    assert.equal(await adminClient.ruleExists(topicName, subName, "by-correlation"), false);

    const subNames: string[] = [];
    for await (const entry of adminClient.listSubscriptions(topicName)) {
      subNames.push(entry.subscriptionName);
    }
    assert.deepEqual(subNames, [subName]);

    await adminClient.deleteSubscription(topicName, subName);
    assert.equal(await adminClient.subscriptionExists(topicName, subName), false);

    const topicNames: string[] = [];
    for await (const entry of adminClient.listTopics()) {
      topicNames.push(entry.name);
    }
    assert.ok(topicNames.includes(topicName));

    await adminClient.deleteTopic(topicName);
    assert.equal(await adminClient.topicExists(topicName), false);
  });
});
