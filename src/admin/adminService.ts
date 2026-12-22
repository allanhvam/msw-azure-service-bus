import type { AmqpProtocolEmulator } from "../amqp/emulator.js";
import type { ServiceBusTier } from "../amqp/types/ServiceBusTier.js";
import {
  extractBooleanTag,
  extractIntTag,
  extractTagSection,
  extractTagValue,
  parseRuleFromXml,
  serializeAdminError,
  serializeAtomFeed,
  serializeNamespaceEntry,
  serializeQueueEntry,
  serializeRuleEntry,
  serializeSubscriptionEntry,
  serializeTopicEntry,
  type AdminCountDetails,
  type AdminQueueRecord,
  type AdminRuleRecord,
  type AdminSubscriptionRecord,
  type AdminTopicRecord,
} from "./atomXml.js";

export type AdminHttpRequest = {
  method: string;
  url: URL;
  headers: Record<string, string | undefined>;
  body?: string;
};

export type AdminHttpResponse = {
  status: number;
  headers: Record<string, string>;
  body: string;
};

export type ServiceBusAdminService = {
  handleRequest: (request: AdminHttpRequest) => AdminHttpResponse;
  reset: () => void;
};

const MAX_ISO_DURATION = "P10675199DT2H48M5.4775807S";
const ATOM_ENTRY_CONTENT_TYPE = "application/atom+xml;type=entry;charset=utf-8";
const ATOM_FEED_CONTENT_TYPE = "application/atom+xml;type=feed;charset=utf-8";
const XML_CONTENT_TYPE = "application/xml; charset=utf-8";

function formatLockDurationIso(lockDurationInMs: number): string {
  const totalSeconds = Math.max(1, Math.round(lockDurationInMs / 1000));
  if (totalSeconds % 60 === 0) {
    return `PT${totalSeconds / 60}M`;
  }

  return `PT${totalSeconds}S`;
}

function tierToMessagingSku(tier: ServiceBusTier): "Basic" | "Standard" | "Premium" {
  switch (tier) {
    case "standard":
      return "Standard";
    case "premium":
      return "Premium";
    default:
      return "Basic";
  }
}

function getHeader(headers: Record<string, string | undefined>, name: string): string | undefined {
  const lower = name.toLowerCase();
  for (const [key, value] of Object.entries(headers)) {
    if (key.toLowerCase() === lower) {
      return value;
    }
  }

  return undefined;
}

function makeResponse(status: number, contentType: string, body: string): AdminHttpResponse {
  return {
    status,
    headers: { "content-type": contentType },
    body,
  };
}

function errorResponse(status: number, detail: string): AdminHttpResponse {
  return makeResponse(status, XML_CONTENT_TYPE, serializeAdminError(status, detail));
}

function parsePagination(url: URL): { skip: number; top: number } {
  const rawSkip = url.searchParams.get("$skip");
  const rawTop = url.searchParams.get("$top");
  const skip = rawSkip ? Math.max(0, Number.parseInt(rawSkip, 10) || 0) : 0;
  const top = rawTop ? Math.max(1, Number.parseInt(rawTop, 10) || 100) : 100;
  return { skip, top };
}

function buildNextLink(url: URL, nextSkip: number, top: number): string {
  const nextUrl = new URL(url.toString());
  nextUrl.searchParams.set("$skip", String(nextSkip));
  nextUrl.searchParams.set("$top", String(top));
  return nextUrl.toString();
}

function stripNestedSections(xml: string, tags: string[]): string {
  let result = xml;
  for (const tag of tags) {
    result = result.replace(new RegExp(`<(?:[\\w-]+:)?${tag}(?:\\s[^>]*)?>[\\s\\S]*?</(?:[\\w-]+:)?${tag}>`, "g"), "");
  }

  return result;
}

function entityOrigin(url: URL): string {
  return `${url.protocol}//${url.host}`;
}

export function createServiceBusAdminService(protocol: AmqpProtocolEmulator): ServiceBusAdminService {
  const createdAt = new Date().toISOString();
  const queues = new Map<string, AdminQueueRecord>();
  const topics = new Map<string, AdminTopicRecord>();
  const subscriptions = new Map<string, Map<string, AdminSubscriptionRecord>>();
  const rules = new Map<string, Map<string, AdminRuleRecord>>();

  const subscriptionRuleKey = (topicName: string, subscriptionName: string) =>
    `${topicName}/Subscriptions/${subscriptionName}`;

  const defaultQueueRecord = (name: string): AdminQueueRecord => {
    const opts = protocol.getOptions();
    const now = new Date().toISOString();
    return {
      name,
      lockDuration: formatLockDurationIso(opts.lockDurationInMs),
      maxSizeInMegabytes: 1024,
      requiresDuplicateDetection: false,
      requiresSession: false,
      defaultMessageTimeToLive: MAX_ISO_DURATION,
      deadLetteringOnMessageExpiration: false,
      duplicateDetectionHistoryTimeWindow: "PT10M",
      maxDeliveryCount: opts.maxDeliveryCount,
      enableBatchedOperations: true,
      status: "Active",
      autoDeleteOnIdle: MAX_ISO_DURATION,
      enablePartitioning: false,
      availabilityStatus: "Available",
      enableExpress: false,
      createdAt: now,
      updatedAt: now,
      accessedAt: now,
    };
  };

  const defaultTopicRecord = (name: string): AdminTopicRecord => {
    const now = new Date().toISOString();
    return {
      name,
      defaultMessageTimeToLive: MAX_ISO_DURATION,
      maxSizeInMegabytes: 1024,
      requiresDuplicateDetection: false,
      duplicateDetectionHistoryTimeWindow: "PT10M",
      enableBatchedOperations: true,
      status: "Active",
      supportOrdering: true,
      autoDeleteOnIdle: MAX_ISO_DURATION,
      enablePartitioning: false,
      availabilityStatus: "Available",
      enableExpress: false,
      createdAt: now,
      updatedAt: now,
      accessedAt: now,
    };
  };

  const defaultSubscriptionRecord = (topicName: string, subscriptionName: string): AdminSubscriptionRecord => {
    const opts = protocol.getOptions();
    const now = new Date().toISOString();
    return {
      topicName,
      subscriptionName,
      lockDuration: formatLockDurationIso(opts.lockDurationInMs),
      requiresSession: false,
      defaultMessageTimeToLive: MAX_ISO_DURATION,
      deadLetteringOnMessageExpiration: false,
      deadLetteringOnFilterEvaluationExceptions: true,
      maxDeliveryCount: opts.maxDeliveryCount,
      enableBatchedOperations: true,
      status: "Active",
      autoDeleteOnIdle: MAX_ISO_DURATION,
      availabilityStatus: "Available",
      createdAt: now,
      updatedAt: now,
      accessedAt: now,
    };
  };

  const resolveQueue = (name: string): AdminQueueRecord | undefined => {
    const explicit = queues.get(name);
    if (explicit) {
      return explicit;
    }

    const stats = protocol.getEntityRuntimeStats(name);
    if (!stats.exists) {
      return undefined;
    }

    const synthesized = defaultQueueRecord(name);
    queues.set(name, synthesized);
    return synthesized;
  };

  const queueCounts = (name: string): { counts: AdminCountDetails; sizeInBytes: number } => {
    const stats = protocol.getEntityRuntimeStats(name);
    return {
      counts: {
        activeMessageCount: stats.activeMessageCount,
        deadLetterMessageCount: stats.deadLetterMessageCount,
        scheduledMessageCount: stats.scheduledMessageCount,
        transferMessageCount: 0,
        transferDeadLetterMessageCount: 0,
      },
      sizeInBytes: stats.sizeInBytes,
    };
  };

  const applyQueueXml = (base: AdminQueueRecord, body: string): AdminQueueRecord => {
    const desc = extractTagSection(body, "QueueDescription")?.inner ?? body;
    const clean = stripNestedSections(desc, ["AuthorizationRules", "CountDetails"]);
    const now = new Date().toISOString();

    return {
      ...base,
      lockDuration: extractTagValue(clean, "LockDuration") ?? base.lockDuration,
      maxSizeInMegabytes: extractIntTag(clean, "MaxSizeInMegabytes") ?? base.maxSizeInMegabytes,
      requiresDuplicateDetection: extractBooleanTag(clean, "RequiresDuplicateDetection") ?? base.requiresDuplicateDetection,
      requiresSession: extractBooleanTag(clean, "RequiresSession") ?? base.requiresSession,
      defaultMessageTimeToLive: extractTagValue(clean, "DefaultMessageTimeToLive") ?? base.defaultMessageTimeToLive,
      deadLetteringOnMessageExpiration:
        extractBooleanTag(clean, "DeadLetteringOnMessageExpiration") ?? base.deadLetteringOnMessageExpiration,
      duplicateDetectionHistoryTimeWindow:
        extractTagValue(clean, "DuplicateDetectionHistoryTimeWindow") ?? base.duplicateDetectionHistoryTimeWindow,
      maxDeliveryCount: extractIntTag(clean, "MaxDeliveryCount") ?? base.maxDeliveryCount,
      enableBatchedOperations: extractBooleanTag(clean, "EnableBatchedOperations") ?? base.enableBatchedOperations,
      status: extractTagValue(clean, "Status") ?? base.status,
      forwardTo: extractTagValue(clean, "ForwardTo") ?? base.forwardTo,
      forwardDeadLetteredMessagesTo:
        extractTagValue(clean, "ForwardDeadLetteredMessagesTo") ?? base.forwardDeadLetteredMessagesTo,
      userMetadata: extractTagValue(clean, "UserMetadata") ?? base.userMetadata,
      autoDeleteOnIdle: extractTagValue(clean, "AutoDeleteOnIdle") ?? base.autoDeleteOnIdle,
      enablePartitioning: extractBooleanTag(clean, "EnablePartitioning") ?? base.enablePartitioning,
      availabilityStatus: extractTagValue(clean, "EntityAvailabilityStatus") ?? base.availabilityStatus,
      enableExpress: extractBooleanTag(clean, "EnableExpress") ?? base.enableExpress,
      maxMessageSizeInKilobytes: extractIntTag(clean, "MaxMessageSizeInKilobytes") ?? base.maxMessageSizeInKilobytes,
      updatedAt: now,
      accessedAt: now,
    };
  };

  const applyTopicXml = (base: AdminTopicRecord, body: string): AdminTopicRecord => {
    const desc = extractTagSection(body, "TopicDescription")?.inner ?? body;
    const clean = stripNestedSections(desc, ["AuthorizationRules", "CountDetails"]);
    const now = new Date().toISOString();

    return {
      ...base,
      defaultMessageTimeToLive: extractTagValue(clean, "DefaultMessageTimeToLive") ?? base.defaultMessageTimeToLive,
      maxSizeInMegabytes: extractIntTag(clean, "MaxSizeInMegabytes") ?? base.maxSizeInMegabytes,
      requiresDuplicateDetection: extractBooleanTag(clean, "RequiresDuplicateDetection") ?? base.requiresDuplicateDetection,
      duplicateDetectionHistoryTimeWindow:
        extractTagValue(clean, "DuplicateDetectionHistoryTimeWindow") ?? base.duplicateDetectionHistoryTimeWindow,
      enableBatchedOperations: extractBooleanTag(clean, "EnableBatchedOperations") ?? base.enableBatchedOperations,
      status: extractTagValue(clean, "Status") ?? base.status,
      userMetadata: extractTagValue(clean, "UserMetadata") ?? base.userMetadata,
      supportOrdering: extractBooleanTag(clean, "SupportOrdering") ?? base.supportOrdering,
      autoDeleteOnIdle: extractTagValue(clean, "AutoDeleteOnIdle") ?? base.autoDeleteOnIdle,
      enablePartitioning: extractBooleanTag(clean, "EnablePartitioning") ?? base.enablePartitioning,
      availabilityStatus: extractTagValue(clean, "EntityAvailabilityStatus") ?? base.availabilityStatus,
      enableExpress: extractBooleanTag(clean, "EnableExpress") ?? base.enableExpress,
      maxMessageSizeInKilobytes: extractIntTag(clean, "MaxMessageSizeInKilobytes") ?? base.maxMessageSizeInKilobytes,
      updatedAt: now,
      accessedAt: now,
    };
  };

  const applySubscriptionXml = (base: AdminSubscriptionRecord, body: string): AdminSubscriptionRecord => {
    const desc = extractTagSection(body, "SubscriptionDescription")?.inner ?? body;
    const clean = stripNestedSections(desc, ["DefaultRuleDescription", "CountDetails"]);
    const now = new Date().toISOString();

    return {
      ...base,
      lockDuration: extractTagValue(clean, "LockDuration") ?? base.lockDuration,
      requiresSession: extractBooleanTag(clean, "RequiresSession") ?? base.requiresSession,
      defaultMessageTimeToLive: extractTagValue(clean, "DefaultMessageTimeToLive") ?? base.defaultMessageTimeToLive,
      deadLetteringOnMessageExpiration:
        extractBooleanTag(clean, "DeadLetteringOnMessageExpiration") ?? base.deadLetteringOnMessageExpiration,
      deadLetteringOnFilterEvaluationExceptions:
        extractBooleanTag(clean, "DeadLetteringOnFilterEvaluationExceptions")
        ?? base.deadLetteringOnFilterEvaluationExceptions,
      maxDeliveryCount: extractIntTag(clean, "MaxDeliveryCount") ?? base.maxDeliveryCount,
      enableBatchedOperations: extractBooleanTag(clean, "EnableBatchedOperations") ?? base.enableBatchedOperations,
      status: extractTagValue(clean, "Status") ?? base.status,
      forwardTo: extractTagValue(clean, "ForwardTo") ?? base.forwardTo,
      forwardDeadLetteredMessagesTo:
        extractTagValue(clean, "ForwardDeadLetteredMessagesTo") ?? base.forwardDeadLetteredMessagesTo,
      userMetadata: extractTagValue(clean, "UserMetadata") ?? base.userMetadata,
      autoDeleteOnIdle: extractTagValue(clean, "AutoDeleteOnIdle") ?? base.autoDeleteOnIdle,
      availabilityStatus: extractTagValue(clean, "EntityAvailabilityStatus") ?? base.availabilityStatus,
      updatedAt: now,
      accessedAt: now,
    };
  };

  const handleRequest = (request: AdminHttpRequest): AdminHttpResponse => {
    const method = request.method.toUpperCase();
    const url = request.url;
    const origin = entityOrigin(url);
    const decodedPath = decodeURIComponent(url.pathname).replace(/^\/+/, "").replace(/\/+$/, "");
    const isUpdate = getHeader(request.headers, "if-match") === "*";
    const body = request.body ?? "";

    // 1. Namespace info
    if (decodedPath.toLowerCase() === "$namespaceinfo" && method === "GET") {
      const opts = protocol.getOptions();
      const namespaceName = url.hostname.split(".")[0] || url.hostname;
      return makeResponse(
        200,
        ATOM_ENTRY_CONTENT_TYPE,
        serializeNamespaceEntry({
          id: `${origin}/$namespaceinfo`,
          name: namespaceName,
          messagingSku: tierToMessagingSku(opts.tier),
          createdAt,
          modifiedAt: createdAt,
        }),
      );
    }

    // 2. List queues: GET /$Resources/Queues
    if (decodedPath.toLowerCase() === "$resources/queues" && method === "GET") {
      for (const implicitQueue of protocol.getQueueNames()) {
        if (!topics.has(implicitQueue) && !queues.has(implicitQueue)) {
          queues.set(implicitQueue, defaultQueueRecord(implicitQueue));
        }
      }

      const allQueues = Array.from(queues.values()).sort((a, b) => a.name.localeCompare(b.name));
      const { skip, top } = parsePagination(url);
      const page = allQueues.slice(skip, skip + top);
      const nextHref = skip + top < allQueues.length ? buildNextLink(url, skip + top, top) : undefined;

      const entries = page.map((queue) => {
        const { counts, sizeInBytes } = queueCounts(queue.name);
        return serializeQueueEntry(`${origin}/${queue.name}`, queue, counts, sizeInBytes);
      });

      return makeResponse(
        200,
        ATOM_FEED_CONTENT_TYPE,
        serializeAtomFeed({
          title: "Queues",
          id: url.toString(),
          selfHref: url.toString(),
          nextHref,
          updated: new Date().toISOString(),
          entries,
        }),
      );
    }

    // 3. List topics: GET /$Resources/Topics
    if (decodedPath.toLowerCase() === "$resources/topics" && method === "GET") {
      const allTopics = Array.from(topics.values()).sort((a, b) => a.name.localeCompare(b.name));
      const { skip, top } = parsePagination(url);
      const page = allTopics.slice(skip, skip + top);
      const nextHref = skip + top < allTopics.length ? buildNextLink(url, skip + top, top) : undefined;

      const entries = page.map((topic) => {
        const subCount = subscriptions.get(topic.name)?.size ?? 0;
        const { counts, sizeInBytes } = queueCounts(topic.name);
        return serializeTopicEntry(`${origin}/${topic.name}`, topic, subCount, counts, sizeInBytes);
      });

      return makeResponse(
        200,
        ATOM_FEED_CONTENT_TYPE,
        serializeAtomFeed({
          title: "Topics",
          id: url.toString(),
          selfHref: url.toString(),
          nextHref,
          updated: new Date().toISOString(),
          entries,
        }),
      );
    }

    // 4. Rules list: GET /<topic>/Subscriptions/<sub>/Rules
    const rulesListMatch = /^(.+)\/Subscriptions\/([^/]+)\/Rules$/i.exec(decodedPath);
    if (rulesListMatch && method === "GET") {
      const [, topicName, subscriptionName] = rulesListMatch;
      if (!subscriptions.get(topicName)?.has(subscriptionName)) {
        return errorResponse(404, `The subscription '${subscriptionName}' on topic '${topicName}' could not be found.`);
      }

      const ruleMap = rules.get(subscriptionRuleKey(topicName, subscriptionName));
      const allRules = Array.from(ruleMap?.values() ?? []).sort((a, b) => a.name.localeCompare(b.name));
      const { skip, top } = parsePagination(url);
      const page = allRules.slice(skip, skip + top);
      const nextHref = skip + top < allRules.length ? buildNextLink(url, skip + top, top) : undefined;

      const entries = page.map((rule) =>
        serializeRuleEntry(
          `${origin}/${topicName}/Subscriptions/${subscriptionName}/Rules/${rule.name}`,
          rule,
        ),
      );

      return makeResponse(
        200,
        ATOM_FEED_CONTENT_TYPE,
        serializeAtomFeed({
          title: "Rules",
          id: url.toString(),
          selfHref: url.toString(),
          nextHref,
          updated: new Date().toISOString(),
          entries,
        }),
      );
    }

    // 5. Single rule: GET | PUT | DELETE /<topic>/Subscriptions/<sub>/Rules/<rule>
    const ruleMatch = /^(.+)\/Subscriptions\/([^/]+)\/Rules\/([^/]+)$/i.exec(decodedPath);
    if (ruleMatch) {
      const [, topicName, subscriptionName, ruleName] = ruleMatch;
      if (!subscriptions.get(topicName)?.has(subscriptionName)) {
        return errorResponse(404, `The subscription '${subscriptionName}' on topic '${topicName}' could not be found.`);
      }

      const ruleMapKey = subscriptionRuleKey(topicName, subscriptionName);
      const ruleMap = rules.get(ruleMapKey) ?? new Map<string, AdminRuleRecord>();
      rules.set(ruleMapKey, ruleMap);
      const ruleId = `${origin}/${topicName}/Subscriptions/${subscriptionName}/Rules/${ruleName}`;

      if (method === "GET") {
        const rule = ruleMap.get(ruleName);
        if (!rule) {
          return errorResponse(404, `The rule '${ruleName}' could not be found.`);
        }

        return makeResponse(200, ATOM_ENTRY_CONTENT_TYPE, serializeRuleEntry(ruleId, rule));
      }

      if (method === "PUT") {
        const existing = ruleMap.get(ruleName);
        if (isUpdate && !existing) {
          return errorResponse(404, `The rule '${ruleName}' could not be found.`);
        }
        if (!isUpdate && existing) {
          return errorResponse(409, `The rule '${ruleName}' already exists.`);
        }

        const desc = extractTagSection(body, "RuleDescription")?.inner ?? body;
        const parsed = parseRuleFromXml(desc);
        const now = new Date().toISOString();
        const record: AdminRuleRecord = {
          topicName,
          subscriptionName,
          name: ruleName,
          filter: parsed.filter,
          action: parsed.action,
          createdAt: existing?.createdAt ?? now,
          updatedAt: now,
        };
        ruleMap.set(ruleName, record);
        return makeResponse(existing ? 200 : 201, ATOM_ENTRY_CONTENT_TYPE, serializeRuleEntry(ruleId, record));
      }

      if (method === "DELETE") {
        const existing = ruleMap.get(ruleName);
        if (!existing) {
          return errorResponse(404, `The rule '${ruleName}' could not be found.`);
        }

        ruleMap.delete(ruleName);
        return makeResponse(200, ATOM_ENTRY_CONTENT_TYPE, serializeRuleEntry(ruleId, existing));
      }
    }

    // 6. Subscriptions list: GET /<topic>/Subscriptions
    const subsListMatch = /^(.+)\/Subscriptions$/i.exec(decodedPath);
    if (subsListMatch && method === "GET") {
      const [, topicName] = subsListMatch;
      if (!topics.has(topicName)) {
        return errorResponse(404, `The topic '${topicName}' could not be found.`);
      }

      const subMap = subscriptions.get(topicName);
      const allSubs = Array.from(subMap?.values() ?? []).sort((a, b) =>
        a.subscriptionName.localeCompare(b.subscriptionName),
      );
      const { skip, top } = parsePagination(url);
      const page = allSubs.slice(skip, skip + top);
      const nextHref = skip + top < allSubs.length ? buildNextLink(url, skip + top, top) : undefined;

      const entries = page.map((sub) => {
        const subPath = `${topicName}/Subscriptions/${sub.subscriptionName}`;
        const { counts } = queueCounts(subPath);
        return serializeSubscriptionEntry(`${origin}/${subPath}`, sub, counts);
      });

      return makeResponse(
        200,
        ATOM_FEED_CONTENT_TYPE,
        serializeAtomFeed({
          title: "Subscriptions",
          id: url.toString(),
          selfHref: url.toString(),
          nextHref,
          updated: new Date().toISOString(),
          entries,
        }),
      );
    }

    // 7. Single subscription: GET | PUT | DELETE /<topic>/Subscriptions/<sub>
    const subMatch = /^(.+)\/Subscriptions\/([^/]+)$/i.exec(decodedPath);
    if (subMatch) {
      const [, topicName, subscriptionName] = subMatch;
      if (!topics.has(topicName)) {
        return errorResponse(404, `The topic '${topicName}' could not be found.`);
      }

      const subMap = subscriptions.get(topicName) ?? new Map<string, AdminSubscriptionRecord>();
      subscriptions.set(topicName, subMap);
      const subPath = `${topicName}/Subscriptions/${subscriptionName}`;
      const subId = `${origin}/${subPath}`;

      if (method === "GET") {
        const sub = subMap.get(subscriptionName);
        if (!sub) {
          return errorResponse(404, `The subscription '${subscriptionName}' on topic '${topicName}' could not be found.`);
        }

        const { counts } = queueCounts(subPath);
        return makeResponse(200, ATOM_ENTRY_CONTENT_TYPE, serializeSubscriptionEntry(subId, sub, counts));
      }

      if (method === "PUT") {
        const existing = subMap.get(subscriptionName);
        if (isUpdate && !existing) {
          return errorResponse(404, `The subscription '${subscriptionName}' on topic '${topicName}' could not be found.`);
        }
        if (!isUpdate && existing) {
          return errorResponse(409, `The subscription '${subscriptionName}' already exists on topic '${topicName}'.`);
        }

        const base = existing ?? defaultSubscriptionRecord(topicName, subscriptionName);
        const updated = applySubscriptionXml(base, body);
        subMap.set(subscriptionName, updated);
        protocol.registerSubscription(topicName, subscriptionName);

        if (!existing) {
          const ruleMapKey = subscriptionRuleKey(topicName, subscriptionName);
          const ruleMap = new Map<string, AdminRuleRecord>();
          const defaultRuleSection = extractTagSection(body, "DefaultRuleDescription");
          const parsedDefault = defaultRuleSection ? parseRuleFromXml(defaultRuleSection.inner) : undefined;
          const ruleName = parsedDefault?.name || "$Default";
          ruleMap.set(ruleName, {
            topicName,
            subscriptionName,
            name: ruleName,
            filter: parsedDefault?.filter ?? { kind: "sql", sqlExpression: "1=1" },
            action: parsedDefault?.action ?? { kind: "empty" },
            createdAt: updated.createdAt,
            updatedAt: updated.updatedAt,
          });
          rules.set(ruleMapKey, ruleMap);
        }

        const { counts } = queueCounts(subPath);
        return makeResponse(existing ? 200 : 201, ATOM_ENTRY_CONTENT_TYPE, serializeSubscriptionEntry(subId, updated, counts));
      }

      if (method === "DELETE") {
        const existing = subMap.get(subscriptionName);
        if (!existing) {
          return errorResponse(404, `The subscription '${subscriptionName}' on topic '${topicName}' could not be found.`);
        }

        const { counts } = queueCounts(subPath);
        subMap.delete(subscriptionName);
        rules.delete(subscriptionRuleKey(topicName, subscriptionName));
        protocol.unregisterSubscription(topicName, subscriptionName);
        return makeResponse(200, ATOM_ENTRY_CONTENT_TYPE, serializeSubscriptionEntry(subId, existing, counts));
      }
    }

    // 8. Queue or Topic entity: GET | PUT | DELETE /<entityName>
    if (!decodedPath) {
      return errorResponse(400, "Missing entity path.");
    }

    const entityId = `${origin}/${decodedPath}`;

    if (method === "PUT") {
      const isTopic = /<(?:[\w-]+:)?TopicDescription(?:\s|>)/i.test(body);

      if (isTopic) {
        const existingTopic = topics.get(decodedPath);
        if (!isUpdate && (existingTopic || resolveQueue(decodedPath))) {
          return errorResponse(409, `The messaging entity '${decodedPath}' already exists.`);
        }
        if (isUpdate && !existingTopic) {
          return errorResponse(404, `The topic '${decodedPath}' could not be found.`);
        }

        const base = existingTopic ?? defaultTopicRecord(decodedPath);
        const updated = applyTopicXml(base, body);
        topics.set(decodedPath, updated);
        protocol.registerTopic(decodedPath);
        if (!subscriptions.has(decodedPath)) {
          subscriptions.set(decodedPath, new Map());
        }

        const subCount = subscriptions.get(decodedPath)?.size ?? 0;
        const { counts, sizeInBytes } = queueCounts(decodedPath);
        return makeResponse(
          existingTopic ? 200 : 201,
          ATOM_ENTRY_CONTENT_TYPE,
          serializeTopicEntry(entityId, updated, subCount, counts, sizeInBytes),
        );
      }

      const existingQueue = resolveQueue(decodedPath);
      if (!isUpdate && (existingQueue || topics.has(decodedPath))) {
        return errorResponse(409, `The messaging entity '${decodedPath}' already exists.`);
      }
      if (isUpdate && !existingQueue) {
        return errorResponse(404, `The queue '${decodedPath}' could not be found.`);
      }

      const base = existingQueue ?? defaultQueueRecord(decodedPath);
      const updated = applyQueueXml(base, body);
      queues.set(decodedPath, updated);
      const { counts, sizeInBytes } = queueCounts(decodedPath);
      return makeResponse(
        existingQueue ? 200 : 201,
        ATOM_ENTRY_CONTENT_TYPE,
        serializeQueueEntry(entityId, updated, counts, sizeInBytes),
      );
    }

    if (method === "GET") {
      const topic = topics.get(decodedPath);
      if (topic) {
        const subCount = subscriptions.get(decodedPath)?.size ?? 0;
        const { counts, sizeInBytes } = queueCounts(decodedPath);
        return makeResponse(
          200,
          ATOM_ENTRY_CONTENT_TYPE,
          serializeTopicEntry(entityId, topic, subCount, counts, sizeInBytes),
        );
      }

      const queue = resolveQueue(decodedPath);
      if (queue) {
        const { counts, sizeInBytes } = queueCounts(decodedPath);
        return makeResponse(
          200,
          ATOM_ENTRY_CONTENT_TYPE,
          serializeQueueEntry(entityId, queue, counts, sizeInBytes),
        );
      }

      return errorResponse(404, `The messaging entity '${decodedPath}' could not be found.`);
    }

    if (method === "DELETE") {
      const topic = topics.get(decodedPath);
      if (topic) {
        const subMap = subscriptions.get(decodedPath);
        const subCount = subMap?.size ?? 0;
        const { counts, sizeInBytes } = queueCounts(decodedPath);

        if (subMap) {
          for (const subName of subMap.keys()) {
            const subPath = `${decodedPath}/Subscriptions/${subName}`;
            rules.delete(subPath);
            protocol.deleteEntityData(subPath);
          }
        }

        subscriptions.delete(decodedPath);
        topics.delete(decodedPath);
        protocol.unregisterTopic(decodedPath);
        return makeResponse(
          200,
          ATOM_ENTRY_CONTENT_TYPE,
          serializeTopicEntry(entityId, topic, subCount, counts, sizeInBytes),
        );
      }

      const queue = resolveQueue(decodedPath);
      if (queue) {
        const { counts, sizeInBytes } = queueCounts(decodedPath);
        queues.delete(decodedPath);
        protocol.deleteEntityData(decodedPath);
        return makeResponse(
          200,
          ATOM_ENTRY_CONTENT_TYPE,
          serializeQueueEntry(entityId, queue, counts, sizeInBytes),
        );
      }

      return errorResponse(404, `The messaging entity '${decodedPath}' could not be found.`);
    }

    return errorResponse(405, `Method ${method} is not allowed.`);
  };

  return {
    handleRequest,
    reset(): void {
      queues.clear();
      topics.clear();
      subscriptions.clear();
      rules.clear();
    },
  };
}
