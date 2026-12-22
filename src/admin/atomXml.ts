export type AdminCountDetails = {
  activeMessageCount: number;
  deadLetterMessageCount: number;
  scheduledMessageCount: number;
  transferMessageCount: number;
  transferDeadLetterMessageCount: number;
};

export type AdminQueueRecord = {
  name: string;
  lockDuration: string;
  maxSizeInMegabytes: number;
  requiresDuplicateDetection: boolean;
  requiresSession: boolean;
  defaultMessageTimeToLive: string;
  deadLetteringOnMessageExpiration: boolean;
  duplicateDetectionHistoryTimeWindow: string;
  maxDeliveryCount: number;
  enableBatchedOperations: boolean;
  status: string;
  forwardTo?: string;
  forwardDeadLetteredMessagesTo?: string;
  userMetadata?: string;
  autoDeleteOnIdle: string;
  enablePartitioning: boolean;
  availabilityStatus: string;
  enableExpress: boolean;
  maxMessageSizeInKilobytes?: number;
  createdAt: string;
  updatedAt: string;
  accessedAt: string;
};

export type AdminTopicRecord = {
  name: string;
  defaultMessageTimeToLive: string;
  maxSizeInMegabytes: number;
  requiresDuplicateDetection: boolean;
  duplicateDetectionHistoryTimeWindow: string;
  enableBatchedOperations: boolean;
  status: string;
  userMetadata?: string;
  supportOrdering: boolean;
  autoDeleteOnIdle: string;
  enablePartitioning: boolean;
  availabilityStatus: string;
  enableExpress: boolean;
  maxMessageSizeInKilobytes?: number;
  createdAt: string;
  updatedAt: string;
  accessedAt: string;
};

export type AdminSubscriptionRecord = {
  topicName: string;
  subscriptionName: string;
  lockDuration: string;
  requiresSession: boolean;
  defaultMessageTimeToLive: string;
  deadLetteringOnMessageExpiration: boolean;
  deadLetteringOnFilterEvaluationExceptions: boolean;
  maxDeliveryCount: number;
  enableBatchedOperations: boolean;
  status: string;
  forwardTo?: string;
  forwardDeadLetteredMessagesTo?: string;
  userMetadata?: string;
  autoDeleteOnIdle: string;
  availabilityStatus: string;
  createdAt: string;
  updatedAt: string;
  accessedAt: string;
};

export type AdminKeyValueEntry = {
  key: string;
  type: "string" | "double" | "int" | "boolean" | "dateTime";
  value: string;
};

export type AdminRuleFilter =
  | {
    kind: "sql";
    sqlExpression: string;
    parameters?: AdminKeyValueEntry[];
  }
  | {
    kind: "correlation";
    correlationId?: string;
    label?: string;
    to?: string;
    replyTo?: string;
    replyToSessionId?: string;
    sessionId?: string;
    messageId?: string;
    contentType?: string;
    properties?: AdminKeyValueEntry[];
  };

export type AdminRuleAction =
  | { kind: "empty" }
  | {
    kind: "sql";
    sqlExpression: string;
    parameters?: AdminKeyValueEntry[];
  };

export type AdminRuleRecord = {
  topicName: string;
  subscriptionName: string;
  name: string;
  filter: AdminRuleFilter;
  action: AdminRuleAction;
  createdAt: string;
  updatedAt: string;
};

const ATOM_NS = "http://www.w3.org/2005/Atom";
const SB_CONNECT_NS = "http://schemas.microsoft.com/netservices/2010/10/servicebus/connect";
const XSI_NS = "http://www.w3.org/2001/XMLSchema-instance";
const SB_COUNT_NS = "http://schemas.microsoft.com/netservices/2011/06/servicebus";
const XSD_NS = "http://www.w3.org/2001/XMLSchema";

export function escapeXml(value: string): string {
  return value
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&apos;");
}

export function unescapeXml(value: string): string {
  return value
    .replace(/&lt;/g, "<")
    .replace(/&gt;/g, ">")
    .replace(/&quot;/g, '"')
    .replace(/&apos;/g, "'")
    .replace(/&amp;/g, "&");
}

function xmlTag(name: string, value: string | number | boolean | undefined): string {
  if (value === undefined) {
    return "";
  }

  return `<${name}>${escapeXml(String(value))}</${name}>`;
}

export function extractTagSection(xml: string, tagName: string): { attrs: string; inner: string } | undefined {
  const regex = new RegExp(`<(?:[\\w-]+:)?${tagName}(\\s[^>]*)?>([\\s\\S]*?)</(?:[\\w-]+:)?${tagName}>`);
  const match = regex.exec(xml);
  if (match) {
    return { attrs: match[1] ?? "", inner: match[2] };
  }

  const selfClosingRegex = new RegExp(`<(?:[\\w-]+:)?${tagName}(\\s[^>]*)?\\s*/>`);
  const selfClosing = selfClosingRegex.exec(xml);
  if (selfClosing) {
    return { attrs: selfClosing[1] ?? "", inner: "" };
  }

  return undefined;
}

export function extractTagValue(xml: string, tagName: string): string | undefined {
  const section = extractTagSection(xml, tagName);
  if (!section) {
    return undefined;
  }

  return unescapeXml(section.inner);
}

export function extractBooleanTag(xml: string, tagName: string): boolean | undefined {
  const value = extractTagValue(xml, tagName);
  if (value === "true") {
    return true;
  }

  if (value === "false") {
    return false;
  }

  return undefined;
}

export function extractIntTag(xml: string, tagName: string): number | undefined {
  const value = extractTagValue(xml, tagName);
  if (value === undefined || value.trim() === "") {
    return undefined;
  }

  const parsed = Number.parseInt(value, 10);
  return Number.isNaN(parsed) ? undefined : parsed;
}

function normalizeXsdType(rawType: string | undefined): AdminKeyValueEntry["type"] {
  if (!rawType) {
    return "string";
  }

  const local = rawType.includes(":") ? rawType.slice(rawType.indexOf(":") + 1) : rawType;
  switch (local) {
    case "double":
    case "float":
    case "decimal":
      return "double";
    case "int":
    case "long":
    case "short":
      return "int";
    case "boolean":
      return "boolean";
    case "dateTime":
      return "dateTime";
    default:
      return "string";
  }
}

export function extractKeyValuePairs(xml: string, containerTag: string): AdminKeyValueEntry[] | undefined {
  const container = extractTagSection(xml, containerTag);
  if (!container || !container.inner.trim()) {
    return undefined;
  }

  const entries: AdminKeyValueEntry[] = [];
  const itemRegex = /<(?:[\w-]+:)?KeyValueOfstringanyType(?:\s[^>]*)?>([\s\S]*?)<\/(?:[\w-]+:)?KeyValueOfstringanyType>/g;

  for (const match of container.inner.matchAll(itemRegex)) {
    const body = match[1];
    const key = extractTagValue(body, "Key");
    const valueSection = extractTagSection(body, "Value");
    if (key === undefined || !valueSection) {
      continue;
    }

    const typeMatch = /(?:[\w-]+:)?type="([^"]+)"/.exec(valueSection.attrs);
    entries.push({
      key,
      type: normalizeXsdType(typeMatch?.[1]),
      value: unescapeXml(valueSection.inner),
    });
  }

  return entries.length > 0 ? entries : undefined;
}

export function parseRuleFromXml(xml: string): { filter: AdminRuleFilter; action: AdminRuleAction; name?: string } {
  const filterSection = extractTagSection(xml, "Filter");
  const actionSection = extractTagSection(xml, "Action");
  const name = extractTagValue(xml, "Name");

  let filter: AdminRuleFilter = { kind: "sql", sqlExpression: "1=1" };
  if (filterSection) {
    const typeMatch = /(?:[\w-]+:)?type="([^"]+)"/.exec(filterSection.attrs);
    const filterType = typeMatch?.[1] ?? "";
    const sqlExpression = extractTagValue(filterSection.inner, "SqlExpression");

    if (filterType.includes("CorrelationFilter") || (sqlExpression === undefined && !filterType.includes("SqlFilter"))) {
      filter = {
        kind: "correlation",
        correlationId: extractTagValue(filterSection.inner, "CorrelationId"),
        label: extractTagValue(filterSection.inner, "Label"),
        to: extractTagValue(filterSection.inner, "To"),
        replyTo: extractTagValue(filterSection.inner, "ReplyTo"),
        replyToSessionId: extractTagValue(filterSection.inner, "ReplyToSessionId"),
        sessionId: extractTagValue(filterSection.inner, "SessionId"),
        messageId: extractTagValue(filterSection.inner, "MessageId"),
        contentType: extractTagValue(filterSection.inner, "ContentType"),
        properties: extractKeyValuePairs(filterSection.inner, "Properties"),
      };
    } else {
      filter = {
        kind: "sql",
        sqlExpression: sqlExpression ?? "1=1",
        parameters: extractKeyValuePairs(filterSection.inner, "Parameters"),
      };
    }
  }

  let action: AdminRuleAction = { kind: "empty" };
  if (actionSection) {
    const sqlExpression = extractTagValue(actionSection.inner, "SqlExpression");
    if (sqlExpression !== undefined) {
      action = {
        kind: "sql",
        sqlExpression,
        parameters: extractKeyValuePairs(actionSection.inner, "Parameters"),
      };
    }
  }

  return { filter, action, name };
}

function serializeKeyValuePairs(containerTag: string, entries: AdminKeyValueEntry[] | undefined): string {
  if (!entries || entries.length === 0) {
    return "";
  }

  const items = entries.map((entry) =>
    "<KeyValueOfstringanyType>"
    + xmlTag("Key", entry.key)
    + `<Value i:type="d5p1:${entry.type}" xmlns:d5p1="${XSD_NS}">${escapeXml(entry.value)}</Value>`
    + "</KeyValueOfstringanyType>",
  );

  return `<${containerTag}>${items.join("")}</${containerTag}>`;
}

function serializeCountDetails(counts: AdminCountDetails): string {
  return `<CountDetails xmlns:d2p1="${SB_COUNT_NS}">`
    + `<d2p1:ActiveMessageCount>${counts.activeMessageCount}</d2p1:ActiveMessageCount>`
    + `<d2p1:DeadLetterMessageCount>${counts.deadLetterMessageCount}</d2p1:DeadLetterMessageCount>`
    + `<d2p1:ScheduledMessageCount>${counts.scheduledMessageCount}</d2p1:ScheduledMessageCount>`
    + `<d2p1:TransferMessageCount>${counts.transferMessageCount}</d2p1:TransferMessageCount>`
    + `<d2p1:TransferDeadLetterMessageCount>${counts.transferDeadLetterMessageCount}</d2p1:TransferDeadLetterMessageCount>`
    + "</CountDetails>";
}

function serializeAtomEntry(params: {
  id: string;
  title: string;
  published: string;
  updated: string;
  rootTag: string;
  bodyXml: string;
}): string {
  return `<entry xmlns="${ATOM_NS}">`
    + `<id>${escapeXml(params.id)}</id>`
    + `<title type="text">${escapeXml(params.title)}</title>`
    + `<published>${escapeXml(params.published)}</published>`
    + `<updated>${escapeXml(params.updated)}</updated>`
    + `<content type="application/xml">`
    + `<${params.rootTag} xmlns="${SB_CONNECT_NS}" xmlns:i="${XSI_NS}">`
    + params.bodyXml
    + `</${params.rootTag}>`
    + "</content>"
    + "</entry>";
}

export function serializeAtomFeed(params: {
  title: string;
  id: string;
  selfHref: string;
  nextHref?: string;
  updated: string;
  entries: string[];
}): string {
  const nextLink = params.nextHref
    ? `<link rel="next" href="${escapeXml(params.nextHref)}" />`
    : "";

  return `<feed xmlns="${ATOM_NS}">`
    + `<title type="text">${escapeXml(params.title)}</title>`
    + `<id>${escapeXml(params.id)}</id>`
    + `<updated>${escapeXml(params.updated)}</updated>`
    + `<link rel="self" href="${escapeXml(params.selfHref)}" />`
    + nextLink
    + params.entries.join("")
    + "</feed>";
}

export function serializeNamespaceEntry(params: {
  id: string;
  name: string;
  messagingSku: "Basic" | "Standard" | "Premium";
  createdAt: string;
  modifiedAt: string;
}): string {
  const messagingUnits = params.messagingSku === "Premium" ? xmlTag("MessagingUnits", 1) : "";
  const bodyXml =
    xmlTag("CreatedTime", params.createdAt)
    + xmlTag("MessagingSKU", params.messagingSku)
    + messagingUnits
    + xmlTag("ModifiedTime", params.modifiedAt)
    + xmlTag("Name", params.name);

  return serializeAtomEntry({
    id: params.id,
    title: params.name,
    published: params.createdAt,
    updated: params.modifiedAt,
    rootTag: "NamespaceInfo",
    bodyXml,
  });
}

export function serializeQueueEntry(
  id: string,
  queue: AdminQueueRecord,
  counts: AdminCountDetails,
  sizeInBytes: number,
): string {
  const totalCount = counts.activeMessageCount + counts.deadLetterMessageCount + counts.scheduledMessageCount;
  const bodyXml =
    xmlTag("LockDuration", queue.lockDuration)
    + xmlTag("MaxSizeInMegabytes", queue.maxSizeInMegabytes)
    + xmlTag("RequiresDuplicateDetection", queue.requiresDuplicateDetection)
    + xmlTag("RequiresSession", queue.requiresSession)
    + xmlTag("DefaultMessageTimeToLive", queue.defaultMessageTimeToLive)
    + xmlTag("DeadLetteringOnMessageExpiration", queue.deadLetteringOnMessageExpiration)
    + xmlTag("DuplicateDetectionHistoryTimeWindow", queue.duplicateDetectionHistoryTimeWindow)
    + xmlTag("MaxDeliveryCount", queue.maxDeliveryCount)
    + xmlTag("EnableBatchedOperations", queue.enableBatchedOperations)
    + xmlTag("SizeInBytes", sizeInBytes)
    + xmlTag("MessageCount", totalCount)
    + xmlTag("Status", queue.status)
    + xmlTag("CreatedAt", queue.createdAt)
    + xmlTag("UpdatedAt", queue.updatedAt)
    + xmlTag("AccessedAt", queue.accessedAt)
    + xmlTag("ForwardTo", queue.forwardTo)
    + xmlTag("UserMetadata", queue.userMetadata)
    + xmlTag("AutoDeleteOnIdle", queue.autoDeleteOnIdle)
    + xmlTag("EnablePartitioning", queue.enablePartitioning)
    + xmlTag("ForwardDeadLetteredMessagesTo", queue.forwardDeadLetteredMessagesTo)
    + xmlTag("EntityAvailabilityStatus", queue.availabilityStatus)
    + xmlTag("EnableExpress", queue.enableExpress)
    + xmlTag("MaxMessageSizeInKilobytes", queue.maxMessageSizeInKilobytes)
    + serializeCountDetails(counts);

  return serializeAtomEntry({
    id,
    title: queue.name,
    published: queue.createdAt,
    updated: queue.updatedAt,
    rootTag: "QueueDescription",
    bodyXml,
  });
}

export function serializeTopicEntry(
  id: string,
  topic: AdminTopicRecord,
  subscriptionCount: number,
  counts: AdminCountDetails,
  sizeInBytes: number,
): string {
  const bodyXml =
    xmlTag("DefaultMessageTimeToLive", topic.defaultMessageTimeToLive)
    + xmlTag("MaxSizeInMegabytes", topic.maxSizeInMegabytes)
    + xmlTag("RequiresDuplicateDetection", topic.requiresDuplicateDetection)
    + xmlTag("DuplicateDetectionHistoryTimeWindow", topic.duplicateDetectionHistoryTimeWindow)
    + xmlTag("EnableBatchedOperations", topic.enableBatchedOperations)
    + xmlTag("SizeInBytes", sizeInBytes)
    + xmlTag("Status", topic.status)
    + xmlTag("CreatedAt", topic.createdAt)
    + xmlTag("UpdatedAt", topic.updatedAt)
    + xmlTag("AccessedAt", topic.accessedAt)
    + xmlTag("SupportOrdering", topic.supportOrdering)
    + xmlTag("UserMetadata", topic.userMetadata)
    + xmlTag("AutoDeleteOnIdle", topic.autoDeleteOnIdle)
    + xmlTag("EnablePartitioning", topic.enablePartitioning)
    + xmlTag("EntityAvailabilityStatus", topic.availabilityStatus)
    + xmlTag("SubscriptionCount", subscriptionCount)
    + xmlTag("EnableExpress", topic.enableExpress)
    + xmlTag("MaxMessageSizeInKilobytes", topic.maxMessageSizeInKilobytes)
    + serializeCountDetails(counts);

  return serializeAtomEntry({
    id,
    title: topic.name,
    published: topic.createdAt,
    updated: topic.updatedAt,
    rootTag: "TopicDescription",
    bodyXml,
  });
}

export function serializeSubscriptionEntry(
  id: string,
  subscription: AdminSubscriptionRecord,
  counts: AdminCountDetails,
): string {
  const totalCount = counts.activeMessageCount + counts.deadLetterMessageCount + counts.scheduledMessageCount;
  const bodyXml =
    xmlTag("LockDuration", subscription.lockDuration)
    + xmlTag("RequiresSession", subscription.requiresSession)
    + xmlTag("DefaultMessageTimeToLive", subscription.defaultMessageTimeToLive)
    + xmlTag("DeadLetteringOnMessageExpiration", subscription.deadLetteringOnMessageExpiration)
    + xmlTag("DeadLetteringOnFilterEvaluationExceptions", subscription.deadLetteringOnFilterEvaluationExceptions)
    + xmlTag("MessageCount", totalCount)
    + xmlTag("MaxDeliveryCount", subscription.maxDeliveryCount)
    + xmlTag("EnableBatchedOperations", subscription.enableBatchedOperations)
    + xmlTag("Status", subscription.status)
    + xmlTag("CreatedAt", subscription.createdAt)
    + xmlTag("UpdatedAt", subscription.updatedAt)
    + xmlTag("AccessedAt", subscription.accessedAt)
    + xmlTag("ForwardTo", subscription.forwardTo)
    + xmlTag("UserMetadata", subscription.userMetadata)
    + xmlTag("ForwardDeadLetteredMessagesTo", subscription.forwardDeadLetteredMessagesTo)
    + xmlTag("AutoDeleteOnIdle", subscription.autoDeleteOnIdle)
    + xmlTag("EntityAvailabilityStatus", subscription.availabilityStatus)
    + serializeCountDetails(counts);

  return serializeAtomEntry({
    id,
    title: subscription.subscriptionName,
    published: subscription.createdAt,
    updated: subscription.updatedAt,
    rootTag: "SubscriptionDescription",
    bodyXml,
  });
}

export function serializeRuleEntry(id: string, rule: AdminRuleRecord): string {
  let filterXml: string;
  if (rule.filter.kind === "sql") {
    filterXml = `<Filter i:type="SqlFilter">`
      + xmlTag("SqlExpression", rule.filter.sqlExpression)
      + serializeKeyValuePairs("Parameters", rule.filter.parameters)
      + "</Filter>";
  } else {
    filterXml = `<Filter i:type="CorrelationFilter">`
      + xmlTag("CorrelationId", rule.filter.correlationId)
      + xmlTag("MessageId", rule.filter.messageId)
      + xmlTag("To", rule.filter.to)
      + xmlTag("ReplyTo", rule.filter.replyTo)
      + xmlTag("Label", rule.filter.label)
      + xmlTag("SessionId", rule.filter.sessionId)
      + xmlTag("ReplyToSessionId", rule.filter.replyToSessionId)
      + xmlTag("ContentType", rule.filter.contentType)
      + serializeKeyValuePairs("Properties", rule.filter.properties)
      + "</Filter>";
  }

  let actionXml: string;
  if (rule.action.kind === "sql") {
    actionXml = `<Action i:type="SqlRuleAction">`
      + xmlTag("SqlExpression", rule.action.sqlExpression)
      + serializeKeyValuePairs("Parameters", rule.action.parameters)
      + "</Action>";
  } else {
    actionXml = `<Action i:type="EmptyRuleAction" />`;
  }

  const bodyXml =
    filterXml
    + actionXml
    + xmlTag("CreatedAt", rule.createdAt)
    + xmlTag("Name", rule.name);

  return serializeAtomEntry({
    id,
    title: rule.name,
    published: rule.createdAt,
    updated: rule.updatedAt,
    rootTag: "RuleDescription",
    bodyXml,
  });
}

export function serializeAdminError(code: number, detail: string): string {
  return `<Error><Code>${code}</Code><Detail>${escapeXml(detail)}</Detail></Error>`;
}
