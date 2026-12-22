import { http, HttpResponse, ws } from "msw";
import { parseServiceBusAmqpRequest, toBytes } from "./amqp/frame.js";
import type { AmqpPerformative } from "./amqp/types/protocol.js";
import { createServiceBusEmulator, type ServiceBusOptions } from "./emulator.js";

export type { ServiceBusOptions } from "./emulator.js";

export type ServiceBusAmqpRequest = {
  timestamp: string;
  connectionUrl: string;
  messageType: "protocol-header" | "amqp-frame" | "text" | "binary";
  byteLength: number;
  hexPreview: string;
  textPreview?: string;
  bodyText?: string;
  frame?: {
    channel: number;
    size: number;
    doff: number;
    type: number;
    performative?: AmqpPerformative;
  };
};

function isServiceBusAdminRequest(request: Request, url: URL): boolean {
  if (!url.searchParams.has("api-version")) {
    return false;
  }

  const auth = request.headers.get("authorization") ?? "";
  if (auth.startsWith("SharedAccessSignature ")) {
    return true;
  }

  const contentType = request.headers.get("content-type") ?? "";
  if (contentType.toLowerCase().includes("application/atom+xml")) {
    return true;
  }

  const pathname = url.pathname.toLowerCase();
  if (
    pathname === "/$namespaceinfo"
    || pathname === "/$resources/queues"
    || pathname === "/$resources/topics"
    || pathname.includes("/subscriptions")
  ) {
    return true;
  }

  return auth.startsWith("Bearer ") && url.hostname.toLowerCase().includes("servicebus");
}

export function handlers({ options = {} }: { options?: ServiceBusOptions } = {}) {
  const targetEmulator = createServiceBusEmulator(options);

  const serviceBusWs = ws.link(/^wss:\/\/.*\/\$servicebus\/websocket(?:\?.*)?$/);

  const serviceBusAdminHttp = http.all(/^https:\/\/[^/]+\/.*$/, async ({ request }) => {
    const url = new URL(request.url);
    if (!isServiceBusAdminRequest(request, url)) {
      return undefined;
    }

    const headers: Record<string, string | undefined> = {};
    request.headers.forEach((value, key) => {
      headers[key] = value;
    });

    const method = request.method.toUpperCase();
    const body = method === "GET" || method === "HEAD" ? undefined : await request.text();

    if (targetEmulator.verbose) {
      console.log("[MSW ServiceBus] Admin request", { method, url: request.url });
    }

    const response = targetEmulator.admin.handleRequest({ method, url, headers, body });
    return new HttpResponse(response.body, {
      status: response.status,
      headers: response.headers,
    });
  });

  return [
    serviceBusAdminHttp,
    serviceBusWs.addEventListener("connection", ({ client }) => {
      const session = targetEmulator.attachClient(client);

      client.addEventListener("message", async ({ data }) => {
        const bytes = await toBytes(data);
        if (!bytes) {
          return;
        }

        const verbose = targetEmulator.verbose;
        if (verbose) {
          const parsedRequest = parseServiceBusAmqpRequest(data, bytes);
          const amqpRequest: ServiceBusAmqpRequest = {
            timestamp: new Date().toISOString(),
            connectionUrl: client.url.toString(),
            messageType: parsedRequest.messageType,
            byteLength: parsedRequest.byteLength,
            hexPreview: parsedRequest.hexPreview,
            textPreview: parsedRequest.textPreview,
            bodyText: parsedRequest.bodyText,
            frame: parsedRequest.frame,
          };

          console.log("[MSW ServiceBus] AMQP request", {
            messageType: amqpRequest.messageType,
            byteLength: amqpRequest.byteLength,
            hexPreview: amqpRequest.hexPreview,
            bodyText: amqpRequest.bodyText,
            performative: amqpRequest.frame?.performative,
            channel: amqpRequest.frame?.channel,
          });
        }

        session.handleChunk(bytes);
      });

      client.addEventListener("close", () => {
        session.disconnect();

        if (targetEmulator.verbose) {
          console.log("[MSW ServiceBus] connection closed", { connectionId: session.connectionId });
        }
      });
    }),
  ];
}
