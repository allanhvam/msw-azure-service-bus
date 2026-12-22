import { ws } from "msw";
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

export function handlers({ options = {} }: { options?: ServiceBusOptions } = {}) {
  const targetEmulator = createServiceBusEmulator(options);

  const serviceBusWs = ws.link(/^wss:\/\/.*\/\$servicebus\/websocket(?:\?.*)?$/);

  return [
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
