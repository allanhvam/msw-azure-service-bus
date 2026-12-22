import {
  createServiceBusAdminService,
  type ServiceBusAdminService,
} from "./admin/adminService.js";
import { AmqpProtocolEmulator } from "./amqp/emulator.js";
import type { ClientConnection } from "./amqp/emulator/client.js";
import { parseAmqpFrame } from "./amqp/frame.js";
import { AmqpFrameReader, DEFAULT_MAX_FRAME_SIZE } from "./amqp/frameReader.js";
import type { QueueMessage } from "./amqp/types/emulator.js";
import type { ServiceBusTier } from "./amqp/types/ServiceBusTier.js";

export type ServiceBusOptions = {
  verbose?: boolean;
  lockDurationInMs?: number;
  maxDeliveryCount?: number;
  /**
   * Namespace SKU tier used to apply tier-specific quotas (for example max message size).
   * Defaults to `"basic"` when omitted.
   *
   * @see https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-quotas
   */
  tier?: ServiceBusTier;
};

export type EmulatorClientSession = {
  readonly connectionId: string;
  handleChunk: (bytes: Uint8Array) => Uint8Array[];
  disconnect: () => void;
};

export type ServiceBusEmulator = {
  readonly protocol: AmqpProtocolEmulator;
  readonly admin: ServiceBusAdminService;
  readonly verbose: boolean;
  setOptions: (options: ServiceBusOptions) => void;
  attachClient: (
    client: ClientConnection,
    options?: { connectionId?: string; maxFrameSize?: number },
  ) => EmulatorClientSession;
  reset: () => void;
};

function createConnectionId(): string {
  return `${Date.now()}-${Math.random().toString(16).slice(2)}`;
}

export function createServiceBusEmulator(options: ServiceBusOptions = {}): ServiceBusEmulator {
  const queues = new Map<string, QueueMessage[]>();
  const protocol = new AmqpProtocolEmulator(queues);
  const admin = createServiceBusAdminService(protocol);
  let verbose = options.verbose ?? false;

  const applyOptions = (next: ServiceBusOptions) => {
    if (typeof next.verbose === "boolean") {
      verbose = next.verbose;
    }

    protocol.setOptions({
      debugEnabled: next.verbose,
      lockDurationInMs: next.lockDurationInMs,
      maxDeliveryCount: next.maxDeliveryCount,
      tier: next.tier,
    });
  };

  applyOptions({
    verbose: options.verbose ?? false,
    lockDurationInMs: options.lockDurationInMs ?? 60_000,
    maxDeliveryCount: options.maxDeliveryCount ?? 10,
    tier: options.tier ?? "basic",
  });

  return {
    protocol,
    admin,
    get verbose() {
      return verbose;
    },
    setOptions: applyOptions,
    attachClient(client, attachOptions = {}) {
      const connectionId = attachOptions.connectionId ?? createConnectionId();
      const frameReader = new AmqpFrameReader({
        maxFrameSize: attachOptions.maxFrameSize ?? DEFAULT_MAX_FRAME_SIZE,
      });

      protocol.createConnection(connectionId, client);

      return {
        connectionId,
        handleChunk(bytes: Uint8Array): Uint8Array[] {
          const frames = frameReader.push(bytes);

          for (const frameBytes of frames) {
            const parsedFrame = parseAmqpFrame(frameBytes);
            protocol.handleMessage(connectionId, client, frameBytes, parsedFrame);
          }

          return frames;
        },
        disconnect(): void {
          frameReader.reset();
          protocol.removeConnection(connectionId);
        },
      };
    },
    reset(): void {
      protocol.reset();
      queues.clear();
      admin.reset();
    },
  };
}
