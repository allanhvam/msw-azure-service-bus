import { createServer, type AddressInfo, type Server, type Socket } from "node:net";
import type { ClientConnection } from "../amqp/emulator/client.js";
import { DEFAULT_MAX_FRAME_SIZE } from "../amqp/frameReader.js";
import {
  createServiceBusEmulator,
  type ServiceBusEmulator,
  type ServiceBusOptions,
} from "../emulator.js";
import {
  createAdminServer,
  type AdminTlsOptions,
  type ServiceBusAdminServer,
} from "./adminServer.js";

export type { ServiceBusEmulator, ServiceBusOptions } from "../emulator.js";
export { createServiceBusEmulator } from "../emulator.js";
export {
  createAdminServer,
  type AdminServerOptions,
  type AdminTlsOptions,
  type ServiceBusAdminServer,
} from "./adminServer.js";

export type TcpAdminServerOptions = {
  /** Host interface to bind the admin HTTP(S) server to. Defaults to the TCP server's `host`. */
  host?: string;
  /** Port for the admin HTTP(S) server. Defaults to `5300`. Pass `0` for an ephemeral port. */
  port?: number;
  /** Optional TLS credentials to serve HTTPS for `ServiceBusAdministrationClient`. */
  tls?: AdminTlsOptions;
};

export type TcpServerOptions = {
  /** Host interface to bind to. Defaults to `"127.0.0.1"`. */
  host?: string;
  /** TCP port to listen on. Defaults to `5672`. Pass `0` for an ephemeral port. */
  port?: number;
  /** Existing emulator instance to share across TCP servers. */
  emulator?: ServiceBusEmulator;
  /** Emulator options used when creating a new emulator instance. */
  options?: ServiceBusOptions;
  /** Maximum accepted AMQP frame length in bytes. Defaults to 4 MiB. */
  maxFrameSize?: number;
  /** SharedAccessKeyName placed in the generated `connectionString`. */
  sharedAccessKeyName?: string;
  /** Base64 SharedAccessKey placed in the generated `connectionString`. */
  sharedAccessKey?: string;
  /** Optional Administration API HTTP(S) server sharing this TCP server's emulator. */
  admin?: boolean | TcpAdminServerOptions;
};

export type ServiceBusTcpServer = {
  readonly server: Server;
  readonly host: string;
  readonly port: number;
  readonly connectionString: string;
  readonly emulator: ServiceBusEmulator;
  readonly adminServer?: ServiceBusAdminServer;
  readonly adminPort?: number;
  readonly adminUrl?: string;
  readonly adminConnectionString?: string;
  close: () => Promise<void>;
};

const DEFAULT_KEY_NAME = "RootManageSharedAccessKey";
const DEFAULT_KEY = Buffer.from("msw-azure-service-bus-local-emulator-key").toString("base64");

function formatConnectionHost(host: string): string {
  if (host === "0.0.0.0") {
    return "127.0.0.1";
  }

  if (host === "::") {
    return "[::1]";
  }

  if (host.includes(":") && !host.startsWith("[")) {
    return `[${host}]`;
  }

  return host;
}

export async function createTcpServer(config: TcpServerOptions = {}): Promise<ServiceBusTcpServer> {
  const host = config.host ?? "127.0.0.1";
  const requestedPort = config.port ?? 5672;
  const maxFrameSize = config.maxFrameSize ?? DEFAULT_MAX_FRAME_SIZE;
  const emulator = config.emulator ?? createServiceBusEmulator(config.options);
  const sharedAccessKeyName = config.sharedAccessKeyName ?? DEFAULT_KEY_NAME;
  const sharedAccessKey = config.sharedAccessKey ?? DEFAULT_KEY;

  const sockets = new Set<Socket>();

  const server = createServer((socket) => {
    sockets.add(socket);

    const client: ClientConnection = {
      send(data: ArrayBuffer) {
        if (!socket.destroyed && socket.writable) {
          socket.write(Buffer.from(data));
        }
      },
      close() {
        if (!socket.destroyed) {
          socket.end();
        }
      },
    };

    const session = emulator.attachClient(client, { maxFrameSize });
    let closed = false;

    const cleanup = () => {
      if (closed) {
        return;
      }

      closed = true;
      sockets.delete(socket);
      session.disconnect();
    };

    socket.on("data", (chunk: Buffer) => {
      try {
        session.handleChunk(chunk);
      } catch (error) {
        socket.destroy(error instanceof Error ? error : new Error(String(error)));
      }
    });

    socket.on("close", cleanup);
    socket.on("error", (error) => {
      if (emulator.verbose) {
        console.error("[ServiceBus TCP] socket error:", error.message);
      }
      cleanup();
    });
  });

  await new Promise<void>((resolve, reject) => {
    const onError = (error: Error) => {
      server.off("listening", onListening);
      reject(error);
    };
    const onListening = () => {
      server.off("error", onError);
      resolve();
    };

    server.once("error", onError);
    server.once("listening", onListening);
    server.listen(requestedPort, host);
  });

  const address = server.address() as AddressInfo;
  const boundPort = address.port;
  const connectionHost = formatConnectionHost(host);
  const connectionString =
    `Endpoint=sb://${connectionHost}:${boundPort}/;`
    + `SharedAccessKeyName=${sharedAccessKeyName};`
    + `SharedAccessKey=${sharedAccessKey};`
    + "UseDevelopmentEmulator=true;";

  let adminServer: ServiceBusAdminServer | undefined;
  if (config.admin) {
    const adminConfig = config.admin === true ? {} : config.admin;
    try {
      adminServer = await createAdminServer({
        host: adminConfig.host ?? host,
        port: adminConfig.port,
        tls: adminConfig.tls,
        emulator,
        sharedAccessKeyName,
        sharedAccessKey,
      });
    } catch (error) {
      for (const socket of sockets) {
        socket.destroy();
      }
      await new Promise<void>((resolve) => server.close(() => resolve()));
      throw error;
    }
  }

  let closePromise: Promise<void> | undefined;

  return {
    server,
    host,
    port: boundPort,
    connectionString,
    emulator,
    adminServer,
    adminPort: adminServer?.port,
    adminUrl: adminServer?.url,
    adminConnectionString: adminServer?.connectionString,
    close(): Promise<void> {
      if (!closePromise) {
        closePromise = (async () => {
          for (const socket of sockets) {
            socket.destroy();
          }

          await Promise.all([
            new Promise<void>((resolve, reject) => {
              server.close((error) => {
                if (error) {
                  reject(error);
                  return;
                }
                resolve();
              });
            }),
            adminServer?.close(),
          ]);
        })();
      }

      return closePromise;
    },
  };
}
