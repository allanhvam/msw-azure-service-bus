import {
  createServer as createHttpServer,
  type IncomingMessage,
  type Server as HttpServer,
  type ServerResponse,
} from "node:http";
import {
  createServer as createHttpsServer,
  type Server as HttpsServer,
} from "node:https";
import type { AddressInfo, Socket } from "node:net";
import {
  createServiceBusEmulator,
  type ServiceBusEmulator,
  type ServiceBusOptions,
} from "../emulator.js";

export type AdminTlsOptions = {
  key: string | Buffer;
  cert: string | Buffer;
};

export type AdminServerOptions = {
  /** Host interface to bind to. Defaults to `"127.0.0.1"`. */
  host?: string;
  /** Port to listen on. Defaults to `5300`. Pass `0` for an ephemeral port. */
  port?: number;
  /** Optional TLS credentials to serve HTTPS (for `ServiceBusAdministrationClient`). */
  tls?: AdminTlsOptions;
  /** Existing emulator instance to inspect and manage. */
  emulator?: ServiceBusEmulator;
  /** Emulator options used when creating a new emulator instance. */
  options?: ServiceBusOptions;
  /** SharedAccessKeyName placed in the generated `connectionString`. */
  sharedAccessKeyName?: string;
  /** Base64 SharedAccessKey placed in the generated `connectionString`. */
  sharedAccessKey?: string;
};

export type ServiceBusAdminServer = {
  readonly server: HttpServer | HttpsServer;
  readonly host: string;
  readonly port: number;
  readonly protocol: "http" | "https";
  readonly url: string;
  readonly connectionString: string;
  readonly emulator: ServiceBusEmulator;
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

async function readRequestBody(request: IncomingMessage): Promise<string> {
  const chunks: Buffer[] = [];
  for await (const chunk of request) {
    chunks.push(typeof chunk === "string" ? Buffer.from(chunk) : chunk);
  }

  return Buffer.concat(chunks).toString("utf8");
}

export async function createAdminServer(config: AdminServerOptions = {}): Promise<ServiceBusAdminServer> {
  const host = config.host ?? "127.0.0.1";
  const requestedPort = config.port ?? 5300;
  const protocol: "http" | "https" = config.tls ? "https" : "http";
  const emulator = config.emulator ?? createServiceBusEmulator(config.options);
  const sharedAccessKeyName = config.sharedAccessKeyName ?? DEFAULT_KEY_NAME;
  const sharedAccessKey = config.sharedAccessKey ?? DEFAULT_KEY;

  const sockets = new Set<Socket>();

  const requestListener = (req: IncomingMessage, res: ServerResponse) => {
    void (async () => {
      try {
        const requestHost = req.headers.host ?? `${formatConnectionHost(host)}:${requestedPort}`;
        const url = new URL(req.url ?? "/", `${protocol}://${requestHost}`);
        const method = (req.method ?? "GET").toUpperCase();
        const headers: Record<string, string | undefined> = {};

        for (const [key, value] of Object.entries(req.headers)) {
          headers[key] = Array.isArray(value) ? value.join(", ") : value;
        }

        const body = method === "GET" || method === "HEAD" ? undefined : await readRequestBody(req);
        const result = emulator.admin.handleRequest({ method, url, headers, body });

        res.writeHead(result.status, result.headers);
        res.end(result.body);
      } catch (error) {
        if (!res.headersSent) {
          res.writeHead(500, { "content-type": "application/xml; charset=utf-8" });
        }
        const detail = error instanceof Error ? error.message : String(error);
        res.end(`<Error><Code>500</Code><Detail>${detail}</Detail></Error>`);
      }
    })();
  };

  const server: HttpServer | HttpsServer = config.tls
    ? createHttpsServer({ key: config.tls.key, cert: config.tls.cert }, requestListener)
    : createHttpServer(requestListener);

  server.on("connection", (socket) => {
    sockets.add(socket);
    socket.once("close", () => sockets.delete(socket));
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
  const url = `${protocol}://${connectionHost}:${boundPort}`;
  const connectionString =
    `Endpoint=sb://${connectionHost}:${boundPort}/;`
    + `SharedAccessKeyName=${sharedAccessKeyName};`
    + `SharedAccessKey=${sharedAccessKey};`;

  let closePromise: Promise<void> | undefined;

  return {
    server,
    host,
    port: boundPort,
    protocol,
    url,
    connectionString,
    emulator,
    close(): Promise<void> {
      if (!closePromise) {
        closePromise = new Promise<void>((resolve, reject) => {
          for (const socket of sockets) {
            socket.destroy();
          }

          server.close((error) => {
            if (error) {
              reject(error);
              return;
            }
            resolve();
          });
        });
      }

      return closePromise;
    },
  };
}
