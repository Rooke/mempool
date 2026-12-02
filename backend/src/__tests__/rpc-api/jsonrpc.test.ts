import * as http from 'http';
import type { AddressInfo } from 'net';
const { JsonRPC } = require('../../rpc-api/jsonrpc');

describe('JsonRPC keep-alive client', () => {
  let server: http.Server;
  let rpc: any;

  afterEach(async () => {
    if (rpc?.agent) {
      rpc.agent.destroy();
      rpc = null;
    }
    if (server) {
      await new Promise<void>((resolve) => {
        server.closeAllConnections?.();
        server.close(() => resolve());
      });
    }
  });

  function startServer(
    handler: (req: http.IncomingMessage, res: http.ServerResponse) => void
  ): Promise<number> {
    return new Promise((resolve) => {
      server = http.createServer(handler);
      server.keepAliveTimeout = 5000;
      server.listen(0, '127.0.0.1', () => {
        resolve((server.address() as AddressInfo).port);
      });
    });
  }

  test('reuses a single TCP connection across sequential RPC calls', async () => {
    let connections = 0;
    const port = await startServer((req, res) => {
      let body = '';
      req.on('data', (chunk) => {
        body += chunk;
      });
      req.on('end', () => {
        const parsed = JSON.parse(body);
        const payload = JSON.stringify({
          id: parsed.id,
          result: parsed.params[0],
          error: null,
        });
        res.writeHead(200, {
          'Content-Type': 'application/json',
          'Content-Length': Buffer.byteLength(payload),
        });
        res.end(payload);
      });
    });
    server.on('connection', () => {
      connections++;
    });

    rpc = new JsonRPC({ host: '127.0.0.1', port, user: 'u', pass: 'p' });
    for (let i = 0; i < 10; i++) {
      const result = await rpc.call('gettxout', [i]);
      expect(result).toBe(i);
    }
    expect(connections).toBe(1);
  });

  test('retries once when a reused keep-alive socket hits ECONNRESET', async () => {
    let connections = 0;
    let firstSocketDestroyed = false;

    const port = await startServer((req, res) => {
      let body = '';
      req.on('data', (chunk) => {
        body += chunk;
      });
      req.on('end', () => {
        const parsed = JSON.parse(body);
        const payload = JSON.stringify({
          id: parsed.id,
          result: 'ok',
          error: null,
        });
        res.writeHead(200, {
          'Content-Type': 'application/json',
          'Content-Length': Buffer.byteLength(payload),
        });
        res.end(payload);
      });
    });
    server.on('connection', (socket) => {
      connections++;
      if (connections === 1) {
        // After the first response finishes, abruptly reset on next data write
        socket.on('data', () => {
          if (firstSocketDestroyed) {
            return;
          }
          // Wait until after the first request/response has been served
          if (servedFirst) {
            firstSocketDestroyed = true;
            socket.destroy();
          }
        });
      }
    });

    let servedFirst = false;
    rpc = new JsonRPC({ host: '127.0.0.1', port, user: 'u', pass: 'p' });
    expect(await rpc.call('getblockcount', [])).toBe('ok');
    servedFirst = true;

    // Second call tries the pooled socket, gets ECONNRESET, and retries on a fresh socket
    expect(await rpc.call('getblockcount', [])).toBe('ok');
    expect(connections).toBe(2);
  });

  test('rejects if socket resets on a fresh connection (does not retry endlessly)', async () => {
    let connections = 0;
    const port = await startServer((_req, _res) => {
      // handled in connection listener
    });
    server.on('connection', (socket) => {
      connections++;
      socket.on('data', () => {
        socket.destroy();
      });
    });

    rpc = new JsonRPC({ host: '127.0.0.1', port, user: 'u', pass: 'p' });
    await expect(rpc.call('getblockcount', [])).rejects.toThrow();
    expect(connections).toBe(1);
  });

  test('sends accurate byte Content-Length for multi-byte UTF-8 payloads', async () => {
    let receivedHeaderLen = 0;
    let receivedBodyBytes = 0;
    const port = await startServer((req, res) => {
      receivedHeaderLen = Number(req.headers['content-length']);
      const chunks: Buffer[] = [];
      req.on('data', (chunk: Buffer) => chunks.push(chunk));
      req.on('end', () => {
        const buf = Buffer.concat(chunks);
        receivedBodyBytes = buf.length;
        const parsed = JSON.parse(buf.toString('utf8'));
        const payload = JSON.stringify({
          id: parsed.id,
          result: parsed.params[0],
          error: null,
        });
        res.writeHead(200, {
          'Content-Type': 'application/json',
          'Content-Length': Buffer.byteLength(payload),
        });
        res.end(payload);
      });
    });

    rpc = new JsonRPC({ host: '127.0.0.1', port, user: 'u', pass: 'p' });
    const utf8Param = 'lightning-⚡-₿-node';
    const result = await rpc.call('echo', [utf8Param]);
    expect(result).toBe(utf8Param);
    expect(receivedHeaderLen).toBe(receivedBodyBytes);
  });

  test('rejects with ETIMEDOUT when server hangs past timeout', async () => {
    const port = await startServer((_req, _res) => {
      // intentionally never respond
    });

    rpc = new JsonRPC({
      host: '127.0.0.1',
      port,
      user: 'u',
      pass: 'p',
      timeout: 150,
    });
    await expect(rpc.call('getblockcount', [])).rejects.toThrow(/TIMEDOUT/);
  });
});
