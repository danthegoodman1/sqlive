import { createServer as httpServer, type Server } from 'node:http'
import { getRequestListener } from '@hono/node-server'
import { WebSocketServer } from 'ws'
import { paths, type Api } from '@danthegoodman/sqlive-protocol'
import type { Application } from './index.js'

/** Pass an explicit public origin when serving behind a TLS proxy. */
export function createServer(app: Pick<Application<Api>, 'fetch' | 'openSocket' | 'close'>,
  options: { origin?: string } = {}): Server {
  const server = httpServer(getRequestListener(app.fetch, { overrideGlobalObjects: false }))
  const sockets = new WebSocketServer({ noServer: true, maxPayload: 1024 * 1024 })
  const origin = options.origin && new URL(options.origin).origin
  server.on('upgrade', (req, socket, head) => {
    // Cookies travel with browser handshakes, including cross-site requests.
    // Check the origin before allocating any subscription state.
    if (!req.headers.host || req.url !== paths.subscribe ||
        (req.headers.origin && req.headers.origin !== (origin ?? 'http://' + req.headers.host))) {
      socket.end('HTTP/1.1 403 Forbidden\r\nConnection: close\r\n\r\n')
      return
    }
    const headers = new Headers()
    for (const [key, value] of Object.entries(req.headers)) {
      if (value !== undefined) headers.set(key, Array.isArray(value) ? value.join(', ') : value)
    }
    let request: Request
    try {
      request = new Request((origin ?? 'http://' + req.headers.host) + paths.subscribe, { headers })
    } catch {
      socket.end('HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n')
      return
    }
    sockets.handleUpgrade(req, socket, head, ws => {
      const peer = app.openSocket(request, {
        send(text) {
          if (ws.bufferedAmount > 4 * 1024 * 1024) {
            ws.terminate()
            throw new Error('Slow socket')
          }
          ws.send(text)
        },
        close: (code, reason) => ws.close(code, reason),
      })
      ws.on('message', (data, binary) => peer.message(binary ? '' : data.toString()))
      ws.on('close', peer.close)
      ws.on('error', () => { peer.close(); ws.terminate() })
    })
  })
  server.on('close', () => { app.close(); sockets.close() })
  return server
}
