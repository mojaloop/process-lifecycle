/*****
 License
 --------------
 Copyright © 2026 Mojaloop Foundation
 The Mojaloop files are made available by the Mojaloop Foundation under the Apache License, Version 2.0 (the "License") and you may not use these files except in compliance with the License. You may obtain a copy of the License at

 http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing, the Mojaloop files are distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the specific language governing permissions and limitations under the License.

 Contributors
 --------------
 This is the official list of the Mojaloop project contributors for this file.
 Names of the original copyright holders (individuals or organizations)
 should be listed with a '*' in the first column. People who have
 contributed from an organization can be listed under the organization
 that actually holds the copyright for their contributions (see the
 Mojaloop Foundation for an example). Those individuals should have
 their names indented and be marked with a '-'. Email address can be added
 optionally within square brackets <email>.

 * Mojaloop Foundation
 - Yevhen Kyriukha <kirgene@gmail.com>

 --------------
 ******/

import assert from 'node:assert/strict'
import channels from 'node:diagnostics_channel'
import { once } from 'node:events'
import http from 'node:http'
import http2 from 'node:http2'
import { createRequire } from 'node:module'
import type { AddressInfo } from 'node:net'
import { duplexPair } from 'node:stream'
import { afterEach, beforeEach, describe, mock, test } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'

const require = createRequire(import.meta.url)
const DRAIN_PATH = require.resolve('../dist/httpDrain.js')

type Handler = (req: unknown, res: { end: () => unknown }) => unknown

describe('drainHttp', () => {
  let drains: typeof import('../dist/httpDrain.js')
  let subscriptions: Parameters<typeof channels.subscribe>[]
  let agent: http.Agent
  let servers: (http.Server | http2.Http2Server)[]
  let sessions: http2.ClientHttp2Session[]

  const loadFresh = () => {
    delete require.cache[DRAIN_PATH]
    const subscribe = mock.method(channels, 'subscribe')
    drains = require(DRAIN_PATH)
    subscriptions = subscribe.mock.calls.map(call => call.arguments as Parameters<typeof channels.subscribe>)
    subscribe.mock.restore()
  }

  const listen = async (handler: Handler, { createServer }: { createServer: (handler: never) => unknown } = http) => {
    const server = createServer(handler as never) as http.Server
    server.listen(0, '127.0.0.1')
    await once(server, 'listening')
    servers.push(server)
    return server
  }

  const portOf = (server: http.Server) => (server.address() as AddressInfo).port

  const get = (port: number, path = '/') =>
    new Promise<{ status?: number; connection?: string }>((resolve, reject) => {
      http
        .get({ host: '127.0.0.1', port, path, agent }, res => {
          res.resume()
          res.on('end', () => resolve({ status: res.statusCode, connection: res.headers.connection }))
        })
        .on('error', reject)
    })

  const connect = (port: number) => {
    const session = http2.connect(`http://127.0.0.1:${port}`)
    session.on('error', () => {})
    sessions.push(session)
    return session
  }

  const get2 = (session: http2.ClientHttp2Session) =>
    new Promise<number | undefined>((resolve, reject) => {
      const stream = session.request({ ':path': '/' })
      let status: number | undefined
      stream.on('response', headers => {
        status = headers[':status']
      })
      stream.on('error', reject)
      stream.on('close', () => resolve(status))
      stream.resume()
    })

  const settledWithin = (promise: Promise<unknown>, ms: number) =>
    Promise.race([promise.then(() => true), sleep(ms).then(() => false)])

  beforeEach(() => {
    loadFresh()
    agent = new http.Agent({ keepAlive: true })
    servers = []
    sessions = []
  })

  afterEach(() => {
    for (const [channel, listener] of subscriptions) channels.unsubscribe(channel, listener)
    agent.destroy()
    for (const session of sessions) session.destroy()
    for (const server of servers) {
      if ('closeAllConnections' in server) server.closeAllConnections()
      server.close()
    }
  })

  test('keeps accepting while it drains, and tells clients to reconnect', async () => {
    const server = await listen((_req, res) => res.end())
    const port = portOf(server)
    assert.equal((await get(port)).connection, 'keep-alive')

    const drained = drains.createHttpDrain({ quietMs: 60 })(server)
    assert.deepEqual(await get(port), { status: 200, connection: 'close' })
    await drained
    assert.equal(server.listening, false)
  })

  test('waits for a request in progress, however long it takes', async () => {
    const work = Promise.withResolvers<void>()
    const server = await listen(async (_req, res) => {
      await work.promise
      res.end()
    })
    const response = get(portOf(server))
    await sleep(20)

    const drained = drains.createHttpDrain({ quietMs: 10 })(server)
    assert.equal(await settledWithin(drained, 150), false)
    work.resolve()
    assert.deepEqual(await response, { status: 200, connection: 'close' })
    await drained
  })

  test('closes connections that are open and idle', async () => {
    const server = await listen((_req, res) => res.end())
    await get(portOf(server))
    const closed = once(server, 'close')
    await drains.createHttpDrain({ quietMs: 0 })(server)
    assert.equal(await settledWithin(closed, 500), true)
  })

  test('does not wait for requests to a server that is not draining', async () => {
    const work = Promise.withResolvers<void>()
    const other = await listen(async (_req, res) => {
      await work.promise
      res.end()
    })
    const server = await listen((_req, res) => res.end())
    const response = get(portOf(other))
    await sleep(20)

    assert.equal(await settledWithin(drains.createHttpDrain({ quietMs: 10 })(server), 200), true)
    work.resolve()
    assert.deepEqual(await response, { status: 200, connection: 'keep-alive' })
  })

  test('waits for an HTTP/2 request in progress, and tells its client to reconnect', async () => {
    const work = Promise.withResolvers<void>()
    const server = await listen(async (_req, res) => {
      await work.promise
      res.end()
    }, http2)
    const session = connect(portOf(server))
    const response = get2(session)
    await sleep(50)

    const drained = drains.createHttpDrain({ quietMs: 10 })(server)
    assert.equal(await settledWithin(drained, 100), false)
    await assert.rejects(get2(session), { code: 'ERR_HTTP2_GOAWAY_SESSION' })
    work.resolve()
    assert.equal(await response, 200)
    await drained
    assert.equal(server.listening, false)
  })

  test('keeps accepting HTTP/2 connections while it drains', async () => {
    const server = await listen((_req, res) => res.end(), http2)
    const drained = drains.createHttpDrain({ quietMs: 60 })(server)
    assert.equal(await get2(connect(portOf(server))), 200)
    await drained
  })

  test('refuses HTTP/2 connections at once when the process failed, and answers the request in progress', async () => {
    const work = Promise.withResolvers<void>()
    const server = await listen(async (_req, res) => {
      await work.promise
      res.end()
    }, http2)
    const port = portOf(server)
    const response = get2(connect(port))
    await sleep(50)

    const drained = drains.drainHttp(server, { failed: true })
    await assert.rejects(get2(connect(port)), { code: 'ERR_HTTP2_STREAM_CANCEL' })
    work.resolve()
    assert.equal(await response, 200)
    await drained
  })

  test('leaves alone an HTTP/2 session that has no server', async () => {
    const uncaught = mock.fn()
    process.on('uncaughtExceptionMonitor', uncaught)
    const [clientSide, serverSide] = duplexPair()
    http2.performServerHandshake(serverSide).on('stream', stream => {
      stream.respond({ ':status': 200 })
      stream.end()
    })
    const session = http2.connect('http://127.0.0.1', { createConnection: () => clientSide })
    sessions.push(session)

    assert.equal(await get2(session), 200)
    process.off('uncaughtExceptionMonitor', uncaught)
    assert.equal(uncaught.mock.callCount(), 0)
  })

  for (const path of ['/', '/health', '/metrics?name=x']) {
    test(`restarts the quiet period with a request to ${path}`, async () => {
      const server = await listen((_req, res) => res.end())
      const began = performance.now()
      const drained = drains.createHttpDrain({ quietMs: 100 })(server)
      await sleep(70)
      await get(portOf(server), path)
      await drained
      assert.ok(performance.now() - began >= 170)
    })
  }

  for (const [outcome, settle] of [
    ['finishes', (work: PromiseWithResolvers<void>) => work.resolve()],
    ['fails', (work: PromiseWithResolvers<void>) => work.reject(new Error('failed'))]
  ] as const) {
    test(`waits for held work until it ${outcome}`, async () => {
      const work = Promise.withResolvers<void>()
      const server = await listen((_req, res) => res.end())
      drains.hold(work.promise).catch(() => {})

      const drained = drains.createHttpDrain({ quietMs: 10 })(server)
      assert.equal(await settledWithin(drained, 100), false)
      settle(work)
      await drained
    })
  }

  test('keeps a server open while another one still has work', async () => {
    const work = Promise.withResolvers<void>()
    const busy = await listen(async (_req, res) => {
      await work.promise
      res.end()
    })
    const idle = await listen((_req, res) => res.end())
    const response = get(portOf(busy))
    await sleep(20)

    const drain = drains.createHttpDrain({ quietMs: 10 })
    const drained = Promise.all([drain(busy), drain(idle)])
    await sleep(80)
    assert.equal((await get(portOf(idle))).status, 200)
    work.resolve()
    await response
    await drained
  })

  test('refuses new requests at once when the process failed, and answers the ones in progress', async () => {
    const work = Promise.withResolvers<void>()
    const server = await listen(async (_req, res) => {
      await work.promise
      res.end()
    })
    const port = portOf(server)
    const response = get(port)
    await sleep(20)

    const drained = drains.drainHttp(server, { failed: true })
    await assert.rejects(get(port), { code: 'ECONNREFUSED' })
    assert.equal(await settledWithin(drained, 100), false)
    work.resolve()
    assert.deepEqual(await response, { status: 200, connection: 'close' })
    await drained
  })

  test('waits for held work and for nothing else when the process failed', async () => {
    const work = Promise.withResolvers<void>()
    const server = await listen((_req, res) => res.end())
    drains.hold(work.promise)

    const drained = drains.drainHttp(server, { failed: true })
    assert.equal(await settledWithin(drained, 100), false)
    work.resolve()
    assert.equal(await settledWithin(drained, 100), true)
  })

  test('waits 2 seconds by default', async () => {
    const server = await listen((_req, res) => res.end())
    const began = performance.now()
    await drains.drainHttp(server)
    assert.ok(Math.round(performance.now() - began) >= 2000)
  })

  test('refuses a quiet period that is not a non-negative integer before anything starts', () => {
    for (const quietMs of [-1, 1.5, NaN, '500', null]) {
      assert.throws(
        () => drains.createHttpDrain({ quietMs: quietMs as number }),
        /quietMs must be a non-negative integer/
      )
    }
  })
})
