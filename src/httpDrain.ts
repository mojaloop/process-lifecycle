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

import { subscribe } from 'node:diagnostics_channel'
import type { EventEmitter } from 'node:events'
import type { Server, ServerResponse } from 'node:http'
import type { Http2SecureServer, Http2Server, ServerHttp2Stream } from 'node:http2'
import { constants } from 'node:http2'

export type AnyServer = Server | Http2Server | Http2SecureServer

/** Resolves once the server has no work left and is closed */
export type HttpDrain = (server: AnyServer, reason?: { failed?: boolean }) => Promise<void>

interface Traffic {
  running: Map<EventEmitter, () => void>
  lastArrival: number
}

interface Drain {
  quietMs: number
  drained: PromiseWithResolvers<void>
}

// How long a platform may still route here after SIGTERM: kube-proxy applies endpoint changes at most
// once a second by default, plus delivery, and on Cilium the last request arrived after 528 ms
const QUIET_MS = 2000

const MAX_STREAM_ID = 2 ** 31 - 1

const traffics = new WeakMap<AnyServer, Traffic>()
const draining = new Map<AnyServer, Drain>()
let held = 0
let since: number | undefined
let timer: NodeJS.Timeout | undefined

const trafficOf = (server: AnyServer) => {
  let traffic = traffics.get(server)
  if (!traffic) {
    traffic = { running: new Map(), lastArrival: 0 }
    traffics.set(server, traffic)
  }
  return traffic
}

const check = () => {
  const traffic = [...draining.keys()].map(trafficOf)
  if (held > 0 || traffic.some(({ running }) => running.size > 0)) return
  clearTimeout(timer)
  const quietSince = Math.max(since ?? 0, ...traffic.map(({ lastArrival }) => lastArrival))
  let next = Infinity
  for (const [server, { quietMs, drained }] of draining) {
    const left = quietSince + quietMs - performance.now()
    if (left > 0) {
      next = Math.min(next, left)
    } else {
      draining.delete(server)
      server.close()
      drained.resolve()
    }
  }
  if (draining.size) timer = setTimeout(check, next + 1)
}

const track = (server: AnyServer | undefined, exchange: EventEmitter, moveClient: () => void) => {
  if (!server) return
  const traffic = trafficOf(server)
  traffic.lastArrival = performance.now()
  traffic.running.set(exchange, moveClient)
  if (draining.has(server)) moveClient()
  exchange.once('close', () => {
    traffic.running.delete(exchange)
    if (draining.size) check()
  })
}

subscribe('http.server.request.start', message => {
  const { server, response } = message as { server: AnyServer; response: ServerResponse }
  track(server, response, () => {
    response.shouldKeepAlive = false
  })
})

subscribe('http2.server.stream.start', message => {
  const { stream } = message as { stream: ServerHttp2Stream }
  const { session } = stream
  if (!session) return
  const { server } = session.socket as unknown as { server?: Http2Server | Http2SecureServer }
  track(server, stream, () => {
    if (!session.closed) session.goaway(constants.NGHTTP2_NO_ERROR, MAX_STREAM_ID)
  })
})

/** Keeps every HTTP drain waiting for work that continues after its response */
export const hold = <T>(work: Promise<T>): Promise<T> => {
  const end = () => {
    held--
    if (draining.size) check()
  }
  held++
  work.then(end, end)
  return work
}

/**
 * Creates a drain for HTTP/1 and HTTP/2 servers of any framework. The server keeps accepting until no
 * request is in progress and none has arrived for the quiet period, after a failure it refuses new
 * requests at once
 */
export const createHttpDrain = ({ quietMs = QUIET_MS }: { quietMs?: number } = {}): HttpDrain => {
  if (!Number.isInteger(quietMs) || quietMs < 0)
    throw new TypeError(`quietMs must be a non-negative integer, got ${quietMs}`)
  return (server, { failed = false } = {}) => {
    const drained = Promise.withResolvers<void>()
    since ??= performance.now()
    draining.set(server, { quietMs: failed ? 0 : quietMs, drained })
    if (failed) server.close()
    for (const moveClient of trafficOf(server).running.values()) moveClient()
    check()
    return drained.promise
  }
}

/** Drains an HTTP/1 or HTTP/2 server of any framework */
export const drainHttp = createHttpDrain()
