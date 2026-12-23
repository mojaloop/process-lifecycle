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
import { EventEmitter } from 'node:events'
import { afterEach, beforeEach, describe, mock, test } from 'node:test'
import { setImmediate as flush, setTimeout as sleep } from 'node:timers/promises'

import { type Component, component, createRunner, type Needs, type Run, run } from '@mojaloop/process-lifecycle'

const EVENTS = ['uncaughtException', 'unhandledRejection', 'SIGINT', 'SIGTERM']

describe('run', () => {
  let log: string[]
  let listenersBefore: Map<string, ReturnType<typeof process.listeners>>

  const recorded = (name: string, { needs, ...overrides }: Partial<Component<unknown, Needs>> = {}) =>
    component<unknown, Needs>({
      needs,
      create: async () => {
        log.push(`create ${name}`)
        return name
      },
      drain: async value => {
        log.push(`drain ${value}`)
      },
      stop: async value => {
        log.push(`stop ${value}`)
      },
      ...overrides
    })

  const stopWith = async (running: Promise<void>, event = 'SIGTERM', ...args: unknown[]) => {
    await sleep(5)
    EventEmitter.prototype.emit.call(process, event, ...args)
    return running
  }

  const rejection = (running: Promise<void>): Promise<AggregateError> =>
    running.then(
      () => assert.fail('did not reject'),
      err => err
    )

  beforeEach(() => {
    log = []
    listenersBefore = new Map(EVENTS.map(event => [event, process.listeners(event)]))
    for (const event of EVENTS) process.removeAllListeners(event)
  })

  afterEach(() => {
    mock.timers.reset()
    for (const [event, listeners] of listenersBefore) {
      process.removeAllListeners(event)
      for (const listener of listeners) process.on(event, listener as () => void)
    }
  })

  test('creates what is needed first, drains everything, then stops users before what they need', async () => {
    const db = recorded('db')
    const api = recorded('api', { needs: { db } })
    await stopWith(run(api))
    assert.deepEqual(log, ['create db', 'create api', 'drain api', 'drain db', 'stop api', 'stop db'])
  })

  test('creates a shared component once and passes its value to everyone who needs it', async () => {
    const value = {}
    const received: { db: object }[] = []
    const create = mock.fn(() => value)
    const db = component({ create })
    const user = () =>
      component({
        needs: { db },
        create: needs => {
          received.push(needs)
        }
      })
    await stopWith(run(user(), user()))

    assert.equal(create.mock.callCount(), 1)
    assert.deepEqual(
      received.map(needs => needs.db === value),
      [true, true]
    )
  })

  test('creates independent components in parallel', async () => {
    const first = Promise.withResolvers<void>()
    const slow = recorded('slow', {
      create: async () => {
        await first.promise
        log.push('create slow')
      }
    })
    const fast = recorded('fast', {
      create: async () => {
        log.push('create fast')
        first.resolve()
      }
    })
    await stopWith(run(slow, fast))
    assert.deepEqual(log.slice(0, 2), ['create fast', 'create slow'])
  })

  test('needs only a create function', async () => {
    assert.equal(await stopWith(run(component({ create: () => {} }))), undefined)
  })

  test('stops nothing until every drain has finished', async () => {
    const work = Promise.withResolvers<void>()
    const running = run(recorded('slow', { drain: () => work.promise }), recorded('other'))
    await sleep(5)
    process.emit('SIGTERM')
    await sleep(20)
    assert.deepEqual(
      log.filter(line => line.startsWith('stop')),
      []
    )

    work.resolve()
    await running
    assert.deepEqual(log.filter(line => line.startsWith('stop')).sort(), ['stop other', 'stop slow'])
  })

  test('runs every drain and stop when some fail, and reports every failure', async () => {
    const db = recorded('db', {
      stop: async () => {
        log.push('stop db')
        throw new Error('db stop failed')
      }
    })
    const api = recorded('api', {
      needs: { db },
      drain: () => {
        throw new Error('api drain failed')
      }
    })
    const err = await rejection(stopWith(run(api)))

    assert.deepEqual(
      err.errors.map(({ message }: Error) => message),
      ['api drain failed', 'db stop failed']
    )
    assert.equal(err.message, 'api drain failed; db stop failed')
    assert.deepEqual(log, ['create db', 'create api', 'drain db', 'stop api', 'stop db'])
  })

  test('stops only what was created when the start fails, and reports why', async () => {
    const db = recorded('db')
    const redis = recorded('redis', {
      create: async () => {
        await sleep(5)
        throw new Error('redis is down')
      }
    })
    await assert.rejects(run(recorded('api', { needs: { db, redis } })), { message: 'redis is down' })
    assert.deepEqual(log, ['create db', 'drain db', 'stop db'])
  })

  test('stops what was created when a start fails without a reason', async () => {
    const db = recorded('db')
    const broken = recorded('broken', { needs: { db }, create: () => Promise.reject() })
    assert.equal(
      await run(broken).then(
        () => 'resolved',
        () => 'rejected'
      ),
      'rejected'
    )
    assert.deepEqual(log, ['create db', 'drain db', 'stop db'])
  })

  test('creates nothing new after a signal during the start', async () => {
    const opening = Promise.withResolvers<void>()
    const db = recorded('db', {
      create: async () => {
        await opening.promise
        return 'db'
      }
    })
    const running = run(recorded('api', { needs: { db } }))
    await sleep(5)
    process.emit('SIGINT')
    opening.resolve()
    await running
    assert.deepEqual(log, ['drain db', 'stop db'])
  })

  for (const event of ['uncaughtException', 'unhandledRejection']) {
    test(`drains, stops and reports the error after an ${event}`, async () => {
      await assert.rejects(stopWith(run(recorded('db')), event, new Error('boom')), { message: 'boom' })
      assert.deepEqual(log, ['create db', 'drain db', 'stop db'])
    })
  }

  test('tells every drain whether the process failed', async () => {
    const reasons: { failed: boolean }[] = []
    const api = () =>
      recorded('api', {
        drain: (_, reason) => {
          reasons.push(reason)
        }
      })
    const broken = recorded('broken', {
      create: async () => {
        await sleep(5)
        throw new Error('port is taken')
      }
    })

    await stopWith(run(api()))
    await rejection(stopWith(run(api()), 'uncaughtException', new Error('boom')))
    await rejection(run(api(), broken))
    assert.deepEqual(reasons, [{ failed: false }, { failed: true }, { failed: true }])
  })

  test('reports a crash that happens while stopping', async () => {
    const work = Promise.withResolvers<void>()
    const running = rejection(run(recorded('db', { drain: () => work.promise })))
    await sleep(5)
    process.emit('SIGTERM')
    process.emit('uncaughtException', new Error('late boom'))
    work.resolve()

    assert.equal((await running).message, 'late boom')
    assert.deepEqual(log, ['create db', 'stop db'])
  })

  test('ignores a second signal', async () => {
    const work = Promise.withResolvers<void>()
    const running = run(
      recorded('db', {
        drain: () => {
          log.push('drain db')
          return work.promise
        }
      })
    )
    await sleep(5)
    process.emit('SIGTERM')
    process.emit('SIGTERM')
    process.emit('SIGINT')
    work.resolve()
    await running
    assert.deepEqual(log, ['create db', 'drain db', 'stop db'])
  })

  const withStuckDrain = async (runner: Run, event: string, ...args: unknown[]) => {
    mock.timers.enable({ apis: ['setTimeout'] })
    let outcome = 'waiting'
    runner(recorded('db', { drain: () => new Promise(() => {}) })).then(
      () => {
        outcome = 'done'
      },
      err => {
        outcome = err.message
      }
    )
    await flush()
    EventEmitter.prototype.emit.call(process, event, ...args)
    await flush()
    return async (ms: number) => {
      mock.timers.tick(ms)
      await flush()
      return outcome
    }
  }

  test('gives up on a stuck drain 10 s after a crash', async () => {
    const after = await withStuckDrain(run, 'uncaughtException', new Error('boom'))
    assert.equal(await after(9_990), 'waiting')
    assert.equal(await after(20), 'boom; stop did not finish within 10000 ms')
  })

  test('gives up after a crash at the limit it was created with', async () => {
    const after = await withStuckDrain(createRunner({ crashStopMs: 60_000 }), 'uncaughtException', new Error('boom'))
    assert.equal(await after(59_990), 'waiting')
    assert.equal(await after(20), 'boom; stop did not finish within 60000 ms')
  })

  test('never gives up on a drain after a signal', async () => {
    const after = await withStuckDrain(run, 'SIGTERM')
    assert.equal(await after(3_600_000), 'waiting')
  })

  test('refuses a limit that is not a non-negative integer before anything starts', () => {
    for (const crashStopMs of [-1, 1.5, NaN, '500', null]) {
      assert.throws(
        () => createRunner({ crashStopMs: crashStopMs as number }),
        /crashStopMs must be a non-negative integer/
      )
    }
  })
})
