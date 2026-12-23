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

import process from 'node:process'

// biome-ignore lint/suspicious/noExplicitAny: components of different values and needs share one type
export type AnyComponent = Component<any, any>

export type Needs = Record<string, AnyComponent>

export type NoNeeds = Record<never, never>

export type Values<N extends Needs> = {
  [K in keyof N]: Awaited<ReturnType<N[K]['create']>>
}

export interface Component<V, N extends Needs = NoNeeds> {
  /** Components created before this one, and stopped after it */
  needs?: N
  /** Receives the created values under the names of `needs` */
  create: (needs: Values<N>) => V | Promise<V>
  /** Finishes accepted work, runs before any component stops */
  drain?: (value: V, reason: { failed: boolean }) => unknown
  /** Closes the value, runs after every component has drained */
  stop?: (value: V) => unknown
}

/** Resolves once every component has stopped, rejects with everything that failed */
export type Run = (...components: AnyComponent[]) => Promise<void>

// Slowest stop measured was 6605 ms (nine Kafka consumers disconnecting on Node's default 4 threads),
// the rest is margin for a loaded CPU, not measured
const CRASH_STOP_MS = 10000

const once = <K, R>(compute: (key: K) => R) => {
  const results = new Map<K, { result: R }>()
  return (key: K): R => {
    let known = results.get(key)
    if (!known) {
      known = { result: compute(key) }
      results.set(key, known)
    }
    return known.result
  }
}

const collect = (roots: AnyComponent[]) => {
  const all = new Set<AnyComponent>()
  const add = (component: AnyComponent) => {
    Object.values<AnyComponent>(component.needs ?? {}).forEach(add)
    all.add(component)
  }
  roots.forEach(add)
  return [...all]
}

const createProcess = (roots: AnyComponent[]) => {
  const components = collect(roots)
  const usersOf = (component: AnyComponent) =>
    components.filter(({ needs = {} }) => Object.values(needs).includes(component))
  const created = new Map<AnyComponent, unknown>()
  const failures: unknown[] = []
  let refused: { reason: unknown } | undefined

  const create = once(async (component: AnyComponent): Promise<unknown> => {
    const needs = Object.entries<AnyComponent>(component.needs ?? {})
    const values = await Promise.all(needs.map(async ([key, needed]) => [key, await create(needed)] as const))
    if (refused) throw refused.reason
    try {
      const value = await component.create(Object.fromEntries(values))
      created.set(component, value)
      return value
    } catch (err) {
      refused ??= { reason: err }
      throw err
    }
  })

  const runPhase = (finish: (component: AnyComponent, value: unknown) => unknown) => {
    const visit = once(async (component: AnyComponent): Promise<void> => {
      await Promise.all(usersOf(component).map(visit))
      if (!created.has(component)) return
      try {
        await finish(component, created.get(component))
      } catch (err) {
        failures.push(err)
      }
    })
    return Promise.all(components.map(visit))
  }

  return {
    start: async () => {
      await Promise.allSettled(components.map(create))
      if (refused) throw refused.reason
    },
    stop: async (failed: boolean) => {
      refused ??= { reason: new Error('stopped during start') }
      await Promise.allSettled(components.map(create))
      await runPhase((component, value) => component.drain?.(value, { failed }))
      await runPhase((component, value) => component.stop?.(value))
      return failures
    }
  }
}

const never = new Promise<never>(() => {})

const withinDeadline = (stopped: Promise<unknown[]>, ms: number) => {
  const deadline = Promise.withResolvers<unknown[]>()
  const timer = setTimeout(() => deadline.resolve([new Error(`stop did not finish within ${ms} ms`)]), ms)
  return Promise.race([stopped, deadline.promise]).finally(() => clearTimeout(timer))
}

const messageOf = (err: unknown) => (err as Error | undefined)?.message ?? err

/** Creates a `run` with another limit for the stop after a crash or a failed start */
export const createRunner = ({ crashStopMs = CRASH_STOP_MS }: { crashStopMs?: number } = {}): Run => {
  if (!Number.isInteger(crashStopMs) || crashStopMs < 0)
    throw new TypeError(`crashStopMs must be a non-negative integer, got ${crashStopMs}`)
  return async (...components) => {
    const running = createProcess(components)
    const errors: unknown[] = []
    let stopping = false
    const signalled = new Promise<boolean>(resolve => {
      for (const signal of ['SIGTERM', 'SIGINT']) process.on(signal, () => resolve(false))
    })
    const crashed = new Promise<boolean>(resolve => {
      for (const event of ['uncaughtException', 'unhandledRejection']) {
        process.on(event, (err: unknown) => {
          errors.push(err)
          resolve(true)
        })
      }
    })
    const startFailed = running.start().then(
      () => never,
      (err: unknown) => {
        if (!stopping) errors.push(err)
        return true
      }
    )

    const failed = await Promise.race([signalled, crashed, startFailed])
    stopping = true
    errors.push(...(await (failed ? withinDeadline(running.stop(failed), crashStopMs) : running.stop(failed))))
    if (errors.length === 1) throw errors[0]
    if (errors.length) throw new AggregateError(errors, errors.map(messageOf).join('; '))
  }
}

/**
 * Creates the components and everything they need, then on a signal, a crash or a failed start
 * drains all of them and stops all of them, each one after the components that need it
 */
export const run = createRunner()

/** Types the definition of a component */
export const component = <V, N extends Needs = NoNeeds>(definition: Component<V, N>): Component<V, N> => definition
