import http from 'node:http'
import http2 from 'node:http2'
import { component, createHttpDrain, createRunner, drainHttp, hold, run } from '@mojaloop/process-lifecycle'

const db = component({
  create: async () => ({ query: (sql: string) => sql.length }),
  stop: db => db.query('close')
})

const api = component({
  needs: { db },
  create: ({ db }) => http.createServer().listen(db.query('select 1')),
  drain: (server, { failed }) => drainHttp(server, { failed }),
  stop: server => server.close()
})

const secure = component({ create: () => http2.createSecureServer({}), drain: createHttpDrain({ quietMs: 5 }) })

export const stopped: Promise<void> = run(api, secure)
export const stoppedLater: Promise<void> = createRunner({ crashStopMs: 60_000 })(db)
export const held: Promise<number> = hold(Promise.resolve(1))

// @ts-expect-error a component receives only what it needs
component({ needs: { db }, create: ({ redis }) => redis })
// @ts-expect-error create is required
component({ stop: () => {} })
// @ts-expect-error the value has the type that create returned
component({ needs: { db }, create: ({ db }) => db.nothing() })
// @ts-expect-error only a server can be drained
drainHttp({})
