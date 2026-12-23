# process-lifecycle

[![Npm Version](https://img.shields.io/npm/v/@mojaloop/process-lifecycle.svg?style=flat)](https://www.npmjs.com/package/@mojaloop/process-lifecycle)
[![CircleCI](https://circleci.com/gh/mojaloop/process-lifecycle.svg?style=svg)](https://circleci.com/gh/mojaloop/process-lifecycle)

Starts and stops a Node.js process without losing accepted work.

A process is declared as components: what each one needs, and how it is created, drained and stopped. The order of the start and of the stop comes from `needs` alone. The package has no dependencies and works with any framework.

```sh
npm install @mojaloop/process-lifecycle
```

## Example

```js
const { component, run, drainHttp } = require('@mojaloop/process-lifecycle')

const db = component({
  create: () => connect(config.database),
  stop: db => db.disconnect()
})

const api = component({
  needs: { db },
  create: ({ db }) => createServer(config, db),
  drain: (server, { failed }) => drainHttp(server.listener, { failed }),
  stop: server => server.stop()
})

run(api)
  .catch(err => {
    process.exitCode = 1
    console.error(err)
  })
  .finally(() => process.exit())
```

`connect` and `createServer` stand for your own code, here with a [hapi](https://hapi.dev) server. `import` works as well as `require`.

## Components

Only `create` is required.

|          | Receives                                       | Does                                                 |
| -------- | ---------------------------------------------- | ---------------------------------------------------- |
| `needs`  |                                                | Names the components created before this one         |
| `create` | the created values, under the names of `needs` | Returns the value of this component                  |
| `drain`  | the value, and `{ failed }`                    | Stops taking new work and finishes what was accepted |
| `stop`   | the value                                      | Closes it                                            |

- A component is created after everything it needs, and independent components are created in parallel. A component that several others need is created once.
- `component` returns the definition as it is and gives it its types.

## Stopping

`run` resolves once everything has stopped, and rejects with everything that failed.

|                           | New HTTP requests                              | Accepted work                    | `run`    |
| ------------------------- | ---------------------------------------------- | -------------------------------- | -------- |
| `SIGTERM`, `SIGINT`       | accepted until the platform stops sending them | finished, however long it takes  | resolves |
| A crash or a failed start | refused at once                                | finished, for at most 10 seconds | rejects  |

1. Every component drains. A component drains after the components that need it.
2. Once all of them have drained, every component stops, in the same order.

Every drain and stop runs, even when another one fails. A failed start stops only what was created.

`createRunner({ crashStopMs })` gives a `run` with another limit than 10 seconds.

## HTTP

`drainHttp(server, { failed })` drains the HTTP/1 or HTTP/2 server of any framework. The server keeps accepting, and tells its clients to reconnect, until 2 seconds pass with no request arriving and none in progress.

- **Behind a load balancer**: a platform keeps sending requests for a moment after `SIGTERM`. Two seconds cover kube-proxy and Cilium. A load balancer that needs longer, such as AWS ALB with IP targets or GKE container-native load balancing, needs a drain from `createHttpDrain({ quietMs })`.
- **Probes and scrapes** count like any other request, so their period must be longer than the quiet period.
- **Work after a response**: wrap it in `hold(promise)`, and the drain waits for it.
- **Server-sent events**: a stream is a request that never ends. End it in the `drain` of the component that opened it.
- **WebSockets**: messages are not requests. Wrap the handling of each one in `hold(promise)`, and close the sockets in `drain` once `drainHttp` has finished.

## Development

```sh
npm install
npm test
```

The CircleCI build uses the [mojaloop/build](https://github.com/mojaloop/ci-config-orb-build) orb. A merge to `main` releases the next version to npm.
