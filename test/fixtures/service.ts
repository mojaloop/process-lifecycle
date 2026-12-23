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

import { once } from 'node:events'
import http from 'node:http'
import type { AddressInfo } from 'node:net'
import { setTimeout as sleep } from 'node:timers/promises'

import { component, createHttpDrain, run } from '@mojaloop/process-lifecycle'

const db = component({
  create: () => ({}),
  stop: () => console.log('stop db')
})

const api = component({
  needs: { db },
  create: async () => {
    const server = http.createServer(async (_req, res) => {
      res.writeProcessing()
      await once(process, 'SIGTERM')
      console.log('signal')
      await sleep(100)
      console.log('answered')
      res.end()
    })
    server.listen(0, '127.0.0.1')
    await once(server, 'listening')
    console.log(String((server.address() as AddressInfo).port))
    return server
  },
  drain: createHttpDrain({ quietMs: 50 }),
  stop: () => console.log('stop api')
})

run(api).finally(() => process.exit())
