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
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import http from 'node:http'
import { createRequire } from 'node:module'
import { test } from 'node:test'
import { fileURLToPath } from 'node:url'

import { component, createHttpDrain, createRunner, drainHttp, hold, run } from '@mojaloop/process-lifecycle'

const require = createRequire(import.meta.url)

test('require and import give the same functions', () => {
  const required = require('@mojaloop/process-lifecycle')
  assert.deepEqual({ ...required }, { component, createHttpDrain, createRunner, drainHttp, hold, run })
})

test('a process answers the request in progress on SIGTERM, then exits', async t => {
  const child = spawn(process.execPath, [fileURLToPath(new URL('./fixtures/service.mts', import.meta.url))], {
    stdio: ['ignore', 'pipe', 'inherit']
  })
  t.after(() => child.kill('SIGKILL'))
  const exited = once(child, 'exit')
  let output = ''
  child.stdout.setEncoding('utf8').on('data', data => {
    output += data
  })
  await once(child.stdout, 'data')

  const [response] = await once(
    http.get(`http://127.0.0.1:${output.trim()}`).on('information', () => child.kill('SIGTERM')),
    'response'
  )
  assert.equal(response.statusCode, 200)
  response.resume()
  assert.deepEqual(await exited, [0, null])
  assert.deepEqual(output.trim().split('\n').slice(1), ['signal', 'answered', 'stop api', 'stop db'])
})
