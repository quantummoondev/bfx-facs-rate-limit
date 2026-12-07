'use strict'

const test = require('brittle')
const RateLimitFacility = require('../../index')

const EXPECTED_COMMANDS = [
  'rateLimitConsumeFixed',
  'rateLimitConsumeRolling',
  'rateLimitAcquire',
  'rateLimitRelease'
]

const makeClient = (id) => ({
  id,
  defined: [],
  defineCommand (name) {
    this.defined.push(name)
  }
})

test('unit', async (t) => {
  await t.test('constructor requires a client', async (t) => {
    await t.exception(
      () => new RateLimitFacility({ ctx: { root: './' } }, { ns: 'test' }, {}),
      /opts\.client or opts\.clients/
    )
    t.pass()
  })

  await t.test('defines the scripts on every client', async (t) => {
    const clients = [makeClient('a'), makeClient('b')]
    const fac = new RateLimitFacility({ ctx: { root: './' } }, { clients, ns: 'test' }, {})
    await new Promise((resolve, reject) => {
      fac.start(err => (err ? reject(err) : resolve()))
    })

    clients.forEach(client => {
      t.alike(client.defined, EXPECTED_COMMANDS, `commands defined on ${client.id}`)
    })
    t.pass()
  })

  await t.test('routes every key to the same client', async (t) => {
    const clients = [makeClient('a'), makeClient('b')]
    const fac = new RateLimitFacility({ ctx: { root: './' } }, { clients, ns: 'test' }, {})

    for (const key of ['rate-limit:fixed:user-1', 'rate-limit:conc:user-2', 'rate-limit:rolling:user-3']) {
      const first = fac._clientFor(key)
      for (let i = 0; i < 10; i += 1) {
        t.is(fac._clientFor(key), first, `key ${key} is consistent`)
      }
    }

    const used = new Set()
    for (let i = 0; i < 100; i += 1) {
      used.add(fac._clientFor(`rate-limit:fixed:user-${i}`).id)
    }
    t.ok(used.size >= 2, 'distinct keys spread across both clients')
    t.pass()
  })

  await t.test('a single client is always used', (t) => {
    const client = makeClient('only')
    const fac = new RateLimitFacility({ ctx: { root: './' } }, { client, ns: 'test' }, {})
    t.is(fac._clientFor('rate-limit:fixed:any'), client)
    t.pass()
  })

  await t.test('defaults the namespace to rate-limit', async (t) => {
    const fac = new RateLimitFacility({ ctx: { root: './' } }, { client: makeClient('only') }, {})
    t.is(fac.opts.ns, 'rate-limit', 'ns defaults to the facility name')
    t.ok(fac.conf, 'the rate-limit config namespace resolves')

    await new Promise((resolve, reject) => {
      fac.start(err => (err ? reject(err) : resolve()))
    })
    t.is(fac.active, 1)
    t.pass()
  })

  await t.test('isExempt reflects the conf', (t) => {
    const fac = new RateLimitFacility({ ctx: { root: './' } }, { client: makeClient('only'), ns: 'test' }, {})
    t.ok(fac.isExempt('exempt-user'))
    t.absent(fac.isExempt('user-1'))
    t.pass()
  })
})
