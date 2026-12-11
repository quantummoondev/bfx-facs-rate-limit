'use strict'

const test = require('brittle')
const RateLimitFacility = require('../../index')

const EXPECTED_COMMANDS = [
  'rateLimitConsumeFixed',
  'rateLimitConsumeRolling',
  'rateLimitConsumeSliding',
  'rateLimitAcquire',
  'rateLimitRelease',
  'rateLimitReleaseSliding'
]

const makeClient = (id) => ({
  id,
  defined: [],
  defineCommand (name) {
    this.defined.push(name)
  }
})

const start = (fac) => new Promise((resolve, reject) => {
  fac.start(err => (err ? reject(err) : resolve()))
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
    await start(fac)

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

    await start(fac)
    t.is(fac.active, 1)
    t.pass()
  })

  await t.test('isExempt reflects the conf', (t) => {
    const fac = new RateLimitFacility({ ctx: { root: './' } }, { client: makeClient('only'), ns: 'test' }, {})
    t.ok(fac.isExempt('exempt-user'))
    t.absent(fac.isExempt('user-1'))
    t.pass()
  })

  await t.test('opts.conf replaces the config file', async (t) => {
    // 'missing-ns' is not in the config file: without opts.conf the start
    // would fail in the conf validation, so a successful start proves the
    // file was not read.
    const fac = new RateLimitFacility({ ctx: { root: './' } }, {
      client: makeClient('only'),
      ns: 'missing-ns',
      conf: {
        resources: {
          only: { limit: 2, interval: 5 }
        }
      }
    }, {})
    t.alike(fac.conf, { resources: { only: { limit: 2, interval: 5 } } })

    await start(fac)
    t.is(fac.active, 1)
    t.pass()
  })

  await t.test('opts.exempt wins over the conf and stringifies ids', (t) => {
    const fac = new RateLimitFacility({ ctx: { root: './' } }, {
      client: makeClient('only'),
      ns: 'test',
      exempt: [42, 'user-9']
    }, {})
    t.ok(fac.isExempt('42'), 'numeric ids are stringified')
    t.ok(fac.isExempt('user-9'))
    t.absent(fac.isExempt('exempt-user'), 'the conf exempt list is not merged')
    t.pass()
  })

  await t.test('keyPrefix defaults to rate-limit', (t) => {
    const fac = new RateLimitFacility({ ctx: { root: './' } }, { client: makeClient('only'), ns: 'test' }, {})
    t.is(fac._key('deposit', 'user-1'), 'rate-limit:deposit:user-1')
    t.pass()
  })

  await t.test('opts.keyPrefix changes the key shape', (t) => {
    const fac = new RateLimitFacility({ ctx: { root: './' } }, {
      client: makeClient('only'),
      ns: 'test',
      keyPrefix: 'core-capital:rate-limiter'
    }, {})
    t.is(fac._key('deposit', 'user-1'), 'core-capital:rate-limiter:deposit:user-1')
    t.pass()
  })

  await t.test('sliding mode dispatches to the sliding scripts', async (t) => {
    const calls = []
    const client = {
      defined: [],
      defineCommand (name) {
        this.defined.push(name)
      },
      rateLimitConsumeSliding (key, limit, interval) {
        calls.push(['consume', key, limit, interval])
        return Promise.resolve([0, interval])
      },
      rateLimitReleaseSliding (key, interval) {
        calls.push(['release', key, interval])
        return Promise.resolve(0)
      }
    }

    const fac = new RateLimitFacility({ ctx: { root: './' } }, {
      client,
      ns: 'missing-ns',
      conf: {
        resources: {
          slide: { limit: 7, interval: 300, window: 'sliding' }
        }
      }
    }, {})
    await start(fac)

    const [limited] = await fac.consume('slide', 'user-1')
    t.is(limited, 0, 'consume is allowed')

    const [busy] = await fac.acquire('slide', 'user-1')
    t.is(busy, 0, 'acquire is allowed')

    const remaining = await fac.release('slide', 'user-1')
    t.is(remaining, 0, 'release is forwarded')

    t.alike(calls, [
      ['consume', 'rate-limit:slide:user-1', 7, 300],
      ['consume', 'rate-limit:slide:user-1', 7, 300],
      ['release', 'rate-limit:slide:user-1', 300]
    ], 'consume and acquire share the sliding consume script; release uses the sliding release script')
    t.pass()
  })

  await t.test('release rejects unknown resources', async (t) => {
    const fac = new RateLimitFacility({ ctx: { root: './' } }, { client: makeClient('only'), ns: 'test' }, {})
    await t.exception(() => fac.release('missing', 'user-1'), /unknown rate-limit resource/)
    t.pass()
  })
})
