'use strict'

const test = require('brittle')
const RedisFacility = require('@bitfinex/bfx-facs-redis')
const RateLimitFacility = require('../../index')

const sleep = (ms) => new Promise(resolve => {
  setTimeout(resolve, ms)
})

let redisFacility, redis, fac

const setup = async () => {
  redisFacility = new RedisFacility({ ctx: { root: './' } }, {}, {})
  await new Promise(resolve => redisFacility.start(() => resolve()))
  redis = redisFacility.cli_rw

  fac = new RateLimitFacility({ ctx: { root: './' } }, { client: redis, ns: 'test' }, {})
  await new Promise(resolve => fac.start(() => resolve()))
}

const teardown = async () => {
  await new Promise(resolve => fac.stop(() => resolve()))
  await new Promise(resolve => redisFacility.stop(() => resolve()))
}

const flush = () => redis.flushdb()

const unhook = test.hook('setup', { timeout: 30000 }, setup)

test('fixed window allows up to the limit', { timeout: 5000 }, async (t) => {
  await flush()

  for (let i = 0; i < 3; i += 1) {
    const [limited] = await fac.consume('fixed', 'user-1')
    t.is(limited, 0, `hit ${i + 1} is allowed`)
  }

  const [limited, ttl] = await fac.consume('fixed', 'user-1')
  t.is(limited, 1, 'fourth hit is limited')
  t.ok(ttl > 0 && ttl <= 60, `ttl is within the window: ${ttl}`)
})

test('fixed window resets after the interval', { timeout: 10000 }, async (t) => {
  await flush()

  const [limited0] = await fac.consume('short', 'user-1')
  t.is(limited0, 0, 'first hit is allowed')

  const [limited1, ttl1] = await fac.consume('short', 'user-1')
  t.is(limited1, 1, 'second hit is limited')
  t.ok(ttl1 >= 0 && ttl1 <= 1, `ttl is within the window: ${ttl1}`)

  await sleep(1100)

  const [limited2] = await fac.consume('short', 'user-1')
  t.is(limited2, 0, 'allowed again after the interval ends')
})

test('ids are counted independently', { timeout: 5000 }, async (t) => {
  await flush()

  await fac.consume('fixed', 'user-a')
  await fac.consume('fixed', 'user-a')
  await fac.consume('fixed', 'user-a')
  const [limitedA] = await fac.consume('fixed', 'user-a')
  t.is(limitedA, 1, 'user-a is at the limit')

  const [limitedB] = await fac.consume('fixed', 'user-b')
  t.is(limitedB, 0, 'user-b is unaffected')
})

test('rolling window limits after the limit and ages out', { timeout: 10000 }, async (t) => {
  await flush()

  for (let i = 0; i < 3; i += 1) {
    const [limited, ttl] = await fac.consume('rolling', 'user-1')
    t.is(limited, 0, `hit ${i + 1} is allowed`)
    t.is(ttl, 1, 'ttl is the window in seconds')
  }

  const [limited, ttl] = await fac.consume('rolling', 'user-1')
  t.is(limited, 1, 'fourth hit is limited')
  t.is(ttl, 1, 'ttl is the time until the oldest hit ages out')

  await sleep(1100)

  const [limitedAfter] = await fac.consume('rolling', 'user-1')
  t.is(limitedAfter, 0, 'allowed again once the hits age out')
})

test('concurrency slots are acquired, denied and released', { timeout: 5000 }, async (t) => {
  await flush()

  const [a0] = await fac.acquire('conc', 'user-1')
  t.is(a0, 0, 'first slot is granted')

  const [a1] = await fac.acquire('conc', 'user-1')
  t.is(a1, 0, 'second slot is granted')

  const [a2, ttl] = await fac.acquire('conc', 'user-1')
  t.is(a2, 1, 'third slot is denied at capacity')
  t.ok(ttl > 0 && ttl <= 30, `ttl is within the window: ${ttl}`)

  const remaining = await fac.release('conc', 'user-1')
  t.is(remaining, 1, 'one slot left after the release (the denial consumed nothing)')

  const [a3] = await fac.acquire('conc', 'user-1')
  t.is(a3, 0, 'slot is granted again after the release')

  t.is(await fac.release('conc', 'user-1'), 1, 'one slot left')
  t.is(await fac.release('conc', 'user-1'), 0, 'counter removed once empty')
  t.is(await redis.get('rate-limit:conc:user-1'), null, 'key is gone')
})

test('exempt ids are never counted', { timeout: 5000 }, async (t) => {
  await flush()

  t.ok(fac.isExempt('exempt-user'), 'the id is exempt')
  t.absent(fac.isExempt('user-1'), 'the id is not exempt')

  const [limited, ttl] = await fac.consume('fixed', 'exempt-user')
  t.is(limited, 0, 'consume is always allowed for exempt ids')
  t.is(ttl, 0)
  t.is(await redis.get('rate-limit:fixed:exempt-user'), null, 'no counter is created')

  const [busy] = await fac.acquire('conc', 'exempt-user')
  t.is(busy, 0, 'acquire is always granted for exempt ids')
  t.is(await redis.get('rate-limit:conc:exempt-user'), null, 'no slot is created')
})

test('unknown resources reject', { timeout: 5000 }, async (t) => {
  await flush()

  await t.exception(() => fac.consume('missing', 'user-1'), /unknown rate-limit resource/)
  await t.exception(() => fac.acquire('missing', 'user-1'), /unknown rate-limit resource/)
  t.pass()
})

unhook('teardown', { timeout: 10000 }, teardown)
