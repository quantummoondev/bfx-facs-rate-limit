'use strict'

const test = require('brittle')
const RedisFacility = require('@bitfinex/bfx-facs-redis')
const RateLimitFacility = require('../../index')

const { setTimeout: sleep } = require('node:timers/promises')

let redisFacility, redis, fac

const setup = async () => {
  redisFacility = new RedisFacility({ ctx: { root: './' } }, { ns: 'redis' }, {})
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

  t.is(await fac.release('conc', 'exempt-user'), 0, 'release is a no-op for exempt ids')
})

test('unknown resources reject', { timeout: 5000 }, async (t) => {
  await flush()

  await t.exception(() => fac.consume('missing', 'user-1'), /unknown rate-limit resource/)
  await t.exception(() => fac.acquire('missing', 'user-1'), /unknown rate-limit resource/)
  t.pass()
})

test('denied hits consume nothing', { timeout: 5000 }, async (t) => {
  await flush()

  await fac.consume('short2', 'user-1')
  await fac.consume('short2', 'user-1')
  const [limited] = await fac.consume('short2', 'user-1')
  t.is(limited, 1, 'third hit is limited')
  t.is(await redis.get('rate-limit:short2:user-1'), '2', 'the denial left the counter at the limit')

  for (let i = 0; i < 3; i += 1) {
    await fac.consume('rolling', 'user-1')
  }
  const [rLimited] = await fac.consume('rolling', 'user-1')
  t.is(rLimited, 1, 'fourth rolling hit is limited')
  t.is(await redis.zcard('rate-limit:rolling:user-1'), 3, 'the rolling denial added no member')
})

test('concurrent consumers are capped exactly at the limit', { timeout: 5000 }, async (t) => {
  await flush()

  const results = await Promise.all(Array.from({ length: 10 }, () => fac.consume('fixed', 'user-1')))
  const allowed = results.filter(([limited]) => limited === 0).length
  t.is(allowed, 3, 'exactly three of ten concurrent hits are allowed')
})

test('concurrent acquirers are capped and releases drain the counter', { timeout: 5000 }, async (t) => {
  await flush()

  const results = await Promise.all(Array.from({ length: 10 }, () => fac.acquire('short2', 'user-1')))
  const granted = results.filter(([limited]) => limited === 0).length
  t.is(granted, 2, 'exactly two of ten concurrent acquires are granted')

  await Promise.all(Array.from({ length: 10 }, () => fac.release('short2', 'user-1')))
  t.is(await redis.get('rate-limit:short2:user-1'), null, 'the counter is gone after the releases')
})

test('acquire grant reports the remaining window', { timeout: 5000 }, async (t) => {
  await flush()
  await redis.set('rate-limit:conc:user-1', 1)
  await redis.pexpire('rate-limit:conc:user-1', 5000)

  const [limited, ttl] = await fac.acquire('conc', 'user-1')
  t.is(limited, 0, 'slot is granted')
  t.ok(ttl > 0 && ttl <= 10, `grant reports the remaining ttl, not the full window: ${ttl}`)
})

test('release on an unknown key is a no-op', { timeout: 5000 }, async (t) => {
  await flush()

  t.is(await fac.release('conc', 'ghost'), 0, 'no slot is freed')
  t.is(await redis.get('rate-limit:conc:ghost'), null, 'no key is left behind')
})

test('sliding window allows up to the limit and denied hits are read-only', { timeout: 10000 }, async (t) => {
  await flush()

  const [l0] = await fac.consume('sliding', 'user-1')
  t.is(l0, 0, 'first hit is allowed')

  const [l1] = await fac.consume('sliding', 'user-1')
  t.is(l1, 0, 'second hit is allowed at the limit')

  await sleep(2000)

  const ttlBefore = await redis.ttl('rate-limit:sliding:user-1')
  const [l2, ttl] = await fac.consume('sliding', 'user-1')
  t.is(l2, 1, 'third hit is limited')
  t.ok(ttl >= 0 && ttl <= 3, `ttl is within the window: ${ttl}`)
  t.ok(await redis.ttl('rate-limit:sliding:user-1') <= ttlBefore, 'the denial refreshed nothing')
  t.is(await redis.get('rate-limit:sliding:user-1'), '2', 'the counter is unchanged')
})

test('sliding window refreshes the ttl on allowed hits', { timeout: 10000 }, async (t) => {
  await flush()

  const [l0, ttl0] = await fac.consume('sliding2', 'user-1')
  t.is(l0, 0, 'first hit is allowed')
  t.ok(ttl0 >= 2 && ttl0 <= 3, `the window starts at the full interval: ${ttl0}`)

  await sleep(2000)

  const [l1, ttl1] = await fac.consume('sliding2', 'user-1')
  t.is(l1, 0, 'second hit is allowed')
  t.ok(ttl1 >= 2, `the ttl was refreshed by the allowed hit: ${ttl1}`)
})

test('sliding mode serves acquire and release', { timeout: 5000 }, async (t) => {
  await flush()

  const [a0] = await fac.acquire('sliding', 'user-1')
  t.is(a0, 0, 'first acquire is allowed')

  const [a1] = await fac.acquire('sliding', 'user-1')
  t.is(a1, 0, 'second acquire is allowed at the limit')

  const [a2] = await fac.acquire('sliding', 'user-1')
  t.is(a2, 1, 'third acquire is denied')

  t.is(await fac.release('sliding', 'user-1'), 1, 'release frees one hit')

  const [a3] = await fac.acquire('sliding', 'user-1')
  t.is(a3, 0, 'the freed hit can be taken again')

  t.is(await fac.release('sliding', 'user-1'), 1, 'the other hit is still held')
  t.is(await fac.release('sliding', 'user-1'), 0, 'the last release removes the counter')
  t.is(await redis.get('rate-limit:sliding:user-1'), null, 'no key is left behind')
})

test('sliding release refreshes the ttl and a stale release is a no-op', { timeout: 10000 }, async (t) => {
  await flush()

  await fac.consume('sliding', 'user-1')
  await fac.consume('sliding', 'user-1')

  await sleep(2000)

  t.is(await fac.release('sliding', 'user-1'), 1, 'one hit left after the release')
  t.ok(await redis.ttl('rate-limit:sliding:user-1') >= 2, 'the release refreshed the window')

  t.is(await fac.release('sliding', 'user-1'), 0, 'the last release removes the counter')
  t.is(await redis.get('rate-limit:sliding:user-1'), null)

  t.is(await fac.release('sliding', 'user-1'), 0, 'a release after expiry is a no-op')
  t.is(await redis.get('rate-limit:sliding:user-1'), null, 'no key is left behind')
})

test('opts.keyPrefix customizes the redis keys', { timeout: 5000 }, async (t) => {
  await flush()

  const fac2 = new RateLimitFacility({ ctx: { root: './' } }, {
    client: redis,
    ns: 'test',
    keyPrefix: 'svc:rl'
  }, {})
  await new Promise(resolve => fac2.start(() => resolve()))

  await fac2.consume('sliding', 'user-1')
  t.is(await redis.get('svc:rl:sliding:user-1'), '1', 'the counter is stored under the custom prefix')
  t.is(await redis.get('rate-limit:sliding:user-1'), null, 'the default prefix is not touched')

  await new Promise(resolve => fac2.stop(() => resolve()))
})

test('bad ids are rejected', { timeout: 5000 }, async (t) => {
  await t.exception(() => fac.consume('fixed', ''), /non-empty string/)
  await t.exception(() => fac.consume('fixed', undefined), /non-empty string/)
  await t.exception(() => fac.acquire('conc', ''), /non-empty string/)
  await t.exception(() => fac.release('conc', 42), /non-empty string/)
  t.pass()
})

test('exempt ids still require a known resource', { timeout: 5000 }, async (t) => {
  await t.exception(() => fac.consume('missing', 'exempt-user'), /unknown rate-limit resource/)
  await t.exception(() => fac.acquire('missing', 'exempt-user'), /unknown rate-limit resource/)
  t.pass()
})

test('invalid configs fail at start', { timeout: 5000 }, async (t) => {
  const bad = new RateLimitFacility({ ctx: { root: './' } }, { client: redis, ns: 'bad' }, {})
  await t.exception(
    () => new Promise((resolve, reject) => { bad.start(err => (err ? reject(err) : resolve())) }),
    /positive integer/
  )

  const missing = new RateLimitFacility({ ctx: { root: './' } }, { client: redis, ns: 'missing-ns' }, {})
  await t.exception(
    () => new Promise((resolve, reject) => { missing.start(err => (err ? reject(err) : resolve())) }),
    /requires a "resources" map/
  )

  const badWin = new RateLimitFacility({ ctx: { root: './' } }, { client: redis, ns: 'badwin' }, {})
  await t.exception(
    () => new Promise((resolve, reject) => { badWin.start(err => (err ? reject(err) : resolve())) }),
    /unknown "window"/
  )
})

unhook('teardown', { timeout: 10000 }, teardown)
