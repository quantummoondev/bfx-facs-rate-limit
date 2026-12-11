'use strict'

const CRC = require('crc-32')
const Base = require('@bitfinex/bfx-facs-base')

const DEFAULT_KEY_PREFIX = 'rate-limit'

const CONSUME_FIXED = 'rateLimitConsumeFixed'
const CONSUME_ROLLING = 'rateLimitConsumeRolling'
const CONSUME_SLIDING = 'rateLimitConsumeSliding'
const ACQUIRE = 'rateLimitAcquire'
const RELEASE = 'rateLimitRelease'
const RELEASE_SLIDING = 'rateLimitReleaseSliding'

const SCRIPTS = {
  [CONSUME_FIXED]: `
    local ttl = tonumber(ARGV[2])
    local current = redis.call('INCR', KEYS[1])
    if current == 1 then
      redis.call('EXPIRE', KEYS[1], ttl)
      return {0, ttl}
    end
    if current > tonumber(ARGV[1]) then
      redis.call('DECR', KEYS[1])
      return {1, redis.call('TTL', KEYS[1])}
    end
    return {0, redis.call('TTL', KEYS[1])}
  `,
  [CONSUME_ROLLING]: `
    local now = tonumber(ARGV[1])
    local window = tonumber(ARGV[2])
    local limit = tonumber(ARGV[3])
    redis.call('ZREMRANGEBYSCORE', KEYS[1], 0, now - window)
    local count = redis.call('ZCARD', KEYS[1])
    if count >= limit then
      local oldest = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
      return {1, math.max(1, math.ceil((tonumber(oldest[2]) + window - now) / 1000))}
    end
    redis.call('ZADD', KEYS[1], now, ARGV[4])
    redis.call('PEXPIRE', KEYS[1], window)
    return {0, math.ceil(window / 1000)}
  `,
  [CONSUME_SLIDING]: `
    local limit = tonumber(ARGV[1])
    local ttl = tonumber(ARGV[2])
    local current = redis.call('GET', KEYS[1])
    if current and tonumber(current) >= limit then
      return {1, redis.call('TTL', KEYS[1])}
    end
    redis.call('INCR', KEYS[1])
    redis.call('EXPIRE', KEYS[1], ttl)
    return {0, redis.call('TTL', KEYS[1])}
  `,
  [ACQUIRE]: `
    local ttl = tonumber(ARGV[2])
    local current = redis.call('INCR', KEYS[1])
    if current == 1 then
      redis.call('EXPIRE', KEYS[1], ttl)
    end
    if current > tonumber(ARGV[1]) then
      redis.call('DECR', KEYS[1])
      return {1, redis.call('TTL', KEYS[1])}
    end
    return {0, redis.call('TTL', KEYS[1])}
  `,
  [RELEASE]: `
    local count = redis.call('DECR', KEYS[1])
    if count <= 0 then
      redis.call('DEL', KEYS[1])
      return 0
    end
    return count
  `,
  [RELEASE_SLIDING]: `
    local ttl = tonumber(ARGV[1])
    local count = redis.call('DECR', KEYS[1])
    if count <= 0 then
      redis.call('DEL', KEYS[1])
      return 0
    end
    redis.call('EXPIRE', KEYS[1], ttl)
    return count
  `
}

class RateLimitFacility extends Base {
  constructor (caller, opts, ctx) {
    super(caller, opts, ctx)

    this.name = 'rate-limit'
    // A programmatic opts.conf replaces the config file entirely, so the base
    // file read is skipped.
    this._hasConf = !opts.conf
    if (opts.conf) {
      this.conf = opts.conf
    }
    // The base already defaulted opts.ns to its own name ('facility'); re-default
    // from the original opts so a direct instantiation without ns finds the
    // 'rate-limit' config key, while an explicit opts.ns still wins.
    this.opts = Object.assign({ ns: this.name }, opts)
    this._keyPrefix = opts.keyPrefix || DEFAULT_KEY_PREFIX
    this.init()

    this._clients = this._clientsFromOpts(opts)
    const exempt = opts.exempt || (this.conf || {}).exempt || []
    this._exempt = new Set(exempt.map(String))
  }

  _clientsFromOpts (opts) {
    const clients = opts.clients || (opts.client ? [opts.client] : [])

    if (clients.length === 0) {
      throw new Error('rate-limit facility requires opts.client or opts.clients')
    }

    return clients
  }

  _start (cb) {
    // The base start is callback-based; bridge it once so the ordered steps
    // run with await, and report failures back through cb.
    const run = async () => {
      await new Promise((resolve, reject) => {
        super._start(err => (err ? reject(err) : resolve()))
      })
      this._validateConf()
      this._defineCommands()
      cb()
    }

    run().catch(err => cb(err))
  }

  _validateConf () {
    const resources = (this.conf || {}).resources

    if (!resources || typeof resources !== 'object') {
      throw new Error('rate-limit config requires a "resources" map')
    }

    for (const [resource, conf] of Object.entries(resources)) {
      if (!Number.isInteger(conf.limit) || conf.limit < 1) {
        throw new Error(`rate-limit resource "${resource}" requires a positive integer "limit"`)
      }

      if (!Number.isInteger(conf.interval) || conf.interval < 1) {
        throw new Error(`rate-limit resource "${resource}" requires an integer "interval" in seconds`)
      }

      if (conf.window !== undefined && conf.window !== 'fixed' && conf.window !== 'rolling' && conf.window !== 'sliding') {
        throw new Error(`rate-limit resource "${resource}" has an unknown "window"`)
      }
    }
  }

  _defineCommands () {
    this._clients.forEach(client => {
      for (const [name, lua] of Object.entries(SCRIPTS)) {
        client.defineCommand(name, { numberOfKeys: 1, lua })
      }
    })
  }

  isExempt (id) {
    return this._exempt.has(id)
  }

  _confFor (resource) {
    const conf = this.conf.resources[resource]

    if (!conf) {
      throw new Error(`unknown rate-limit resource: ${resource}`)
    }

    return conf
  }

  _key (resource, id) {
    if (typeof id !== 'string' || id === '') {
      throw new Error('rate-limit id must be a non-empty string')
    }

    return `${this._keyPrefix}:${resource}:${id}`
  }

  _validate (resource, id) {
    const conf = this._confFor(resource)
    const key = this._key(resource, id)

    return { conf, key }
  }

  _clientFor (key) {
    if (this._clients.length === 1) {
      return this._clients[0]
    }

    const ix = Math.abs(CRC.str(key)) % this._clients.length
    return this._clients[ix]
  }

  _member (now) {
    return `${now}:${Math.random().toString(36).slice(2)}`
  }

  consume (resource, id) {
    const { conf, key } = this._validate(resource, id)

    if (this.isExempt(id)) {
      return Promise.resolve([0, 0])
    }

    const client = this._clientFor(key)

    if (conf.window === 'rolling') {
      const now = Date.now()
      return client[CONSUME_ROLLING](key, now, conf.interval * 1000, conf.limit, this._member(now))
    }

    if (conf.window === 'sliding') {
      return client[CONSUME_SLIDING](key, conf.limit, conf.interval)
    }

    return client[CONSUME_FIXED](key, conf.limit, conf.interval)
  }

  acquire (resource, id) {
    const { conf, key } = this._validate(resource, id)

    if (this.isExempt(id)) {
      return Promise.resolve([0, 0])
    }

    const client = this._clientFor(key)

    if (conf.window === 'sliding') {
      return client[CONSUME_SLIDING](key, conf.limit, conf.interval)
    }

    return client[ACQUIRE](key, conf.limit, conf.interval)
  }

  release (resource, id) {
    // Validate the resource in every mode: sliding release needs the
    // interval, and a release for an unknown resource is a programming
    // error, not a no-op.
    const conf = this._confFor(resource)

    if (typeof id !== 'string' || id === '') {
      throw new Error('rate-limit id must be a non-empty string')
    }

    if (this.isExempt(id)) {
      return Promise.resolve(0)
    }

    const key = this._key(resource, id)
    const client = this._clientFor(key)

    if (conf.window === 'sliding') {
      return client[RELEASE_SLIDING](key, conf.interval)
    }

    return client[RELEASE](key)
  }
}

module.exports = RateLimitFacility
