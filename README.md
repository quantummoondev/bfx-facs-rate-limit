# bfx-facs-rate-limit

Redis rate-limit facility: fixed-window, rolling-window and sliding-window
counters, plus concurrency slots, all backed by Lua scripts run against an
ioredis client.

## Development

```
git clone https://github.com/bitfinexcom/bfx-facs-rate-limit
cd bfx-facs-rate-limit
```

## Usage

In your service, run:

```
npm i --save https://github.com/bitfinexcom/bfx-facs-rate-limit
```

### Integration

RateLimitFacility extends Facility from bfx-facs-base. It does not create its
own redis connection: it receives an ioredis client (or one per sharded store)
through `opts` and defines its Lua commands on it. The client is normally the
`cli_rw` of an existing bfx-facs-redis facility.

```js
// within a worker
init () {
  super.init()

  this.setInitFacs([
    // the redis facility must start first (lower priority number)
    ['fac', '@bitfinex/bfx-facs-redis', 'p0', 'p0', { /* redis conf */ }, -1],
    ['fac', '@bitfinex/bfx-facs-rate-limit', 'p0', 'p0', () => ({
      client: this.redis_p0.cli_rw
      // or, for a sharded store (one ioredis client per store):
      // clients: this.redisStore_p0.rw
    }), 0]
  ])
}
```

The worker reaches the facility as `this.rateLimit_p0` (the cleaned facility
name, camelCased, plus the label). The third tuple element is the `ns` that
selects the namespace in the config file; the fourth is the label used to
store and reach the facility on the worker.

Sharding: when `clients` has more than one entry, every key is routed to a
client with `crc-32(key) % clients.length`, so a given resource + id always
lands on the same client.

### Options

- `client` or `clients` (required) — the ioredis client(s) the scripts are
  defined on.
- `ns` — the config namespace, defaults to `rate-limit`.
- `conf` — a programmatic `{ resources, exempt }` object. When present it
  replaces the config file entirely: no file is read.
- `keyPrefix` — the key namespace prefix, defaults to `rate-limit`. Keys are
  created as `<keyPrefix>:<resource>:<id>`.
- `exempt` — a list of ids that are never counted. Takes precedence over the
  `exempt` list in the config; ids are normalized to strings (deployment confs
  may hold numeric ids).

### Configuration

`config/facs/rate-limit.config.json` in your service, keyed by the facility
namespace — the `ns` of the `setInitFacs` tuple (`opts.ns`, which defaults to
`rate-limit` when the facility is instantiated directly):

```json
{
  "p0": {
    "exempt": ["user-123"],
    "resources": {
      "deposit": { "limit": 3, "interval": 60 },
      "login": { "limit": 10, "interval": 60, "window": "rolling" }
    }
  }
}
```

- `resources.<name>.limit` (required, positive integer) — max hits per window.
- `resources.<name>.interval` (required, integer seconds) — window length.
- `resources.<name>.window` (optional, `"fixed"` | `"rolling"` | `"sliding"`)
  — defaults to `"fixed"`. Fixed: a counter that resets `interval` seconds
  after the first hit. Rolling: a sliding window where each hit ages out after
  `interval`. Sliding: a counter whose expiry is refreshed on every allowed
  hit; a denied hit only reads the counter (no write, no TTL refresh), so the
  window only moves forward while traffic flows. `release` on a sliding
  resource decrements the counter and refreshes the TTL; the key is removed on
  the last release.
- `exempt` (optional, list of ids) — never counted.

The config is validated when the facility starts: an invalid resource, an
unknown `window` or a missing `resources` map makes the worker fail fast on
boot, not at the first request. Keys are created as
`<keyPrefix>:<resource>:<id>` (the default prefix is `rate-limit`); `id` must
be a non-empty string (bad ids throw).

## Main functions

All methods resolve a promise and throw (synchronously) on programming errors
(unknown resource, bad id — checked even for exempt ids, which are otherwise
never counted and never touch redis). One resource should use one mode:
`consume` and `acquire` share the same counter key, so mixing them on one
resource is a misconfiguration. A denied `consume` or `acquire` never
mutates the counter.

### `fac.consume(resource, id) => Promise<[limited, ttl]>`

Consume one hit of a rate window (fixed, rolling or sliding, per the resource
config). A denied hit consumes nothing.

- `limited (number)` — `0` allowed, `1` over the limit
- `ttl (number)` — seconds to wait. Fixed: until the window resets. Rolling:
  on a denial, until the oldest hit ages out (at least 1); on an allowance,
  the window length. Sliding: until the window expires — the expiry is
  refreshed by every allowed hit, a denial reports the remaining TTL without
  touching the key. For a counter that was set by hand without an expiry the
  raw `TTL` of `-1` is reported.

### `fac.acquire(resource, id) => Promise<[limited, ttl]>`

Take a concurrency slot (at most `limit` simultaneous holders). A denied
acquire leaves the counter unchanged.

- `limited (number)` — `0` slot taken, `1` at capacity
- `ttl (number)` — seconds until the slot expires if never released

### `fac.release(resource, id) => Promise<number>`

Free a concurrency slot taken with `acquire` (or a sliding hit taken with
`consume`/`acquire` on a sliding resource). Returns the remaining slots, `0`
once the last one is freed. On a sliding resource the release also refreshes
the window TTL; releasing a counter that no longer exists is a no-op (the
key is removed, the counter never goes negative). Release exactly once per
successful `acquire`: releasing more (or releasing one that was never taken)
removes the counter even while other holders still have slots, so late
acquires can then exceed the configured concurrency.

### `fac.isExempt(id) => boolean`

Whether the id is in the `exempt` list.

## Usage examples

Rate-limit a resource (fixed window, 3 hits / 60s):

```js
const [limited, ttl] = await this.rateLimit_p0.consume('deposit', userId)

if (limited) {
  return reply.status(429).send({ error: `try again in ${ttl}s` })
}
```

Concurrency guard (at most 2 simultaneous operations per user):

```js
const [busy] = await this.rateLimit_p0.acquire('transfer', userId)

if (busy) {
  throw new Error('user already has a transfer running')
}

try {
  await doTransfer()
} finally {
  await this.rateLimit_p0.release('transfer', userId)
}
```
