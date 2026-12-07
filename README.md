# bfx-facs-rate-limit

Redis rate-limit facility: fixed-window and rolling-window counters, plus
concurrency slots, all backed by Lua scripts run against an ioredis client.

## Development

```
git clone https://github.com/bitfinexcom/bfx-facs-rate-limit
cd bfx-facs-rate-limit
git remote add upstream https://github.com/bitfinexcom/bfx-facs-rate-limit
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
// within a worker constructor
this.setInitFacs([
  // start the redis facility first
  ['fac', 'bfx-facs-redis', '0', '0', {}, -4],

  ['fac', 'bfx-facs-rate-limit', '0', '0', () => {
    return {
      client: this.redis_0.cli_rw
      // or, for a sharded store:
      // clients: this.redis_store.rw
    }
  }, -3]
])
```

Sharding: when `clients` has more than one entry, every key is routed to a
client with `crc-32(key) % clients.length`, so a given resource + id always
lands on the same client.

### Configuration

`config/facs/rate-limit.config.json`, keyed by the facility namespace
(`opts.ns`, which defaults to `rate-limit`):

```json
{
  "rate-limit": {
    "exempt": ["user-123"],
    "resources": {
      "deposit": { "limit": 3, "interval": 60 },
      "login": { "limit": 10, "interval": 60, "window": "rolling" }
    }
  }
}
```

- `resources.<name>.limit` (required, positive integer) — max hits per window.
- `resources.<name>.interval` (required, seconds) — window length.
- `resources.<name>.window` (optional, `"fixed"` | `"rolling"`) — defaults to
  `"fixed"`. Fixed: a counter that resets `interval` seconds after the first
  hit. Rolling: a sliding window where each hit ages out after `interval`.
- `exempt` (optional, list of ids) — never counted.

Keys are created as `rate-limit:<resource>:<id>`.

## Main functions

### `fac.consume(resource, id) => Promise<[limited, ttl]>`

Consume one hit of a rate window (fixed or rolling, per the resource
config).

- `limited (number)` — `0` allowed, `1` over the limit
- `ttl (number)` — seconds until the window resets

### `fac.acquire(resource, id) => Promise<[limited, ttl]>`

Take a concurrency slot (at most `limit` simultaneous holders). A denied
acquire leaves the counter unchanged.

- `limited (number)` — `0` slot taken, `1` at capacity
- `ttl (number)` — seconds until the slot expires if never released

### `fac.release(resource, id) => Promise<number>`

Free a concurrency slot taken with `acquire`. Returns the remaining slots,
`0` once the last one is freed.

### `fac.isExempt(id) => boolean`

Whether the id is in the `exempt` list.

## Usage examples

Rate-limit a resource (fixed window, 3 hits / 60s):

```js
const [limited, ttl] = await this.facs['rate-limit'].consume('deposit', userId)

if (limited) {
  return reply.status(429).send({ error: `try again in ${ttl}s` })
}
```

Concurrency guard (at most 2 simultaneous operations per user):

```js
const [busy] = await fac.acquire('transfer', userId)

if (busy) {
  throw new Error('user already has a transfer running')
}

try {
  await doTransfer()
} finally {
  await fac.release('transfer', userId)
}
```
