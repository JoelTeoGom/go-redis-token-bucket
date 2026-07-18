# Distributed Rate Limiter

A minimal demonstration of a **distributed token bucket rate limiter** built with Go, Redis and a
Lua script. Four identical API nodes share a single Redis instance, so a client is limited to its
quota *across the whole cluster* — not per node.

The point of this project is to show how the token bucket algorithm behaves (bursts, refill,
rejection) and why the counter update has to be atomic. It is a learning exercise, not a library.

> [!WARNING]
> **This is a toy. Do not use it in production.**
>
> It deliberately skips everything a real service needs:
> - The client identity comes straight from an unauthenticated `X-Client-ID` header, so anyone can
>   impersonate anyone else — or bypass the limit entirely by sending a random value per request.
>   A real system derives identity from an authenticated token or API key.
> - No TLS, no authentication, no authorization, no input validation.
> - Redis has no password, no ACLs and is exposed on the host port.
> - No graceful shutdown, no structured logging, no metrics, no tests.
> - Redis is a single point of failure with no replication, and the failure mode is fail-closed
>   (see [Limitations](#limitations)).

---

## Architecture

```
                   ┌──────────┐
                   │  client  │   1000 concurrent requests,
                   │  (Go)    │   randomly spread over 4 ports
                   └────┬─────┘
        ┌───────────┬───┴───────┬───────────┐
        ▼           ▼           ▼           ▼
    ┌───────┐   ┌───────┐   ┌───────┐   ┌───────┐
    │ node1 │   │ node2 │   │ node3 │   │ node4 │
    │ :8081 │   │ :8082 │   │ :8083 │   │ :8084 │
    └───┬───┘   └───┬───┘   └───┬───┘   └───┬───┘
        └───────────┴─────┬─────┴───────────┘
                          ▼
                   ┌─────────────┐
                   │    Redis    │  one bucket per client:
                   │             │  ratelimit:global:<client-id>
                   └─────────────┘
```

The nodes hold **no state**. All of it lives in Redis, which is what makes the limit *distributed*:
it does not matter which node a request lands on, they all read and write the same bucket.

| File | Role |
| --- | --- |
| [`main.go`](main.go) | The API node — HTTP handler plus the embedded Lua script |
| [`client/main.go`](client/main.go) | Load generator that hammers all four nodes and writes `client.log` |
| [`docker-compose.yml`](docker-compose.yml) | Redis plus four copies of the node on different ports |

---

## The token bucket algorithm

Picture a bucket that holds tokens. Every request takes one token out. A tap refills the bucket at a
constant rate, and the bucket has a maximum size — once full, extra tokens overflow and are lost.

- If a token is available → the request is **allowed** and the token is consumed.
- If the bucket is empty → the request is **rejected** with `429 Too Many Requests`.

Three constants control it, defined in [`main.go`](main.go):

```go
const (
	capacity = 20 // max tokens in the bucket — this is the burst limit
	rate     = 1  // tokens refilled per second — this is the sustained limit
	cost     = 1  // tokens consumed per request
)
```

The reason this algorithm is popular is that it separates two limits that people often conflate:

- **Sustained rate** (`rate`) — the long-run average a client is allowed, 1 req/s here.
- **Burst** (`capacity`) — how much unused quota a client may bank up and spend at once, 20 here.

A client that has been idle for a while can fire 20 requests instantly and then settles into 1/s.
That is usually what you want: real traffic is bursty, and rejecting a short spike from an otherwise
well-behaved client is user-hostile. A naive fixed-window counter cannot express this distinction.

### Lazy refill

There is no background job topping up buckets. Instead each bucket stores *when it was last touched*
and the refill is computed on the fly, only when a request arrives:

```
elapsed = now - last_refill                       (milliseconds)
tokens  = min(capacity, tokens + elapsed * rate / 1000)
```

This is the trick that makes the whole thing cheap. With a million idle clients you do zero work —
a bucket costs nothing until someone actually sends a request.

---

## Why a Lua script?

The check-and-decrement has to be **atomic**. Without atomicity, the sequence looks like this:

```
node1: GET tokens  → 1
node2: GET tokens  → 1          ← both nodes read the same value
node1: SET tokens    0          ← both allow the request
node2: SET tokens    0          ← the limit was exceeded
```

This is a classic read-modify-write race, and under real concurrency it is not rare — the client here
fires hundreds of simultaneous requests across four nodes, so it would happen constantly.

Redis executes a Lua script **atomically**: while the script runs, no other command from any client
can be interleaved. Read, refill, compare, decrement and write become one indivisible operation.

The script also collapses what would otherwise be several round trips (read, compute, write) into a
**single** one. Under load that difference dominates the latency of the whole check.

`redis.NewScript` uploads the script once and afterwards calls it by its SHA1 via `EVALSHA`, so the
source text is not re-sent on every request.

### What the script does, step by step

```lua
local data   = redis.call('HMGET', key, 'tokens', 'last_refill')
```

Each bucket is a Redis **hash** with two fields, so both are fetched in one call. A plain string
key could not hold two values without serializing them by hand.

```lua
if tokens == nil then
    tokens = capacity
    last   = now
end
```

**The bucket creates itself, full, on a client's first request.** There is no seeding step at
startup. This matters for three reasons: it works for clients you have never seen before, it does
not need every node to agree on who to pre-create (four nodes booting at once would each reset the
same buckets), and it survives Redis restarts and key expiry.

```lua
local elapsed = math.max(0, now - last)
tokens = math.min(capacity, tokens + (elapsed * rate / 1000))
```

The lazy refill described above. `math.max(0, ...)` guards against a negative elapsed time — the
timestamp is generated by whichever node handled the request, and clocks on different machines are
never perfectly in sync, so a later request can legitimately carry an earlier timestamp.

`math.min(capacity, ...)` is what enforces the burst ceiling: an idle client accumulates tokens only
up to `capacity`, it cannot bank unlimited quota by staying quiet for a day.

```lua
redis.call('PEXPIRE', key, math.ceil(capacity / rate * 1000) + 1000)
```

A TTL set to the time it takes to refill from empty to full, plus a margin. After that the bucket
would be full anyway, so keeping it around says nothing — deleting it and letting it be recreated on
demand is equivalent, and it stops Redis growing without bound as clients come and go.

```lua
return { allowed, math.floor(tokens), retry_after }
```

The script returns everything the HTTP layer needs, so the handler does not have to make a second
call to build its response headers.

---

## HTTP contract

| | |
| --- | --- |
| Request header | `X-Client-ID: <id>` — required, `400` without it |
| `200 OK` | Request allowed |
| `429 Too Many Requests` | Bucket empty |
| `500` | Redis unreachable or script error |

Every response carries `X-RateLimit-Limit` and `X-RateLimit-Remaining`. A `429` additionally carries
`Retry-After` with the number of seconds until a token is available, so a well-behaved client knows
exactly how long to back off instead of guessing.

```console
$ curl -i -H "X-Client-ID: test-client-1" http://localhost:8081/hello
HTTP/1.1 200 OK
X-Ratelimit-Limit: 20
X-Ratelimit-Remaining: 19

Hello, World!
```

---

## Running it

```bash
docker compose up --build          # Redis + four nodes on :8081-:8084
go run ./client                    # load generator, writes client.log
```

Useful while it runs:

```bash
docker compose logs -f node1       # follow one node
docker compose ps                  # what is up
docker compose down                # tear everything down
```

The client is a **demonstration of one client hitting many nodes**. It fires 1000 requests spread
randomly across the four ports, pausing one second every 100 iterations so the run stretches over
roughly ten seconds and you can watch the bucket refill in real time. A `sync.WaitGroup` keeps
`main` alive until every in-flight request has finished, otherwise the process would exit and the
log would come out truncated.

---

## Reading the logs

`client.log` is one JSON object per line, truncated on every run:

```json
{"time":"2026-07-18T19:25:46.350425415+02:00","client":"test-client-1","status":"200 OK","port":"8081","body":"Hello, World!"}
{"time":"2026-07-18T19:25:47.352653884+02:00","client":"test-client-1","status":"200 OK","port":"8081","body":"Hello, World!"}
{"time":"2026-07-18T19:25:47.354411857+02:00","client":"test-client-1","status":"429 Too Many Requests","port":"8082","body":""}
{"time":"2026-07-18T19:25:47.354471685+02:00","client":"test-client-1","status":"429 Too Many Requests","port":"8083","body":""}
```

A typical run out of 1000 requests:

```
  16  200 OK
 984  429 Too Many Requests
```

And the allowed requests, broken down by which node served them:

```
   6  port 8081
   3  port 8082
   2  port 8083
   5  port 8084
```

**This split is the whole point.** The 16 successful requests are spread across all four nodes, yet
they still add up to a single shared quota. If each node kept its own in-memory bucket, the client
would have gotten `4 × 20 = 80` free requests instead of one cluster-wide allowance.

The exact number of `200`s varies between runs, which is worth understanding rather than being
surprised by. Starting from a completely cold bucket you get roughly:

```
capacity + (run_duration × rate)  =  20 + (11s × 1/s)  ≈  31 allowed
```

A run started *shortly after* a previous one gets fewer — the bucket has not refilled yet, since the
TTL is 21 seconds. The 16 above is exactly that case. To see the cold-start number, wait for the TTL
to expire or clear the state:

```bash
docker compose exec redis redis-cli FLUSHALL
```

---

## How this is done for real

This project puts the rate limiter *inside* the application, which is the clearest way to see the
algorithm but not where it usually belongs. In a production setup the layers typically look like:

```
client → CDN / WAF → load balancer → API gateway → your services
                                     ▲
                                     └── rate limiting normally happens here
```

The **load balancer** (nginx, HAProxy, an ALB) spreads traffic across instances and often provides a
crude limiter of its own — usually per IP, and per instance rather than shared.

The **API gateway** (Kong, Envoy, Apigee, AWS API Gateway, Cloudflare) is where real rate limiting
lives. It sits in front of everything, has already authenticated the caller — so it can key the
limit on a real identity like an API key or tenant, not a spoofable header — and applies the policy
once, centrally, before a request ever reaches your code. That means the limit is consistent across
every service and your applications do not each reimplement it.

Underneath, those gateways run essentially the algorithm in this repo: a token bucket (or a sliding
window) backed by a shared store, updated atomically. The ideas here are the real ones — what is
missing is authenticated identity, tiered quotas per plan, multi-region replication, and graceful
degradation when the store is unavailable.

---

## Limitations

- **Fail-closed.** If Redis is down, every request gets a `500`. Production systems usually fail
  *open* — allowing traffic through unlimited is often less damaging than a total outage — or fall
  back to a local in-memory limit. This is a deliberate policy decision, not a detail.
- **Single Redis instance.** No replication, no failover, and one hot key per client.
- **Clock skew.** Timestamps come from the nodes, not from Redis. `math.max(0, ...)` stops skew from
  breaking the math, but a badly wrong clock still distorts refill. Using Redis's own `TIME` command
  would fix this at the cost of making the script non-deterministic.
- **One global limit.** Every client gets the same `capacity` and `rate`. Real systems vary them per
  plan, per endpoint and per method.
- **Trusted client identity.** As stated at the top — the header is spoofable and unauthenticated.
