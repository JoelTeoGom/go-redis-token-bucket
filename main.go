package main

import (
	"log"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	capacity = 20 //max tokens in bucket (burst limit)
	rate     = 1  //10 tokens every 10 seconds == 1 token per second
	cost     = 1  //cost of each request in tokens
)

type ClientBucket struct {
	Tokens     int   `redis:"tokens"`
	LastRefill int64 `redis:"last_refill"`
}

var rateLimitScript = redis.NewScript(`
	local key      = KEYS[1]
	local capacity = tonumber(ARGV[1])
	local rate     = tonumber(ARGV[2])
	local cost     = tonumber(ARGV[3])
	local now      = tonumber(ARGV[4])

	local data   = redis.call('HMGET', key, 'tokens', 'last_refill')
	local tokens = tonumber(data[1])
	local last   = tonumber(data[2])

	-- first request from this client: start with a full bucket
	if tokens == nil then
		tokens = capacity
		last   = now
	end

	-- refill proportionally to the elapsed time
	local elapsed = math.max(0, now - last)
	tokens = math.min(capacity, tokens + (elapsed * rate / 1000))

	local allowed = 0
	if tokens >= cost then
		tokens  = tokens - cost
		allowed = 1
	end

	redis.call('HSET', key, 'tokens', tokens, 'last_refill', now)
	-- TTL = time to refill from empty, plus a margin; evicts idle clients
	redis.call('PEXPIRE', key, math.ceil(capacity / rate * 1000) + 1000)

	local retry_after = 0
	if allowed == 0 then
		retry_after = math.ceil((cost - tokens) / rate)
	end

	return { allowed, math.floor(tokens), retry_after }
`)

func main() {
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}
	rdb := redis.NewClient(&redis.Options{
		Addr: os.Getenv("REDIS_ADDR"),
	})

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		clientID := r.Header.Get("X-Client-ID")
		if clientID == "" {
			http.Error(w, "missing X-Client-ID header", http.StatusBadRequest)
			return
		}

		res, err := rateLimitScript.Run(ctx, rdb,
			[]string{"ratelimit:global:" + clientID},     // KEYS
			capacity, rate, cost, time.Now().UnixMilli(), // ARGV
		).Int64Slice()
		if err != nil {
			//redis failed / script wrong
			log.Println("rate limit script:", err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		allowed, remaining, retryAfter := res[0], res[1], res[2]

		w.Header().Set("X-RateLimit-Limit", strconv.Itoa(capacity))
		w.Header().Set("X-RateLimit-Remaining", strconv.FormatInt(remaining, 10))

		if allowed == 0 {
			// rate limit exceeded
			w.Header().Set("Retry-After", strconv.FormatInt(retryAfter, 10))
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("Hello, World!"))
	})

	log.Println("listening on :" + port)
	log.Fatal(http.ListenAndServe(":"+port, nil))
}
