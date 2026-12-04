package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

var (
	ErrSoldOut          = errors.New("tickets are completely sold out")
	ErrDuplicateRequest = errors.New("duplicate request: idempotency key already exists")
)

const (
	InventoryKey = "{event:VIP_TICKETS}:inventory"
	HoldsKey     = "{event:VIP_TICKETS}:holds"
	ZSetKey      = "{event:VIP_TICKETS}:zset"
	SequenceKey  = "{event:VIP_TICKETS}:seq"

	RateLimitBucketSize = 3
	RateLimitRefillRate = 1
)

type ReservationService struct {
	rdb *redis.Client
	mux sync.Mutex
}

// ============================================================================
// DAY 1 & DAY 2 COMPLETED IMPLEMENTATIONS
// ============================================================================

func NewReservationService(ctx context.Context, initialStock int64) (*ReservationService, error) {
	redisAddr := "localhost:6379"
	rdb := redis.NewClient(&redis.Options{
		Addr:         redisAddr,
		DialTimeout:  2 * time.Second,
		ReadTimeout:  2 * time.Second,
		WriteTimeout: 2 * time.Second,
		PoolSize:     50,
		MinIdleConns: 10,
	})
	if err := rdb.Ping(ctx).Err(); err != nil {
		return nil, errors.New("Error in pinging the redis")
	}
	if err := rdb.FlushDB(ctx).Err(); err != nil {
		return nil, errors.New("Error in flushing the existing keys")
	}
	if err := rdb.Set(ctx, InventoryKey, initialStock, 0).Err(); err != nil {
		return nil, errors.New("Error in creating key value pair")
	}
	return &ReservationService{
		rdb: rdb,
	}, nil
}

var ratelimitLuaScript = redis.NewScript(`
local key        = KEYS[1]
local size       = tonumber(ARGV[1])
local refillRate = tonumber(ARGV[2])

if not size or not refillRate or refillRate <= 0 then
	return redis.error_reply("invalid rate limit parameters")
end

local t = redis.call("TIME")
local nowMs = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local data = redis.call("HMGET", key, "available_tokens", "last_add_timestamps")
local tokens        = tonumber(data[1])
local lastTimestamp = tonumber(data[2])

if not tokens or not lastTimestamp then
	tokens = size
else
	local elapsedMs = math.max(0, nowMs - lastTimestamp)
	local gained = (elapsedMs / 1000.0) * refillRate
	tokens = math.min(size, tokens + gained)
end

if tokens < 1 then
	return 0
end

tokens = tokens - 1
redis.call("HSET", key,
	"available_tokens", tostring(tokens),
	"last_add_timestamps", nowMs
)

local ttlMs = math.ceil((size / refillRate) * 1000)
redis.call("PEXPIRE", key, ttlMs)

return 1
`)

func (s *ReservationService) RateLimitWithLua(ctx context.Context, userID string) (bool, error) {
	allowed, err := ratelimitLuaScript.Run(
		ctx,
		s.rdb,
		[]string{"ratelimit:" + userID},
		RateLimitBucketSize,
		RateLimitRefillRate,
	).Int()
	if err != nil {
		return false, fmt.Errorf("ratelimiter: redis script error: %w", err)
	}

	return allowed == 1, nil
}

// ============================================================================
// DAY 3 COMPLETED IMPLEMENTATION: CART HOLDS & COMPETING EXPIRY SWEEPER
// ============================================================================

var reserveHoldLuaScript = redis.NewScript(`
	local hold_key      = KEYS[1]
	local inventory_key = KEYS[2]
	local idemp_key     = KEYS[3]
	local zset_key      = KEYS[4]

	local order_id  = ARGV[1]
	local to_status = ARGV[2]
	local ttl_ms    = tonumber(ARGV[3])

	local idemp_status = redis.call("GET", idemp_key)
	if idemp_status then
		return redis.error_reply("Duplicate request")
	end

	local inventory = tonumber(redis.call("GET", inventory_key))
	if not inventory or inventory <= 0 then
		return redis.error_reply("Inventory is empty")
	end
	redis.call("DECR", inventory_key)

	local t = redis.call("TIME")
	local now_ms = (tonumber(t[1]) * 1000) + math.floor(tonumber(t[2]) / 1000)
	local expire_at = now_ms + ttl_ms

	redis.call("SET", idemp_key, "RESERVED")
	redis.call("PEXPIREAT", idemp_key, expire_at)

	redis.call("ZADD", zset_key, expire_at, order_id)
	redis.call("HSET", hold_key, order_id, to_status)

	return 1
`)

func (s *ReservationService) ReserveWithHold(ctx context.Context, orderID, idempKey string, ttl time.Duration) error {
	return reserveHoldLuaScript.Run(
		ctx,
		s.rdb,
		[]string{HoldsKey, InventoryKey, "{event:VIP_TICKETS}:idemp:" + idempKey, ZSetKey},
		orderID,
		"HOLD",
		ttl.Milliseconds(),
	).Err()
}

var confirmLuaScript = redis.NewScript(`
	local hold_key  = KEYS[1]
	local idemp_key = KEYS[2]
	local zset_key  = KEYS[3]

	local order_key = ARGV[1]

	local expireAt = redis.call("ZSCORE", zset_key, order_key)

	local t = redis.call("TIME")
	local nowMs = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

	if not expireAt or tonumber(expireAt) <= nowMs then
		return redis.error_reply("Late payment")
	end

	redis.call("SET", idemp_key, "CONFIRMED")
	redis.call("ZREM", zset_key, order_key)
	redis.call("HSET", hold_key, order_key, "CONFIRMED")

	return 1
`)

func (s *ReservationService) ConfirmReservation(ctx context.Context, orderID, idempKey string) error {
	return confirmLuaScript.Run(
		ctx,
		s.rdb,
		[]string{HoldsKey, "{event:VIP_TICKETS}:idemp:" + idempKey, ZSetKey},
		orderID,
	).Err()
}

var popExpiredWithValuesScript = redis.NewScript(`
	local hold_key      = KEYS[1]
	local zset_key      = KEYS[2]
	local inventory_key = KEYS[3]

	local t = redis.call("TIME")
	local nowMs = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

	local items = redis.call("ZRANGEBYSCORE", zset_key, "-inf", nowMs, "LIMIT", 0, 100)
	if #items == 0 then
		return 0
	end

	redis.call("ZREM", zset_key, unpack(items))
	redis.call("HDEL", hold_key, unpack(items))
	redis.call("INCRBY", inventory_key, #items)

	return #items
`)

func (s *ReservationService) SweepExpiredHolds(ctx context.Context) (int64, error) {
	reclaimed, err := popExpiredWithValuesScript.Run(
		ctx,
		s.rdb,
		[]string{HoldsKey, ZSetKey, InventoryKey},
	).Int64()
	if err != nil {
		return 0, err
	}
	return reclaimed, nil
}

// ============================================================================
// DAY 4 INTERVIEW PROMPT: SINGLE-FLIGHT HOT PATH, STRICT FCFS & BENCHMARKING
// ============================================================================
// Business Scenario:
// Our flash sale now requires strict First-Come, First-Served (FCFS) ranking:
// every successful reservation must receive a unique, contiguous sequence
// number (1, 2, 3, ..., N) with ZERO gaps, even when 500 fans click "Buy"
// simultaneously, some users panic double-click, and some requests hit sold-out.
//
// Constraints & Edge Cases You Must Handle:
// 1. Cluster Safety: All keys touched in your hot-path transaction must live
//    in the same Redis Cluster hash slot.
// 2. Sentinel Errors: Callers must be able to check `errors.Is(err, ErrSoldOut)`
//    and `errors.Is(err, ErrDuplicateRequest)`.
// 3. No Sequence Gaps: If a request is rejected (duplicate or sold out), the
//    FCFS sequence counter MUST NOT be incremented.
// 4. Idempotent Confirm: Stripe webhooks will retry `ConfirmReservation`
//    multiple times for the same already-confirmed order. Retries must succeed
//    without error and without leaking memory in Redis.
// 5. Prove the Speedup: Implement BOTH a multi-round-trip version
//    (`ClaimMultiRoundTrip`) and your single-flight Lua version
//    (`ClaimSingleFlight`) so the harness can benchmark the real TCP latency
//    difference against your local Redis container.
// ============================================================================

// TODO 6A: ClaimMultiRoundTrip
// Perform idempotency check, inventory decrement, FCFS sequence increment,
// and hold registration using separate Go -> Redis network calls (no Lua).
// Return the assigned FCFS sequence number (1-indexed) or an error.
func (s *ReservationService) ClaimMultiRoundTrip(ctx context.Context, orderID, idempKey string, ttl time.Duration) (int64, error) {

	isExists, err := s.rdb.Exists(ctx, idempKey).Result()
	if err != nil {
		return 0, err
	}
	if isExists != 0 {
		return 0, ErrDuplicateRequest
	}

	Insize, err := s.rdb.Decr(ctx, InventoryKey).Result()
	if Insize < 0 {
		s.rdb.Incr(ctx, InventoryKey)
		return 0, ErrSoldOut
	}
	if err != nil {
		return 0, err
	}

	seq_no, err := s.rdb.Incr(ctx, SequenceKey).Result()
	if err != nil {
		return 0, err
	}

	err = s.rdb.Set(ctx, idempKey, "HOLD", ttl).Err()
	if err != nil {
		return 0, err
	}

	err = s.rdb.ZAdd(ctx, orderID, redis.Z{
		Score:  float64(ttl),
		Member: orderID,
	}).Err()
	if err != nil {
		return 0, err
	}

	err = s.rdb.HSet(ctx, HoldsKey, orderID, "HOLD").Err()
	if err != nil {
		return 0, err
	}

	return seq_no, nil
}

// TODO 6B: ClaimSingleFlight
// Collapse the entire hot path (idempotency + inventory + FCFS sequence + hold)
// into ONE atomic Redis Lua script (`EVALSHA`).
// Return the assigned FCFS sequence number (1-indexed) or a proper sentinel error
// (`ErrDuplicateRequest` or `ErrSoldOut`).

var singleFlightLuaScript = redis.NewScript(`
    local hold_key      = KEYS[1]
	local inventory_key = KEYS[2]
	local idemp_key     = KEYS[3]
	local zset_key      = KEYS[4]
	local seq_key 		= KEYS[5]

	local order_id  = ARGV[1]
	local to_status = ARGV[2]
	local ttl_ms    = tonumber(ARGV[3])

	local idemp_status = redis.call("GET", idemp_key)
	if idemp_status then
		return redis.error_reply("ErrDuplicateRequest : Duplicate request")
	end

	local inventory = tonumber(redis.call("GET", inventory_key))
	if not inventory or inventory <= 0 then
		return redis.error_reply("ErrSoldOut : Inventory is empty")
	end
	redis.call("DECR", inventory_key)

	local t = redis.call("TIME")
	local now_ms = (tonumber(t[1]) * 1000) + math.floor(tonumber(t[2]) / 1000)
	local expire_at = now_ms + ttl_ms

	redis.call("SET", idemp_key, "RESERVED")
	redis.call("PEXPIREAT", idemp_key, expire_at)

	redis.call("ZADD", zset_key, expire_at, order_id)
	redis.call("HSET", hold_key, order_id, to_status)

	local seq_no=redis.call("INCR",seq_key)

	return seq_no	
`)

func (s *ReservationService) ClaimSingleFlight(ctx context.Context, orderID, idempKey string, ttl time.Duration) (int64, error) {
	// YOUR CODE HERE
	raw_seq_no, err := singleFlightLuaScript.Run(
		ctx,
		s.rdb,
		[]string{HoldsKey, InventoryKey, "{event:VIP_TICKETS}:idemp:" + idempKey, ZSetKey, SequenceKey},
		orderID,
		"HOLD",
		ttl.Milliseconds(),
	).Result()

	if err != nil {
		if strings.Contains(err.Error(), "ErrDuplicateRequest") {
			return 0, ErrDuplicateRequest

		} else if strings.Contains(err.Error(), "ErrSoldOut") {
			return 0, ErrSoldOut
		} else {
			return 0, err
		}
	}

	seq_no, _ := raw_seq_no.(int64)
	//log.Println(seq_no)
	return seq_no, nil
}

// TODO 6C: ConfirmReservationIdempotent
// Fix the Day 3 double-webhook bug & permanent idempKey RAM leak!
// - Valid active hold -> confirm it, remove from ZSET, set 24h TTL on idempKey.
// - Already confirmed order (Stripe webhook retry) -> return nil (idempotent!).
// - Missing or expired hold -> return an error.

var ConfirmReservationIdempotentLuaScript = redis.NewScript(`
   
    local hold_key  = KEYS[1]
	local idemp_key = KEYS[2]
	local zset_key  = KEYS[3]

	local order_key = ARGV[1]

	local current_status = redis.call("HGET", hold_key,order_key)

	if not current_status then 
	   return redis.error_reply("Late_payment")
	end

	if current_status == "CONFIRMED" then
	   return 1
    end

	local expireAt = redis.call("ZSCORE", zset_key, order_key)



	local t = redis.call("TIME")
	local nowMs = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

	if not expireAt or tonumber(expireAt) <= nowMs then
		return redis.error_reply("Late_payment")
	end

	redis.call("SETEX", idemp_key,86400,"CONFIRMED")
	redis.call("ZREM", zset_key, order_key)
	redis.call("HSET", hold_key, order_key, "CONFIRMED")

	return 1

`)

func (s *ReservationService) ConfirmReservationIdempotent(ctx context.Context, orderID, idempKey string) error {
	// YOUR CODE HERE

	err := ConfirmReservationIdempotentLuaScript.Run(
		ctx,
		s.rdb,
		[]string{HoldsKey, "{event:VIP_TICKETS}:idemp:" + idempKey, ZSetKey},
		orderID,
	).Err()

	if err != nil {
		if strings.Contains(err.Error(), "Late_payment") {
			return errors.New("Late_payment")

		} else {
			return err
		}
	}
	return nil

}

// ============================================================================
// AUTOMATED DAY 4 BENCHMARK & CHAOS TEST HARNESS (DO NOT MODIFY)
// ============================================================================
func main() {
	ctx := context.Background()
	fmt.Println("\n⚡ Starting Day 4 Single-Flight FCFS & Latency Benchmark...")

	const (
		totalTickets = 100
		totalFans    = 500
	)

	// --- BENCHMARK A: Multi-Round-Trip ---
	svcMulti, err := NewReservationService(ctx, totalTickets)
	if err != nil {
		log.Fatalf("Failed to init service: %v", err)
	}

	startMulti := time.Now()
	var wgMulti sync.WaitGroup
	var multiSold int64
	for i := 1; i <= totalFans; i++ {
		wgMulti.Add(1)
		go func(id int) {
			defer wgMulti.Done()
			orderID := fmt.Sprintf("multi_order_%d", id)
			idempKey := fmt.Sprintf("multi_idemp_%d", id)
			if _, err := svcMulti.ClaimMultiRoundTrip(ctx, orderID, idempKey, 5*time.Second); err == nil {
				atomic.AddInt64(&multiSold, 1)
			}
		}(i)
	}
	wgMulti.Wait()
	multiDur := time.Since(startMulti)
	fmt.Printf("[BENCHMARK A: MULTI-ROUND-TRIP]  Sold: %d/%d | Elapsed: %v\n", multiSold, totalTickets, multiDur)

	// --- BENCHMARK B: Single-Flight Lua + Chaos Assertions ---
	svc, err := NewReservationService(ctx, totalTickets)
	if err != nil {
		log.Fatalf("Failed to init service: %v", err)
	}

	var (
		mu          sync.Mutex
		seqs        = make(map[int64]bool)
		soldCount   int64
		soldOutCnt  int64
		dupCount    int64
		unexpected  int64
		winnerOrder string
		winnerIdemp string
	)

	startSingle := time.Now()
	var wg sync.WaitGroup

	// 500 unique fans + 50 duplicate panic-clicks for fan #1
	for i := 1; i <= totalFans; i++ {
		clicks := 1
		if i == 1 {
			clicks = 51
		}
		for c := 0; c < clicks; c++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				orderID := fmt.Sprintf("order_%d", id)
				idempKey := fmt.Sprintf("idemp_%d", id)
				seq, err := svc.ClaimSingleFlight(ctx, orderID, idempKey, 5*time.Second)
				//log.Println(seq)
				if err == nil {
					atomic.AddInt64(&soldCount, 1)
					mu.Lock()
					seqs[seq] = true
					if winnerOrder == "" {
						winnerOrder = orderID
						winnerIdemp = idempKey
					}
					mu.Unlock()
				} else if errors.Is(err, ErrSoldOut) {
					atomic.AddInt64(&soldOutCnt, 1)
				} else if errors.Is(err, ErrDuplicateRequest) {
					atomic.AddInt64(&dupCount, 1)
				} else {
					atomic.AddInt64(&unexpected, 1)
					log.Printf("Unexpected error: %v", err)
				}
			}(i)
		}
	}
	wg.Wait()
	singleDur := time.Since(startSingle)

	// Verify contiguous FCFS sequence 1..100 with zero gaps
	contiguous := len(seqs) == totalTickets
	for s := int64(1); s <= totalTickets; s++ {
		if !seqs[s] {
			contiguous = false
			break
		}
	}

	fmt.Printf("[BENCHMARK B: SINGLE-FLIGHT LUA] Sold: %d/%d | Elapsed: %v (Speedup: %.2fx)\n",
		soldCount, totalTickets, singleDur, float64(multiDur)/float64(singleDur))
	fmt.Printf("[CHAOS CHECK] SoldOut: %d | Duplicates: %d | Unexpected Errors: %d | Contiguous FCFS 1..%d: %v\n",
		soldOutCnt, dupCount, unexpected, totalTickets, contiguous)

	// --- DOUBLE-WEBHOOK IDEMPOTENCY TEST ---
	firstConfirmErr := svc.ConfirmReservationIdempotent(ctx, winnerOrder, winnerIdemp)
	secondConfirmErr := svc.ConfirmReservationIdempotent(ctx, winnerOrder, winnerIdemp)
	idempTTL, _ := svc.rdb.TTL(ctx, "{event:VIP_TICKETS}:idemp:"+winnerIdemp).Result()

	fmt.Printf("[STRIPE DOUBLE-WEBHOOK] 1st Confirm: %v | 2nd Confirm Retry: %v | Idemp TTL: %v\n",
		firstConfirmErr, secondConfirmErr, idempTTL)

	if soldCount == totalTickets &&
		unexpected == 0 &&
		contiguous &&
		firstConfirmErr == nil &&
		secondConfirmErr == nil &&
		idempTTL > 0 {
		fmt.Println("✅ DAY 4 PASSED! Paste your implementation + benchmark output for your brutal review.")
	} else {
		fmt.Println("❌ DAY 4 FAILED! Check FCFS gaps, sentinel error wrapping, double-webhook idempotency, or idempKey TTL.")
	}
}
