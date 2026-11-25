package main

import (
	"context"
	"errors"
	"fmt"
	"log"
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
	InventoryKey        = "inventory:VIP_TICKETS"
	HoldsKey            = "{holds}:VIP_TICKETS"
	zsetKey             = "{holds}:zset"
	RateLimitBucketSize = 3
	RateLimitRefillRate = 1
)

type ReservationService struct {
	rdb *redis.Client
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
// DAY 3 INTERVIEW PROMPT: TEMPORARY CART HOLDS & DISTRIBUTED EXPIRY SWEEPER
// ============================================================================
// Business Scenario:
// When a user reserves a ticket, they have a strict window (`ttl`) to complete
// payment.
// - If they pay before `ttl` elapses (`ConfirmReservation`), the hold is
//   permanently finalized and must NEVER be reclaimed by the expiry sweeper.
// - If they abandon their browser and `ttl` elapses, our fleet of background
//   sweeper workers (`SweepExpiredHolds`) must detect the expired hold,
//   release the ticket back into `InventoryKey` ("inventory:VIP_TICKETS"),
//   and clean up the hold state so another fan can buy the ticket.
//
// Constraints & Edge Cases You Must Handle:
// 1. Multiple stateless Go servers run `SweepExpiredHolds` concurrently every
//    100ms. Two sweepers must NEVER double-refund the same expired reservation!
// 2. What if `ConfirmReservation` is called at the exact same millisecond that
//    a sweeper worker is trying to expire that same `orderID`?
//    - If the sweeper already expired it, `ConfirmReservation` MUST return an
//      error (cannot confirm an expired hold!).
//    - If `ConfirmReservation` succeeded first, the sweeper MUST NOT refund
//      the ticket back to inventory!
// ============================================================================

// TODO 5A: ReserveWithHold
// Atomically (or safely) claim 1 ticket from `InventoryKey` (respecting `idempKey`)
// and register a temporary hold for `orderID` that expires after `ttl`.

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
	redis.call("SET", inventory_key, inventory - 1)

	local t = redis.call("TIME")
	local now_ms = (tonumber(t[1]) * 1000) + math.floor(tonumber(t[2]) / 1000)
	local expire_at = now_ms + ttl_ms
	
	redis.call("SET", idemp_key, "RESERVED")
	redis.call("PEXPIREAT", idemp_key, expire_at)

	
	redis.call("ZADD", zset_key, expire_at, order_id) --expire should be the first parameter 
	redis.call("HSET", hold_key, order_id, to_status)

	return 1
`)

func (s *ReservationService) ReserveWithHold(ctx context.Context, orderID, idempKey string, ttl time.Duration) error {

	return reserveHoldLuaScript.Run(
		ctx,
		s.rdb,
		[]string{HoldsKey, InventoryKey, idempKey, zsetKey},
		orderID,
		"HOLD",
		ttl.Milliseconds(),
	).Err()
}

// TODO 5B: ConfirmReservation
// Called when Stripe webhook succeeds. Finalize the hold for `orderID` so it can
// never expire. Return an error if the hold does not exist or has already expired!

var confirmLuaScript = redis.NewScript(`
	local hold_key = KEYS[1]
	local idemp_key = KEYS[2]
    local zset_key = KEYS[3]

	local order_key= ARGV[1]

	local order_status = redis.call("HGET",hold_key,order_key)
	local expireAt = redis.call("ZSCORE", zset_key, order_key)

	local t = redis.call("TIME")
	local nowMs = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

	if not expireAt then
		return redis.error_reply("Late payment")
	end

	if tonumber(expireAt) <= tonumber(nowMs) then
		return redis.error_reply("Late payment")
	end

	redis.call("SET",idemp_key,"CONFIRMED")
	redis.call("ZREM",zset_key,order_key)
	redis.call("HSET",hold_key,order_key,"CONFIRMED")
	
	return 1
	

`)

func (s *ReservationService) ConfirmReservation(ctx context.Context, orderID, idempKey string) error {
	// YOUR CODE HERE

	err := confirmLuaScript.Run(ctx, s.rdb, []string{HoldsKey, idempKey, zsetKey}, orderID).Err()
	if err != nil {
		return err
	}

	return nil
}

// TODO 5C: SweepExpiredHolds
// Find all currently expired holds, atomically reclaim them, and return their
// tickets to `InventoryKey`. Return the exact number of tickets reclaimed by
// this specific sweeper call.

var popExpiredWithValuesScript = redis.NewScript(`
    local hold_key = KEYS[1]
	local zset_key = KEYS[2]
    local inventory_key =KEYS[3]

	local inventory= redis.call("GET",inventory_key)
	local t = redis.call("TIME")
	local nowMs = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
   
    local items= redis.call("ZRANGEBYSCORE",zset_key,"-inf",nowMs,"LIMIT",0,100)

	if #items == 0 then 
		return 0
	end

	redis.call('ZREM', zset_key, unpack(items))
	redis.call('HDEL', hold_key, unpack(items))

	redis.call("SET",inventory_key,inventory+#items)

	return #items
`)

func (s *ReservationService) SweepExpiredHolds(ctx context.Context) (int64, error) {
	// YOUR CODE HERE

	reclaimed, err := popExpiredWithValuesScript.Run(ctx, s.rdb, []string{HoldsKey, zsetKey, InventoryKey}).Int()
	if err != nil {
		return 0, err
	}
	return int64(reclaimed), err

}

// ============================================================================
// AUTOMATED DAY 3 CHAOS & RACE-CONDITION TEST HARNESS (DO NOT MODIFY)
// ============================================================================
func main() {
	ctx := context.Background()
	fmt.Println("\n⏳ Starting Day 3 Cart Hold & Competing Sweeper Chaos Test...")

	// Seed 10 VIP tickets
	svc, err := NewReservationService(ctx, 10)
	if err != nil {
		log.Fatalf("Failed to init service: %v", err)
	}

	// 1. Reserve all 10 tickets with a short 400ms hold TTL
	for i := 1; i <= 10; i++ {
		orderID := fmt.Sprintf("order_%d", i)
		idempKey := fmt.Sprintf("idemp_%d", i)
		if err := svc.ReserveWithHold(ctx, orderID, idempKey, 400*time.Millisecond); err != nil {
			log.Fatalf("Failed to reserve %s: %v", orderID, err)
		}
	}

	stockAfterReserve, _ := svc.rdb.Get(ctx, InventoryKey).Int64()
	fmt.Printf("[STEP 1: 10 HOLDS CREATED] Remaining Inventory: %d (Expected: 0)\n", stockAfterReserve)

	// 2. Confirm 3 orders (order_1, order_2, order_3) BEFORE they expire
	for i := 1; i <= 3; i++ {
		orderID := fmt.Sprintf("order_%d", i)
		idempKey := fmt.Sprintf("idemp_%d", i)
		if err := svc.ConfirmReservation(ctx, orderID, idempKey); err != nil {
			log.Fatalf("Failed to confirm %s: %v", orderID, err)
		}
	}
	fmt.Println("[STEP 2: 3 ORDERS CONFIRMED] order_1, order_2, order_3 paid in time.")

	// 3. Wait 500ms so the remaining 7 holds (order_4..order_10) expire
	time.Sleep(500 * time.Millisecond)

	// 4. Launch 15 COMPETING sweeper goroutines at the exact same millisecond
	//    to see if they accidentally double-refund the 7 expired tickets!
	var totalReclaimed int64
	var wg sync.WaitGroup
	for w := 0; w < 15; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			reclaimed, err := svc.SweepExpiredHolds(ctx)
			if err != nil {
				log.Printf("Sweeper error: %v", err)
				return
			}
			atomic.AddInt64(&totalReclaimed, reclaimed)
		}()
	}
	wg.Wait()

	finalStock, _ := svc.rdb.Get(ctx, InventoryKey).Int64()
	fmt.Printf("[STEP 3: 15 COMPETING SWEEPERS] Total Reclaimed: %d (Expected: 7) | Final Redis Inventory: %d (Expected: 7)\n",
		totalReclaimed, finalStock)

	// 5. Late Confirmation Test: order_4 tries to confirm AFTER being swept!
	lateErr := svc.ConfirmReservation(ctx, "order_4", "idemp_4")
	fmt.Printf("[STEP 4: LATE PAYMENT GUARD] Confirming expired order_4 returned error: %v (Expected: non-nil error)\n", lateErr)

	if stockAfterReserve == 0 && totalReclaimed == 7 && finalStock == 7 && lateErr != nil {
		fmt.Println("✅ DAY 3 PASSED! Paste your implementation for a brutal Staff Engineer review.")
	} else {
		fmt.Println("❌ DAY 3 FAILED! Check for sweeper double-refund race conditions or missing late-confirm guards.")
	}
}
