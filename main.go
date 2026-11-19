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
	InventoryKey = "inventory:VIP_TICKETS"
)

// ============================================================================
// DAY 2 INTERVIEW PROMPT: DISTRIBUTED RATE LIMITER
// ============================================================================
// Business Requirement:
// We run multiple stateless Go servers behind a load balancer. Implement a
// distributed rate limiter in Redis for a given `userID` that allows a burst
// of up to 3 requests, and refills continuously at a rate of 1 token per second.
//
// Constraints:
// - Must be 100% free of race conditions when multiple requests for the same
//   user hit different Go servers at the exact same millisecond.
// - Must not leak Redis memory over time if millions of unique users visit once
//   and never return.
// ============================================================================

// TODO 4: Implement RateLimitWithLua
type RateLimit struct {
	BucketSize        int   `redis:"bucket_size"`
	AvaliableTokens   int   `redis:"avaliable_tokens"`
	Refilrate         int   `redis:"refilrate"`
	LastAddTimeStamps int64 `redis:"last_add_timestamps"`
}

var ratelimitLuaScript = redis.NewScript(`
local key        = KEYS[1]
local size       = tonumber(ARGV[1])
local refillRate = tonumber(ARGV[2])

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
		[]string{"Ratelimit:" + userID},
		3,
		1,
	).Int()
	if err != nil {
		return false, fmt.Errorf("ratelimiter: redis script error: %w", err)
	}

	return allowed == 1, nil
}

type ReservationService struct {
	rdb *redis.Client
}

// ============================================================================
// DAY 1 CHALLENGE: YOU WRITE THE CODE IN THE 3 TODO FUNCTIONS BELOW!
// Timebox: 60-90 minutes.
// ============================================================================

// TODO 1: Configure a Production-Grade Redis Client
// Requirements:
// - Connect to "localhost:6379"
// - Set DialTimeout, ReadTimeout, WriteTimeout (e.g., 2 seconds each) so hung sockets never freeze Go goroutines
// - Set PoolSize (e.g., 50 connections) and MinIdleConns (e.g., 10)
// - Ping Redis to verify the connection works before returning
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
	err := rdb.Ping(ctx).Err()
	if err != nil {
		return nil, errors.New("Error in pinging the redis")
	}
	err = rdb.FlushDB(ctx).Err()
	if err != nil {
		return nil, errors.New("Error in flushing the existing keys")
	}
	err = rdb.Set(ctx, InventoryKey, initialStock, 0).Err()
	if err != nil {
		return nil, errors.New("Error in creating key value pair")
	}
	return &ReservationService{
		rdb: rdb,
	}, nil
}

// TODO 2: Implement ClaimTicketNaive (To prove why GET + DECR fails under concurrency!)
// Requirements:
// 1. Read current stock using rdb.Get(ctx, InventoryKey).Int64()
// 2. If stock <= 0, return ErrSoldOut
// 3. Sleep for 2 milliseconds (time.Sleep(2 * time.Millisecond)) to simulate network jitter
// 4. Decrement stock using rdb.Decr(ctx, InventoryKey).Result()
// 5. Return nil
func (s *ReservationService) ClaimTicketNaive(ctx context.Context, userID, idempKey string) error {
	stock, err := s.rdb.Get(ctx, InventoryKey).Int64()
	if err != nil {
		return errors.New("Error in getting the stock count")
	}
	if stock < 0 {
		return ErrSoldOut
	}
	time.Sleep(2 * time.Millisecond)
	s.rdb.Decr(ctx, InventoryKey)
	return nil

}

// TODO 3: Implement ClaimTicketAtomic (Using real Redis SetNX + Decr + Compensating Incr)
// Requirements:
//  1. Idempotency Guard: Lock key "idemp:" + idempKey with value "RESERVED" and TTL 24*time.Hour
//     using SetNX (or SetArgs with Mode: "NX").
//     - If it returns false (key already exists!), return ErrDuplicateRequest.
//     - If it returns an actual network/Redis error, return that error.
//  2. Atomic Inventory Decrement: Call rdb.Decr(ctx, InventoryKey).Result()
//     - Think carefully: What if Decr returns a number < 0 (e.g., -1, -2, -50)?
//     - That means we are SOLD OUT!
//     - CRITICAL CLEANUP: If Decr < 0, what two things MUST you undo in Redis before returning ErrSoldOut
//     so your Redis counter doesn't stay at -995 and the user's idempotency key isn't permanently locked?
//  3. If Decr >= 0, return nil!
func (s *ReservationService) ClaimTicketAtomic(ctx context.Context, userID, idempKey string) error {
	is_exist, err := s.rdb.SetNX(ctx, "idemp:"+idempKey, "RESERVED", 24*time.Hour).Result()
	if err != nil {
		return errors.New("Redis error: checking if a key exists or not")
	}
	if !is_exist {
		return ErrDuplicateRequest
	}
	count, err := s.rdb.Decr(ctx, InventoryKey).Result()
	if err != nil {
		return errors.New("Redis error: in Decr")
	}
	if count < 0 {
		s.rdb.Incr(ctx, InventoryKey).Err()
		s.rdb.Del(ctx, "idemp:"+idempKey)
		return ErrSoldOut
	}
	return nil
}

// ============================================================================
// AUTOMATED DAY 2 CHAOS & CONCURRENCY TEST HARNESS (DO NOT MODIFY)
// ============================================================================
func main() {
	ctx := context.Background()

	fmt.Println("\n🚦 Starting Day 2 Rate Limiter Stress Test...")
	svc, err := NewReservationService(ctx, 50)
	if err != nil {
		log.Fatalf("Failed to init service: %v", err)
	}

	// 1. Concurrent Burst Test: 20 goroutines firing at the exact same millisecond
	var allowedCount int64
	var blockedCount int64
	var wg sync.WaitGroup

	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ok, err := svc.RateLimitWithLua(ctx, "scalper_bot_99")
			if err != nil {
				log.Printf("Rate limiter error: %v", err)
				return
			}
			if ok {
				atomic.AddInt64(&allowedCount, 1)
			} else {
				atomic.AddInt64(&blockedCount, 1)
			}
		}()
	}
	wg.Wait()

	fmt.Printf("[BURST TEST] Allowed: %d (Expected: 3) | Blocked: %d (Expected: 17)\n", allowedCount, blockedCount)

	// 2. Continuous Refill Test: Wait 1.1 seconds (should refill ~1 token)
	time.Sleep(1100 * time.Millisecond)
	okAfterWait, err := svc.RateLimitWithLua(ctx, "scalper_bot_99")
	if err != nil {
		log.Fatalf("Rate limiter error on refill check: %v", err)
	}
	fmt.Printf("[REFILL TEST] Request after 1.1s wait allowed: %v (Expected: true)\n", okAfterWait)

	if allowedCount == 3 && blockedCount == 17 && okAfterWait {
		fmt.Println("✅ DAY 2 PASSED! Paste your implementation for a brutal Staff Engineer review.")
	} else {
		fmt.Println("❌ DAY 2 FAILED! Check concurrency atomicity, burst cap, or refill math.")
	}
}
