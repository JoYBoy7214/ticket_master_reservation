package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strconv"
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
	StreamKey    = "{event:VIP_TICKETS}:orders:stream"

	PaymentGroup        = "payment_workers"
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
// func (s *ReservationService) ClaimMultiRoundTrip(ctx context.Context, orderID, idempKey string, ttl time.Duration) (int64, error) {
// 	// YOUR CODE HERE
// 	return 0, errors.New("TODO 6A not implemented yet")
// }

// TODO 6B: ClaimSingleFlight
// Collapse the entire hot path (idempotency + inventory + FCFS sequence + hold)
// into ONE atomic Redis Lua script (`EVALSHA`).
// Return the assigned FCFS sequence number (1-indexed) or a proper sentinel error
// (`ErrDuplicateRequest` or `ErrSoldOut`).
// func (s *ReservationService) ClaimSingleFlight(ctx context.Context, orderID, idempKey string, ttl time.Duration) (int64, error) {
// 	// YOUR CODE HERE
// 	return 0, errors.New("TODO 6B not implemented yet")
// }

// TODO 6C: ConfirmReservationIdempotent
// Fix the Day 3 double-webhook bug & permanent idempKey RAM leak!
// - Valid active hold -> confirm it, remove from ZSET, set 24h TTL on idempKey.
// - Already confirmed order (Stripe webhook retry) -> return nil (idempotent!).
// - Missing or expired hold -> return an error.
// func (s *ReservationService) ConfirmReservationIdempotent(ctx context.Context, orderID, idempKey string) error {
// 	// YOUR CODE HERE
// 	return errors.New("TODO 6C not implemented yet")
// }

// ============================================================================
// AUTOMATED DAY 4 BENCHMARK & CHAOS TEST HARNESS (DO NOT MODIFY)
// ============================================================================
// DAY 4 COMPLETED IMPLEMENTATION (10/10 REFERENCE FOR DAY 5)
// ============================================================================

var singleFlightLuaScript = redis.NewScript(`
	local hold_key      = KEYS[1]
	local inventory_key = KEYS[2]
	local idemp_key     = KEYS[3]
	local zset_key      = KEYS[4]
	local seq_key       = KEYS[5]

	local order_id  = ARGV[1]
	local to_status = ARGV[2]
	local ttl_ms    = tonumber(ARGV[3])

	if redis.call("GET", idemp_key) then
		return -1 -- Duplicate request
	end

	local inventory = tonumber(redis.call("GET", inventory_key))
	if not inventory or inventory <= 0 then
		return -2 -- Sold out
	end
	redis.call("DECR", inventory_key)

	local t = redis.call("TIME")
	local now_ms = (tonumber(t[1]) * 1000) + math.floor(tonumber(t[2]) / 1000)
	local expire_at = now_ms + ttl_ms

	redis.call("SET", idemp_key, "RESERVED", "PXAT", expire_at)
	redis.call("ZADD", zset_key, expire_at, order_id)
	redis.call("HSET", hold_key, order_id, to_status)

	return redis.call("INCR", seq_key)
`)

func (s *ReservationService) ClaimSingleFlight(ctx context.Context, orderID, idempKey string, ttl time.Duration) (int64, error) {
	res, err := singleFlightLuaScript.Run(
		ctx,
		s.rdb,
		[]string{HoldsKey, InventoryKey, "{event:VIP_TICKETS}:idemp:" + idempKey, ZSetKey, SequenceKey},
		orderID,
		"HOLD",
		ttl.Milliseconds(),
	).Int64()
	if err != nil {
		return 0, err
	}
	switch res {
	case -1:
		return 0, ErrDuplicateRequest
	case -2:
		return 0, ErrSoldOut
	default:
		return res, nil
	}
}

var confirmIdempotentLuaScript = redis.NewScript(`
	local hold_key  = KEYS[1]
	local idemp_key = KEYS[2]
	local zset_key  = KEYS[3]
	local order_id  = ARGV[1]

	local current_status = redis.call("HGET", hold_key, order_id)
	if not current_status then
		return 0 -- Missing / already swept
	end
	if current_status == "CONFIRMED" then
		return 1 -- Idempotent Stripe retry
	end

	local expire_at = redis.call("ZSCORE", zset_key, order_id)
	local t = redis.call("TIME")
	local now_ms = (tonumber(t[1]) * 1000) + math.floor(tonumber(t[2]) / 1000)

	if not expire_at or tonumber(expire_at) <= now_ms then
		return 0 -- Expired before sweeper ran
	end

	redis.call("SET", idemp_key, "CONFIRMED", "EX", 86400)
	redis.call("ZREM", zset_key, order_id)
	redis.call("HSET", hold_key, order_id, "CONFIRMED")
	return 1
`)

func (s *ReservationService) ConfirmReservationIdempotent(ctx context.Context, orderID, idempKey string) error {
	ok, err := confirmIdempotentLuaScript.Run(
		ctx,
		s.rdb,
		[]string{HoldsKey, "{event:VIP_TICKETS}:idemp:" + idempKey, ZSetKey},
		orderID,
	).Int64()
	if err != nil {
		return err
	}
	if ok == 0 {
		return errors.New("late payment: hold expired or missing")
	}
	return nil
}

// ============================================================================
// DAY 5 INTERVIEW PROMPT: REAL REDIS STREAMS, CONSUMER GROUPS & THE PEL
// ============================================================================
// Business Scenario:
// Now that our hot-path reservation is atomic, we need to asynchronously hand
// off every winning reservation to a fleet of background payment workers
// (calling Stripe) without introducing a dual-write bug!
//
// Constraints & Edge Cases You Must Handle:
// 1. Zero Dual-Write Gap: Claiming a ticket and publishing the payment event to
//    `StreamKey` must happen atomically. If a request is sold out or duplicate,
//    NOTHING may be written to the stream.
// 2. Idempotent Startup: Multiple Go pods will boot simultaneously and attempt
//    to initialize the `PaymentGroup` consumer group on `StreamKey` (even if
//    the stream doesn't exist yet). Calling `InitPaymentConsumerGroup` twice
//    must NOT fail.
// 3. Load-Balanced Delivery: 3 concurrent workers in `PaymentGroup` will pull
//    from `StreamKey`. Each winning order must be delivered to ONE worker.
// 4. Crash-Safe Acknowledgment (PEL): Each worker invokes `processFn(orderID, seq)`.
//    - If `processFn` returns nil, acknowledge the message so it leaves the PEL.
//    - If `processFn` returns an error (simulating a Stripe timeout or pod crash),
//      do NOT acknowledge it—the message must remain safely in Redis's Pending
//      Entries List (PEL) for recovery on Day 6!
// 5. Graceful Shutdown: `RunPaymentWorker` must exit cleanly when `ctx` is
//    canceled without hanging forever on a blocking Redis read.
// ============================================================================

// TODO 7A: InitPaymentConsumerGroup
// Ensure `StreamKey` and `PaymentGroup` exist and are ready to consume from
// the beginning of the stream. Must be safe to call multiple times.
func (s *ReservationService) InitPaymentConsumerGroup(ctx context.Context) error {
	// YOUR CODE HERE
	err := s.rdb.XGroupCreateMkStream(ctx, StreamKey, PaymentGroup, "0").Err()
	if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		// BUSYGROUP just means the group already exists—safe to ignore on restart
		return err
	}
	return nil
}

// TODO 7B: ClaimAndEnqueue
// Atomically claim a ticket (same guarantees as ClaimSingleFlight) AND append
// the order event (`order_id`, `seq`) to `StreamKey` in ONE Redis round-trip.
// Return the 1-indexed FCFS sequence number or sentinel error.

var confirmAndEnqueLuaScript = redis.NewScript(`
	local hold_key      = KEYS[1]
	local inventory_key = KEYS[2]
	local idemp_key     = KEYS[3]
	local zset_key      = KEYS[4]
	local seq_key       = KEYS[5]
	local stream_key    = KEYS[6]

	local order_id  = ARGV[1]
	local to_status = ARGV[2]
	local ttl_ms    = tonumber(ARGV[3])

	if redis.call("GET", idemp_key) then
		return -1 -- Duplicate request
	end

	local inventory = tonumber(redis.call("GET", inventory_key))
	if not inventory or inventory <= 0 then
		return -2 -- Sold out
	end
	redis.call("DECR", inventory_key)

	local t = redis.call("TIME")
	local now_ms = (tonumber(t[1]) * 1000) + math.floor(tonumber(t[2]) / 1000)
	local expire_at = now_ms + ttl_ms

	redis.call("SET", idemp_key, "RESERVED", "PXAT", expire_at)
	redis.call("ZADD", zset_key, expire_at, order_id)
	redis.call("HSET", hold_key, order_id, to_status)

	local seq = redis.call("INCR", seq_key)

	redis.call("XADD",stream_key,"MAXLEN", "~", "1000", "*","order_id",order_id,"seq",seq)	--keeping maxlen 1000 since the current background sweeper is not taking care of stream_key for now

	return seq
`)

func (s *ReservationService) ClaimAndEnqueue(ctx context.Context, orderID, idempKey string, ttl time.Duration) (int64, error) {
	// YOUR CODE HERE
	res, err := confirmAndEnqueLuaScript.Run(
		ctx,
		s.rdb,
		[]string{HoldsKey, InventoryKey, "{event:VIP_TICKETS}:idemp:" + idempKey, ZSetKey, SequenceKey, StreamKey},
		orderID,
		"HOLD",
		ttl.Milliseconds(),
	).Int64()
	if err != nil {
		return 0, err
	}
	switch res {
	case -1:
		return 0, ErrDuplicateRequest
	case -2:
		return 0, ErrSoldOut
	default:
		return res, nil
	}
}

// TODO 7C: RunPaymentWorker
// Continuously read new messages from `StreamKey` as `consumerName` inside
// `PaymentGroup`, invoke `processFn(orderID, seq)`, and acknowledge ONLY on
// success. Exit cleanly (return nil) when `ctx` is canceled.
func (s *ReservationService) RunPaymentWorker(
	ctx context.Context,
	consumerName string,
	processFn func(orderID string, seq int64) error,
) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		streams, err := s.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    PaymentGroup,
			Consumer: consumerName,
			Streams:  []string{StreamKey, ">"},
			Count:    10,
			Block:    5 * time.Second,
		}).Result()

		switch {
		case errors.Is(err, redis.Nil):
			continue

		case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
			return err

		case err != nil:
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(1 * time.Second):
				continue
			}
		}

		var wg sync.WaitGroup

		for _, stream := range streams {
			for _, msg := range stream.Messages {
				wg.Add(1)
				go func(m redis.XMessage) {
					defer wg.Done()
					s.handlePaymentMessage(ctx, m, processFn)
				}(msg)
			}
		}

		// Wait for the current batch to finish before pulling the next one
		// (also ensures graceful shutdown waits for in-flight goroutines)
		wg.Wait()
	}
}

func (s *ReservationService) handlePaymentMessage(
	ctx context.Context,
	msg redis.XMessage,
	processFn func(orderID string, seq int64) error,
) {
	ack := func() {
		// Use a fresh short-lived context so a successfully processed message
		// is still acknowledged even if the parent ctx was just canceled.
		ackCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		if err := s.rdb.XAck(ackCtx, StreamKey, PaymentGroup, msg.ID).Err(); err != nil {
			log.Printf("Failed to XAck %s: %v", msg.ID, err)
		}
	}

	orderID, ok := msg.Values["order_id"].(string)
	if !ok || orderID == "" {
		log.Printf("Invalid or missing order_id in msg %s (acking to drop poison pill)", msg.ID)
		ack()
		return
	}

	seqStr, ok := msg.Values["seq"].(string)
	if !ok {
		log.Printf("Invalid or missing seq in msg %s (acking to drop poison pill)", msg.ID)
		ack()
		return
	}

	seq, err := strconv.ParseInt(seqStr, 10, 64)
	if err != nil {
		log.Printf("Failed to parse seq %q in msg %s: %v (acking to drop poison pill)", seqStr, msg.ID, err)
		ack()
		return
	}

	if err := processFn(orderID, seq); err != nil {
		log.Printf("Failed to process order %s (msg %s): %v (leaving unacked)", orderID, msg.ID, err)
		return
	}

	ack()
}

// ============================================================================
// AUTOMATED DAY 5 REDIS STREAMS & PEL TEST HARNESS (DO NOT MODIFY)
// ============================================================================
func main() {
	ctx := context.Background()
	fmt.Println("\n🌊 Starting Day 5 Redis Streams, Consumer Group & PEL Test...")

	const (
		totalTickets = 50
		totalFans    = 200
	)

	svc, err := NewReservationService(ctx, totalTickets)
	if err != nil {
		log.Fatalf("Failed to init service: %v", err)
	}

	// 1. Idempotent Consumer Group Initialization (called twice on purpose!)
	if err := svc.InitPaymentConsumerGroup(ctx); err != nil {
		log.Fatalf("InitPaymentConsumerGroup (1st call) failed: %v", err)
	}
	if err := svc.InitPaymentConsumerGroup(ctx); err != nil {
		log.Fatalf("InitPaymentConsumerGroup (2nd call - must be idempotent!) failed: %v", err)
	}
	fmt.Println("[STEP 1: CONSUMER GROUP] Initialized idempotently (2/2 calls succeeded).")

	// 2. Concurrent Stampede -> Atomic Claim + Stream Enqueue
	var wg sync.WaitGroup
	var soldCount, soldOutCount, unexpected int64
	for i := 1; i <= totalFans; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			orderID := fmt.Sprintf("order_%d", id)
			idempKey := fmt.Sprintf("idemp_%d", id)
			if _, err := svc.ClaimAndEnqueue(ctx, orderID, idempKey, 10*time.Second); err == nil {
				atomic.AddInt64(&soldCount, 1)
			} else if errors.Is(err, ErrSoldOut) {
				atomic.AddInt64(&soldOutCount, 1)
			} else {
				atomic.AddInt64(&unexpected, 1)
				log.Printf("Unexpected error: %v", err)
			}
		}(i)
	}
	wg.Wait()

	streamLen, _ := svc.rdb.XLen(ctx, StreamKey).Result()
	fmt.Printf("[STEP 2: ATOMIC CLAIM+ENQUEUE] Sold: %d/%d | SoldOut: %d | Stream XLen: %d (Expected: %d)\n",
		soldCount, totalTickets, soldOutCount, streamLen, totalTickets)

	// 3. Spin up 3 concurrent payment workers; intentionally fail 1st message to test PEL!
	workerCtx, cancelWorkers := context.WithCancel(ctx)
	var (
		workerWg       sync.WaitGroup
		mu             sync.Mutex
		processed      = make(map[string]int64)
		crashedOnce    int32
		crashedOrderID string
		workerCounts   = make(map[string]int)
	)

	for w := 1; w <= 3; w++ {
		workerName := fmt.Sprintf("worker-%d", w)
		workerWg.Add(1)
		go func(name string) {
			defer workerWg.Done()
			err := svc.RunPaymentWorker(workerCtx, name, func(orderID string, seq int64) error {
				// Simulate a single worker crash / Stripe failure on the very first message
				if atomic.CompareAndSwapInt32(&crashedOnce, 0, 1) {
					mu.Lock()
					crashedOrderID = orderID
					mu.Unlock()
					return errors.New("simulated Stripe timeout / worker crash")
				}
				time.Sleep(5 * time.Millisecond) // Simulate payment processing
				mu.Lock()
				processed[orderID] = seq
				workerCounts[name]++
				mu.Unlock()
				return nil
			})
			if err != nil {
				log.Printf("Worker %s exited with error: %v", name, err)
			}
		}(workerName)
	}

	// Wait up to 5 seconds for the 49 healthy messages to finish processing
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		done := len(processed) == totalTickets-1
		mu.Unlock()
		if done {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	cancelWorkers()
	workerWg.Wait()

	// 4. Audit Redis PEL (Pending Entries List)
	pending, err := svc.rdb.XPending(ctx, StreamKey, PaymentGroup).Result()
	if err != nil {
		log.Fatalf("XPending check failed: %v", err)
	}

	fmt.Printf("[STEP 3: 3 CONCURRENT WORKERS] Processed & ACKed: %d/%d | Distribution: %v\n",
		len(processed), totalTickets-1, workerCounts)
	fmt.Printf("[STEP 4: CRASH-SAFE PEL] Un-ACKed Order: %s | Redis XPENDING Count: %d (Expected: 1)\n",
		crashedOrderID, pending.Count)

	if soldCount == totalTickets &&
		unexpected == 0 &&
		streamLen == totalTickets &&
		len(processed) == totalTickets-1 &&
		pending.Count == 1 {
		fmt.Println("✅ DAY 5 PASSED! Paste your implementation for a brutal Staff Engineer review.")
	} else {
		fmt.Println("❌ DAY 5 FAILED! Check stream atomicity, consumer group setup, XACK logic, or graceful shutdown.")
	}
}
