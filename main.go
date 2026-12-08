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
	DLQStreamKey = "{event:VIP_TICKETS}:orders:dlq"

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
// DAY 4 COMPLETED IMPLEMENTATION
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
// DAY 5 COMPLETED IMPLEMENTATION: REDIS STREAMS, CONSUMER GROUPS & THE PEL
// ============================================================================

func (s *ReservationService) InitPaymentConsumerGroup(ctx context.Context) error {
	err := s.rdb.XGroupCreateMkStream(ctx, StreamKey, PaymentGroup, "0").Err()
	if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		return err
	}
	return nil
}

var claimAndEnqueueLuaScript = redis.NewScript(`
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
	redis.call("XADD", stream_key, "*", "order_id", order_id, "seq", seq)

	return seq
`)

func (s *ReservationService) ClaimAndEnqueue(ctx context.Context, orderID, idempKey string, ttl time.Duration) (int64, error) {
	res, err := claimAndEnqueueLuaScript.Run(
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

func (s *ReservationService) RunPaymentWorker(
	ctx context.Context,
	consumerName string,
	processFn func(orderID string, seq int64) error,
) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		default:
		}

		streams, err := s.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    PaymentGroup,
			Consumer: consumerName,
			Streams:  []string{StreamKey, ">"},
			Count:    10,
			Block:    500 * time.Millisecond,
		}).Result()

		switch {
		case errors.Is(err, redis.Nil):
			continue
		case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
			return nil
		case err != nil:
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(200 * time.Millisecond):
				continue
			}
		}

		var wg sync.WaitGroup
		for _, stream := range streams {
			for _, msg := range stream.Messages {
				wg.Add(1)
				go func(m redis.XMessage) {
					defer wg.Done()
					s.handlePaymentMessage(m, processFn)
				}(msg)
			}
		}
		wg.Wait()
	}
}

func (s *ReservationService) handlePaymentMessage(
	msg redis.XMessage,
	processFn func(orderID string, seq int64) error,
) {
	ack := func() {
		ackCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := s.rdb.XAck(ackCtx, StreamKey, PaymentGroup, msg.ID).Err(); err != nil {
			log.Printf("Failed to XAck %s: %v", msg.ID, err)
		}
	}

	orderID, ok := msg.Values["order_id"].(string)
	if !ok || orderID == "" {
		return
	}
	seqStr, ok := msg.Values["seq"].(string)
	if !ok {
		return
	}
	seq, err := strconv.ParseInt(seqStr, 10, 64)
	if err != nil {
		return
	}

	if err := processFn(orderID, seq); err != nil {
		return
	}
	ack()
}

// ============================================================================
// DAY 6 INTERVIEW PROMPT: CRASH RECOVERY (XAUTOCLAIM) & DEAD LETTER QUEUES
// ============================================================================
// Business Scenario:
// On Day 5, `worker-1` crashed while processing an order and left it stranded
// in Redis's Pending Entries List (PEL). Meanwhile, another order has a
// corrupted payload or permanently failing card ("Poison Pill") that causes
// every worker that touches it to fail.
//
// Constraints & Edge Cases You Must Handle:
// 1. Rescue Stranded Orders: Any pending message idle for at least `minIdle`
//    must be atomically claimed by `consumerName` and re-processed via
//    `processFn(orderID, seq)`.
// 2. Poison Pill Protection (DLQ): Redis Streams has no built-in max-retry
//    limit. If a message's delivery count exceeds `maxRetries` (or if it is
//    unparseable), do NOT keep retrying it forever and do NOT silently drop it!
//    Publish the failed order details to `DLQStreamKey` AND acknowledge it out
//    of `PaymentGroup` so the main PEL drains to 0.
// 3. No Data Loss on DLQ Handoff: Think carefully about the order of
//    operations between publishing to `DLQStreamKey` and calling `XAck` on
//    `StreamKey`! What if the pod crashes between those two calls?
// 4. Accurate Accounting: Return `(recovered, dlqMoved, err)` for this single
//    sweep pass:
//    - `recovered`: number of stranded messages successfully processed & ACKed.
//    - `dlqMoved`:  number of poison pills moved to `DLQStreamKey` & ACKed.
// ============================================================================

// TODO 8: RecoverStuckPayments
// Perform one recovery pass over stuck PEL messages in `StreamKey` / `PaymentGroup`
// that have been idle for >= `minIdle`.
func (s *ReservationService) RecoverStuckPayments(
	ctx context.Context,
	consumerName string,
	minIdle time.Duration,
	maxRetries int64,
	processFn func(orderID string, seq int64) error,
) (recovered int64, dlqMoved int64, err error) {
	// YOUR CODE HERE

	start := "0-0"

	for {
		select {
		case <-ctx.Done():
			return 0, 0, nil
		default:
		}

		messages, nextStart, err := s.rdb.XAutoClaim(ctx, &redis.XAutoClaimArgs{
			Stream:   StreamKey,
			Group:    PaymentGroup,
			MinIdle:  minIdle,
			Consumer: consumerName,
			Count:    100,
			Start:    start,
		}).Result()

		if err != nil {
			return 0, 0, err
		}
		var wg sync.WaitGroup
		for _, msg := range messages {
			wg.Add(1)
			go func(msg redis.XMessage, recovered *int64, dlqMoved *int64) {
				defer wg.Done()
				actx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()

				//should have covered both(XPendingExt,XAdd) in a lua script

				pending, err := s.rdb.XPendingExt(actx, &redis.XPendingExtArgs{
					Stream: StreamKey,
					Group:  PaymentGroup,
					Start:  msg.ID,
					End:    msg.ID,
					Count:  1,
				}).Result()

				if err != nil {
					return
				}
				if len(pending) == 0 {
					return
				}
				deliveryCount := pending[0].RetryCount

				if deliveryCount >= maxRetries {
					_, err = s.rdb.XAdd(actx, &redis.XAddArgs{
						Stream:         DLQStreamKey,
						ID:             "*",
						MaxLen:         10000,
						Approx:         true,
						Values:         msg.Values,
						ProducerID:     "DeadLetterWorker",
						IdempotentAuto: true,
					}).Result()

					if err != nil {

					}

					if err := s.rdb.XAck(actx, StreamKey, PaymentGroup, msg.ID).Err(); err != nil {
						log.Printf("Failed to XAck %s: %v", msg.ID, err)
						return
					}

					atomic.AddInt64(dlqMoved, 1)
					return
				}

				orderID, ok := msg.Values["order_id"].(string)
				if !ok || orderID == "" {
					return
				}
				seqStr, ok := msg.Values["seq"].(string)
				if !ok {
					return
				}
				seq, err := strconv.ParseInt(seqStr, 10, 64)
				if err != nil {
					return
				}

				if err := processFn(orderID, seq); err != nil {
					return
				}

				if err := s.rdb.XAck(actx, StreamKey, PaymentGroup, msg.ID).Err(); err != nil {
					log.Printf("Failed to XAck %s: %v", msg.ID, err)
					return
				}
				atomic.AddInt64(recovered, 1)
			}(msg, &recovered, &dlqMoved)

		}
		wg.Wait()
		if nextStart == "0-0" {
			break
		} else {
			start = nextStart
		}
	}

	return recovered, dlqMoved, nil
}

// ============================================================================
// AUTOMATED DAY 6 CRASH RECOVERY & DLQ CHAOS TEST HARNESS (DO NOT MODIFY)
// ============================================================================
func main() {
	ctx := context.Background()
	fmt.Println("\n🚑 Starting Day 6 Crash Recovery (XAUTOCLAIM) & DLQ Chaos Test...")

	const (
		totalTickets = 10
		maxRetries   = 3
		minIdle      = 150 * time.Millisecond
	)

	svc, err := NewReservationService(ctx, totalTickets)
	if err != nil {
		log.Fatalf("Failed to init service: %v", err)
	}
	if err := svc.InitPaymentConsumerGroup(ctx); err != nil {
		log.Fatalf("InitPaymentConsumerGroup failed: %v", err)
	}

	// 1. Enqueue 10 winning orders into the stream
	for i := 1; i <= totalTickets; i++ {
		orderID := fmt.Sprintf("order_%d", i)
		idempKey := fmt.Sprintf("idemp_%d", i)
		if _, err := svc.ClaimAndEnqueue(ctx, orderID, idempKey, 30*time.Second); err != nil {
			log.Fatalf("ClaimAndEnqueue(%s) failed: %v", orderID, err)
		}
	}

	// 2. Run initial worker:
	//    - order_1: simulates transient crash (fails once, will succeed on rescue!)
	//    - order_2: simulates permanent Poison Pill (always fails -> must go to DLQ!)
	//    - order_3..10: healthy (processed & ACKed immediately)
	workerCtx, cancelWorker := context.WithCancel(ctx)
	var (
		mu             sync.Mutex
		processed      = make(map[string]int64)
		poisonAttempts int64
		workerDone     = make(chan struct{})
	)

	go func() {
		defer close(workerDone)
		_ = svc.RunPaymentWorker(workerCtx, "doomed-worker-1", func(orderID string, seq int64) error {
			if orderID == "order_1" {
				return errors.New("simulated pod OOM crash on order_1")
			}
			if orderID == "order_2" {
				atomic.AddInt64(&poisonAttempts, 1)
				return errors.New("permanent poison pill error on order_2")
			}
			mu.Lock()
			processed[orderID] = seq
			mu.Unlock()
			return nil
		})
	}()

	// Wait until the 8 healthy orders are processed and the 2 failed ones are in PEL
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		pending, _ := svc.rdb.XPending(ctx, StreamKey, PaymentGroup).Result()
		mu.Lock()
		healthyDone := len(processed) == totalTickets-2
		mu.Unlock()
		if healthyDone && pending != nil && pending.Count == 2 {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	cancelWorker()
	<-workerDone

	pendingBefore, _ := svc.rdb.XPending(ctx, StreamKey, PaymentGroup).Result()
	fmt.Printf("[STEP 1: INITIAL CRASH] Healthy ACKed: %d/8 | Stranded in PEL: %d (Expected: 2)\n",
		len(processed), pendingBefore.Count)

	// 3. Run periodic recovery sweeps as "rescue-worker-2"
	var totalRecovered, totalDLQ int64
	for pass := 1; pass <= 6; pass++ {
		time.Sleep(minIdle + 40*time.Millisecond)

		rec, dlq, err := svc.RecoverStuckPayments(ctx, "rescue-worker-2", minIdle, maxRetries, func(orderID string, seq int64) error {
			if orderID == "order_2" {
				atomic.AddInt64(&poisonAttempts, 1)
				return errors.New("permanent poison pill error on order_2")
			}
			mu.Lock()
			processed[orderID] = seq
			mu.Unlock()
			return nil
		})
		if err != nil {
			log.Fatalf("RecoverStuckPayments pass %d failed: %v", pass, err)
		}
		totalRecovered += rec
		totalDLQ += dlq

		pendingNow, _ := svc.rdb.XPending(ctx, StreamKey, PaymentGroup).Result()
		if pendingNow.Count == 0 {
			break
		}
	}

	pendingAfter, _ := svc.rdb.XPending(ctx, StreamKey, PaymentGroup).Result()
	dlqLen, _ := svc.rdb.XLen(ctx, DLQStreamKey).Result()

	fmt.Printf("[STEP 2: RECOVERY SWEEPS] Rescued: %d (Expected: 1) | Moved to DLQ: %d (Expected: 1)\n",
		totalRecovered, totalDLQ)
	fmt.Printf("[STEP 3: FINAL AUDIT] Healthy+Rescued: %d/9 | Final PEL: %d (Expected: 0) | DLQ XLen: %d (Expected: 1) | Poison Attempts: %d\n",
		len(processed), pendingAfter.Count, dlqLen, poisonAttempts)

	if len(processed) == totalTickets-1 &&
		totalRecovered == 1 &&
		totalDLQ == 1 &&
		pendingAfter.Count == 0 &&
		dlqLen == 1 {
		fmt.Println("✅ DAY 6 PASSED! Paste your implementation for a brutal Staff Engineer review.")
	} else {
		fmt.Println("❌ DAY 6 FAILED! Check XAUTOCLAIM, delivery count inspection, DLQ handoff, and XACK logic.")
	}
}
