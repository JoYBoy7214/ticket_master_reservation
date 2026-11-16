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

type ReservationService struct {
	mu  sync.Mutex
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
	// YOUR CODE HERE:
	// 1. Initialize rdb := redis.NewClient(&redis.Options{ ... })
	// 2. Call rdb.FlushDB(ctx).Err() to start with a clean slate for testing
	// 3. Seed the initial inventory key ("inventory:VIP_TICKETS") with initialStock using rdb.Set(...)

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
	rdb.Set(ctx, InventoryKey, initialStock, 0).Err()
	if err != nil {
		return nil, errors.New("Error in creating key value pair")
	}
	return &ReservationService{
		rdb: rdb,
	}, nil
	//return nil, errors.New("TODO 1 not implemented yet")
}

// TODO 2: Implement ClaimTicketNaive (To prove why GET + DECR fails under concurrency!)
// Requirements:
// 1. Read current stock using rdb.Get(ctx, InventoryKey).Int64()
// 2. If stock <= 0, return ErrSoldOut
// 3. Sleep for 2 milliseconds (time.Sleep(2 * time.Millisecond)) to simulate network jitter
// 4. Decrement stock using rdb.Decr(ctx, InventoryKey).Result()
// 5. Return nil
func (s *ReservationService) ClaimTicketNaive(ctx context.Context, userID, idempKey string) error {
	// YOUR CODE HERE
	stock, err := s.rdb.Get(ctx, InventoryKey).Int64()
	if err != nil {
		return errors.New("Error in getting the stock count")
	}
	if stock < 0 {
		return ErrSoldOut
	}
	time.Sleep(2 * time.Millisecond)
	fmt.Printf("Inventory count: %d", stock)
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
	// YOUR CODE HERE
	is_exist, err := s.rdb.SetNX(ctx, "idemp:"+idempKey, "RESERVED", 24*time.Hour).Result()
	if err != nil {
		return errors.New("Redis error: checking if a key exists or not")
	}
	if !is_exist {
		return ErrDuplicateRequest
	}
	count, err := s.rdb.Decr(ctx, InventoryKey).Result() //no locks need this is atomic so even when two gorountines try to execute the same line only one win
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
// AUTOMATED DAY 1 CHAOS & CONCURRENCY TEST HARNESS (DO NOT MODIFY)
// ============================================================================
func main() {
	ctx := context.Background()

	const (
		totalTickets   = 50
		concurrentFans = 1000
	)

	fmt.Println("🚀 Starting Day 1 Redis Concurrency & Idempotency Harness...")

	// --- TEST 1: THE NAIVE RACE CONDITION ---
	svc, err := NewReservationService(ctx, totalTickets)
	if err != nil {
		log.Fatalf("❌ Setup Failed: %v", err)
	}

	var naiveSold int64
	var wg sync.WaitGroup
	for i := 0; i < concurrentFans; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			user := fmt.Sprintf("user_%d", id)
			idemp := fmt.Sprintf("idemp_%d", id)
			if err := svc.ClaimTicketNaive(ctx, user, idemp); err == nil {
				atomic.AddInt64(&naiveSold, 1)
			}
		}(i)
	}
	wg.Wait()

	finalNaiveStock, _ := svc.rdb.Get(ctx, InventoryKey).Int64()
	fmt.Printf("\n[TEST 1: NAIVE GET+DECR] Target Stock: %d | Fans: %d\n", totalTickets, concurrentFans)
	fmt.Printf("👉 Tickets Sold: %d | Final Redis Inventory Counter: %d (Oversold by %d!)\n",
		naiveSold, finalNaiveStock, naiveSold-totalTickets)

	// --- TEST 2: YOUR ATOMIC REDIS IMPLEMENTATION ---
	svc, err = NewReservationService(ctx, totalTickets)
	if err != nil {
		log.Fatalf("❌ Setup Failed: %v", err)
	}

	// 2A: Test Double-Click Idempotency first (1 user clicking 10 times concurrently with SAME idempKey)
	var dupSuccesses int64
	var dupRejections int64
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := svc.ClaimTicketAtomic(ctx, "taylor_fan_1", "same_idemp_key_001")
			if err == nil {
				atomic.AddInt64(&dupSuccesses, 1)
			} else if errors.Is(err, ErrDuplicateRequest) {
				atomic.AddInt64(&dupRejections, 1)
			}
		}()
	}
	wg.Wait()

	fmt.Printf("\n[TEST 2A: PANIC DOUBLE-CLICK (10 concurrent clicks, 1 key)]\n")
	fmt.Printf("👉 Successes: %d (Expected: 1) | Duplicate Rejections: %d (Expected: 9)\n", dupSuccesses, dupRejections)

	// 2B: Reset and run 1,000 concurrent fans fighting for 50 tickets!
	svc, _ = NewReservationService(ctx, totalTickets)
	var atomicSold int64
	var soldOutCount int64

	start := time.Now()
	for i := 0; i < concurrentFans; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			user := fmt.Sprintf("user_%d", id)
			idemp := fmt.Sprintf("idemp_%d", id)
			err := svc.ClaimTicketAtomic(ctx, user, idemp)
			if err == nil {
				atomic.AddInt64(&atomicSold, 1)
			} else if errors.Is(err, ErrSoldOut) {
				atomic.AddInt64(&soldOutCount, 1)
			} else {
				log.Printf("Unexpected error: %v", err)
			}
		}(i)
	}
	wg.Wait()
	elapsed := time.Since(start)

	finalAtomicStock, _ := svc.rdb.Get(ctx, InventoryKey).Int64()
	fmt.Printf("\n[TEST 2B: ATOMIC 1,000-GOROUTINE STAMPEDE] Completed in %v\n", elapsed)
	fmt.Printf("👉 Tickets Sold: %d (Expected: %d)\n", atomicSold, totalTickets)
	fmt.Printf("👉 Sold Out Rejections: %d (Expected: %d)\n", soldOutCount, concurrentFans-totalTickets)
	fmt.Printf("👉 Final Redis Inventory Key Value: %d (Expected: 0)\n", finalAtomicStock)

	if dupSuccesses == 1 && dupRejections == 9 && atomicSold == totalTickets && finalAtomicStock == 0 {
		fmt.Println("\n✅ DAY 1 PASSED! Paste your code in the chat for your brutal Staff Engineer review!")
	} else {
		fmt.Println("\n❌ DAY 1 FAILED! Check your compensating rollback logic when DECR < 0.")
	}
}
