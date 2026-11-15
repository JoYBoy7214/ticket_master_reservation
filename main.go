package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"
)

// MockRedis simulates atomic Redis operations in memory for demonstration.
// In production, this uses github.com/redis/go-redis/v9
type MockRedis struct {
	mu           sync.Mutex
	inventory    int64
	sequence     int64             // Monotonic counter for strict First-Come, First-Served (FCFS)
	idempotency  map[string]string // Key -> Status (e.g., "RESERVED", "CONFIRMED")
	reservations map[string]time.Time
	orderStatus  map[string]string // Tracks state: RESERVED, CONFIRMED, CANCELLED, EXPIRED
}

func NewMockRedis(initialStock int64) *MockRedis {
	return &MockRedis{
		inventory:    initialStock,
		idempotency:  make(map[string]string),
		reservations: make(map[string]time.Time),
		orderStatus:  make(map[string]string),
	}
}

// Decr simulates Redis atomic DECR
func (r *MockRedis) Decr(ctx context.Context, key string) (int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.inventory--
	return r.inventory, nil
}

// NextSequence generates a strictly increasing FCFS sequence number atomically (Redis INCR)
func (r *MockRedis) NextSequence() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sequence++
	return r.sequence
}

// Incr simulates Redis atomic INCR (used for rollbacks)
func (r *MockRedis) Incr(ctx context.Context, key string) (int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.inventory++
	return r.inventory, nil
}

// SetNX simulates Redis SET key value NX EX (Set if Not Exists with Expiry)
func (r *MockRedis) SetNX(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.idempotency[key]; exists {
		return false, nil // Duplicate request detected
	}

	r.idempotency[key] = "RESERVED"
	return true, nil
}

// PutHold records a temporary hold with a TTL timestamp
func (r *MockRedis) PutHold(orderID string, ttl time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reservations[orderID] = time.Now().Add(ttl)
	r.orderStatus[orderID] = "RESERVED"
}

// ExpireStaleReservations sweeps expired holds and restores inventory atomically.
// Uses explicit score-based inspection (simulating ZRANGEBYSCORE in Redis ZSET)
// instead of unreliable pub/sub keyspace notifications.
func (r *MockRedis) ExpireStaleReservations(ctx context.Context) []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	now := time.Now()
	var expired []string

	for orderID, expiry := range r.reservations {
		if now.After(expiry) && r.orderStatus[orderID] == "RESERVED" {
			r.orderStatus[orderID] = "EXPIRED"
			delete(r.reservations, orderID)
			r.inventory++
			expired = append(expired, orderID)
		}
	}
	return expired
}

// AtomicRollback returns inventory and marks order CANCELLED if currently held
func (r *MockRedis) AtomicRollback(ctx context.Context, orderID string, idempotencyKey string) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	status, exists := r.orderStatus[orderID]
	if !exists || status != "RESERVED" {
		return false, nil
	}

	// 1. Mark cancelled
	r.orderStatus[orderID] = "CANCELLED"
	delete(r.reservations, orderID)

	// 2. Return ticket back to pool
	r.inventory++

	// 3. Clear idempotency key on failure so the user can re-try checkout
	delete(r.idempotency, idempotencyKey)

	return true, nil
}

// ConfirmOrder marks ticket permanently purchased and locks idempotency.
// CRITICAL: We DO NOT delete the idempotency key here. We transition it to CONFIRMED
// so client retries after network hiccups receive an immediate 200 OK without re-billing.
func (r *MockRedis) ConfirmOrder(orderID string, idempotencyKey string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.orderStatus[orderID] == "RESERVED" {
		r.orderStatus[orderID] = "CONFIRMED"
		// Retain key permanently so duplicate network retries do NOT charge again
		r.idempotency[idempotencyKey] = "CONFIRMED"
		delete(r.reservations, orderID)
		return true
	}
	return false
}

// OrderState represents valid states in the PostgreSQL State Machine
type OrderState string

const (
	StateReserved   OrderState = "RESERVED"
	StateProcessing OrderState = "PAYMENT_PROCESSING"
	StatePaid       OrderState = "PAID"
	StateFailed     OrderState = "FAILED"
)

// OrderRecord represents a row in the PostgreSQL `orders` table
type OrderRecord struct {
	OrderID        string
	UserID         string
	SequenceNum    int64 // Strict FCFS receipt order
	State          OrderState
	RetryCount     int
	IdempotencyKey string
	UpdatedAt      time.Time
}

// MockPostgres simulates our durable relational database with a strict state machine
type MockPostgres struct {
	mu     sync.Mutex
	orders map[string]*OrderRecord
}

func NewMockPostgres() *MockPostgres {
	return &MockPostgres{
		orders: make(map[string]*OrderRecord),
	}
}

// UpsertOrder creates the initial durable state record when the worker picks up the event
func (db *MockPostgres) UpsertOrder(ord OrderRecord) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if _, exists := db.orders[ord.OrderID]; !exists {
		ord.UpdatedAt = time.Now()
		db.orders[ord.OrderID] = &ord
	}
}

// TransitionState enforces valid PostgreSQL state machine transitions
func (db *MockPostgres) TransitionState(orderID string, fromState, toState OrderState) error {
	db.mu.Lock()
	defer db.mu.Unlock()

	ord, exists := db.orders[orderID]
	if !exists {
		return fmt.Errorf("order %s not found in postgres", orderID)
	}
	if ord.State != fromState {
		return fmt.Errorf("invalid state transition for %s: expected %s, got %s", orderID, fromState, ord.State)
	}
	ord.State = toState
	ord.UpdatedAt = time.Now()
	return nil
}

// IncrementRetry tracks transient payment failures in Postgres
func (db *MockPostgres) IncrementRetry(orderID string) int {
	db.mu.Lock()
	defer db.mu.Unlock()
	if ord, exists := db.orders[orderID]; exists {
		ord.RetryCount++
		ord.State = StateReserved // Reset back to RESERVED so retry can re-acquire PROCESSING lock
		return ord.RetryCount
	}
	return 0
}

// PaymentEvent is the payload sent into our FIFO Message Queue
type PaymentEvent struct {
	OrderID        string
	UserID         string
	SequenceNum    int64
	IdempotencyKey string
	SimulateCard   string // "VALID", "DECLINED", or "STRIPE_OUTAGE"
}

// MockStripe simulates an external payment gateway that can experience 30s outages
type MockStripe struct {
	mu     sync.Mutex
	isDown bool
}

func (s *MockStripe) SetOutage(down bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.isDown = down
}

var (
	ErrStripeDown   = errors.New("503 Service Unavailable: Stripe API timeout")
	ErrCardDeclined = errors.New("402 Payment Required: Card declined")
)

func (s *MockStripe) Charge(userID, idempKey, cardBehavior string) error {
	s.mu.Lock()
	down := s.isDown
	s.mu.Unlock()

	if down {
		return ErrStripeDown
	}
	if cardBehavior == "DECLINED" {
		return ErrCardDeclined
	}
	return nil
}

// ReservationEngine handles the high-concurrency ticket claim logic
type ReservationEngine struct {
	redis      *MockRedis
	postgres   *MockPostgres
	stripe     *MockStripe
	orderQueue chan PaymentEvent // Ordered FIFO partition queue
	dlq        chan PaymentEvent // Dead Letter Queue for unrecoverable poison pills
}

func NewReservationEngine(redis *MockRedis, pg *MockPostgres, stripe *MockStripe) *ReservationEngine {
	return &ReservationEngine{
		redis:      redis,
		postgres:   pg,
		stripe:     stripe,
		orderQueue: make(chan PaymentEvent, 1000),
		dlq:        make(chan PaymentEvent, 100),
	}
}

var (
	ErrSoldOut          = errors.New("tickets are completely sold out")
	ErrDuplicateRequest = errors.New("duplicate request detected: charge already in progress")
)

// ClaimTicket processes the user's attempt to secure a ticket in strict FCFS order
func (e *ReservationEngine) ClaimTicket(ctx context.Context, userID, orderID, idempotencyKey, cardBehavior string) error {
	// 1. Idempotency Gate (Redis SETNX)
	acquired, err := e.redis.SetNX(ctx, idempotencyKey, 10*time.Minute)
	if err != nil {
		return fmt.Errorf("idempotency check failed: %w", err)
	}
	if !acquired {
		return ErrDuplicateRequest
	}

	// 2. Atomic Inventory Decrement (Redis DECR)
	remaining, err := e.redis.Decr(ctx, "inventory:VIP_TICKETS")
	if err != nil {
		return fmt.Errorf("redis decr failed: %w", err)
	}

	// 3. Oversell Detection
	if remaining < 0 {
		_, _ = e.redis.Incr(ctx, "inventory:VIP_TICKETS")
		return ErrSoldOut
	}

	// 4. Stamp strict FCFS Sequence Number & Register 10-minute hold window
	seq := e.redis.NextSequence()
	e.redis.PutHold(orderID, 10*time.Minute)

	// 5. Enqueue into ordered FIFO partition for asynchronous Postgres + Stripe processing
	e.orderQueue <- PaymentEvent{
		OrderID:        orderID,
		UserID:         userID,
		SequenceNum:    seq,
		IdempotencyKey: idempotencyKey,
		SimulateCard:   cardBehavior,
	}

	log.Printf("[FCFS #%d | RESERVED] Order %s for %s. Stock left: %d. Queued for payment.", seq, orderID, userID, remaining)
	return nil
}

// StartPaymentWorker processes the FIFO queue, enforces the Postgres State Machine,
// and survives Stripe outages via retry backoff without dropping orders.
func (e *ReservationEngine) StartPaymentWorker(ctx context.Context, wg *sync.WaitGroup) {
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			case event := <-e.orderQueue:
				// 1. Ensure durable record exists in PostgreSQL (State: RESERVED)
				e.postgres.UpsertOrder(OrderRecord{
					OrderID:        event.OrderID,
					UserID:         event.UserID,
					SequenceNum:    event.SequenceNum,
					State:          StateReserved,
					IdempotencyKey: event.IdempotencyKey,
				})

				// 2. Lock state in Postgres: RESERVED -> PAYMENT_PROCESSING
				if err := e.postgres.TransitionState(event.OrderID, StateReserved, StateProcessing); err != nil {
					log.Printf("[WORKER SKIP] %v", err)
					continue
				}

				// 3. Call Stripe API
				err := e.stripe.Charge(event.UserID, event.IdempotencyKey, event.SimulateCard)
				if err == nil {
					// SUCCESS: Transition Postgres PAYMENT_PROCESSING -> PAID
					_ = e.postgres.TransitionState(event.OrderID, StateProcessing, StatePaid)
					e.redis.ConfirmOrder(event.OrderID, event.IdempotencyKey)
					log.Printf("[FCFS #%d | PAID] Order %s committed to Postgres as PAID!", event.SequenceNum, event.OrderID)
					continue
				}

				// 4. Resilience Handling: Differentiate Transient Outage (503) vs Hard Decline (402)
				if errors.Is(err, ErrStripeDown) {
					retries := e.postgres.IncrementRetry(event.OrderID)
					if retries <= 3 {
						log.Printf("[STRIPE OUTAGE - RETRY %d/3] Order %s (%s) paused. Re-queueing without dropping order...", retries, event.OrderID, event.UserID)
						go func(ev PaymentEvent) {
							time.Sleep(80 * time.Millisecond) // Simulated exponential backoff
							e.orderQueue <- ev
						}(event)
					} else {
						log.Printf("[DLQ ALERT] Order %s exhausted retries during outage. Moving to DLQ!", event.OrderID)
						e.dlq <- event
					}
					continue
				}

				// 5. Hard Card Decline (402): Transition Postgres -> FAILED & return ticket to Redis pool
				_ = e.postgres.TransitionState(event.OrderID, StateProcessing, StateFailed)
				_ = e.ReleaseTicket(ctx, event.OrderID, event.IdempotencyKey, err.Error())
			}
		}
	}()
}

// ReleaseTicket handles payment rejection or cart abandonment rollbacks
func (e *ReservationEngine) ReleaseTicket(ctx context.Context, orderID, idempKey string, reason string) error {
	reverted, err := e.redis.AtomicRollback(ctx, orderID, idempKey)
	if err != nil {
		return err
	}
	if reverted {
		log.Printf("[RESTORED] Order %s rolled back (Reason: %s). Ticket returned to pool.", orderID, reason)
	}
	return nil
}

// StartExpirationSweeper periodically checks for abandoned reservations
func (e *ReservationEngine) StartExpirationSweeper(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				reclaimed := e.redis.ExpireStaleReservations(ctx)
				for _, ordID := range reclaimed {
					log.Printf("[AUTO-EXPIRED] Reservation %s timed out! Ticket restored to inventory.", ordID)
				}
			}
		}
	}()
}

func main() {
	// 5 VIP tickets available
	redisClient := NewMockRedis(5)
	pgClient := NewMockPostgres()
	stripeClient := &MockStripe{}

	engine := NewReservationEngine(redisClient, pgClient, stripeClient)
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup

	// Start background Sweeper and resilient Payment Worker
	engine.StartExpirationSweeper(ctx, 100*time.Millisecond)
	engine.StartPaymentWorker(ctx, &wg)

	fmt.Println("=== STEP 1: FLASH SALE BURST (STRICT FCFS & DUPLICATE PROTECTION) ===")
	// User 1 clicks twice (Panic double-click) -> Second click is blocked by SETNX!
	_ = engine.ClaimTicket(ctx, "user_1", "ord_001", "idemp_user1", "VALID")
	if err := engine.ClaimTicket(ctx, "user_1", "ord_001_dup", "idemp_user1", "VALID"); err != nil {
		log.Printf("[IDEMPOTENCY BLOCKED] user_1 second click rejected: %v", err)
	}

	// User 2 claims a ticket, but their card will be declined
	_ = engine.ClaimTicket(ctx, "user_2", "ord_002", "idemp_user2", "DECLINED")

	fmt.Println("\n=== STEP 2: STRIPE API GOES DOWN FOR 30 SECONDS! ===")
	stripeClient.SetOutage(true)

	// User 3 claims a ticket while Stripe is completely down!
	_ = engine.ClaimTicket(ctx, "user_3", "ord_003", "idemp_user3", "VALID")

	// Let the worker attempt to charge User 3 during the outage (triggers retry backoff)
	time.Sleep(120 * time.Millisecond)

	fmt.Println("\n=== STEP 3: STRIPE RECOVERS! ===")
	stripeClient.SetOutage(false)

	// Wait for User 3's backoff retry to succeed and User 2's decline rollback to complete
	time.Sleep(150 * time.Millisecond)

	// Shut down worker cleanly
	cancel()
	wg.Wait()

	fmt.Println("\n=== FINAL POSTGRESQL STATE MACHINE AUDIT ===")
	pgClient.mu.Lock()
	for _, ord := range pgClient.orders {
		fmt.Printf("Order: %s | FCFS Seq: #%d | User: %s | Final DB State: %-6s | Retries: %d\n",
			ord.OrderID, ord.SequenceNum, ord.UserID, ord.State, ord.RetryCount)
	}
	pgClient.mu.Unlock()

	redisClient.mu.Lock()
	fmt.Printf("\n=== FINAL REDIS AVAILABLE INVENTORY: %d ===\n", redisClient.inventory)
	redisClient.mu.Unlock()
}
