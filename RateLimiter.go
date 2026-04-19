package main

import (
	"sync"
	"time"
)

type RateLimiter struct {
	tokens chan struct{}
}

type LimitManager struct {
	mu       sync.Mutex
	limiters map[string]*UserLimiter
}

type UserLimiter struct {
	limiter  *RateLimiter
	lastSeen time.Time
}

func NewRateLimiter(rate int, burst int) *RateLimiter {
	r1 := &RateLimiter{
		tokens: make(chan struct{}, burst),
	}
	// burst tokens
	for i := 0; i <= burst; i++ {
		r1.tokens <- struct{}{}
	}
	go func() {
		ticker := time.NewTicker(time.Second / time.Duration(rate))
		defer ticker.Stop()
		for range ticker.C {
			select {
			case r1.tokens <- struct{}{}:
			default: // necessary for when the bucket is full to keep the loop running
			}
		}
	}()
	return r1
}

func (limiter *RateLimiter) Allow() bool {
	select {
	case <-limiter.tokens:
		return true
	default:
		return false
	}
}

func NewLimitManager() *LimitManager {
	return &LimitManager{
		limiters: make(map[string]*UserLimiter),
	}
}

func (manager *LimitManager) GetRateLimiter(userId string) *RateLimiter {
	manager.mu.Lock()
	defer manager.mu.Unlock()
	rateLimiter, exists := manager.limiters[userId]
	if !exists {
		rateLimiter = &UserLimiter{
			limiter:  NewRateLimiter(5, 10),
			lastSeen: time.Now(),
		}
		manager.limiters[userId] = rateLimiter
	}
	rateLimiter.lastSeen = time.Now()
	return rateLimiter.limiter
}
