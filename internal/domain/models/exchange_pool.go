package models

import (
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

type ExchangePool struct {
	endpoints []string
	current   uint32 // Using uint32 for atomic operations
	mu        sync.Mutex
}

func NewExchangePool(endpoints []string) *ExchangePool {
	return &ExchangePool{
		endpoints: endpoints,
	}
}

// In models/exchange_pool.go, enhance GetConnection:
func (p *ExchangePool) GetConnection() (net.Conn, error) {
	const maxAttempts = 3
	var lastErr error

	for attempt := 0; attempt < maxAttempts; attempt++ {
		p.mu.Lock()
		idx := int(atomic.LoadUint32(&p.current)) % len(p.endpoints)
		endpoint := p.endpoints[idx]
		atomic.AddUint32(&p.current, 1)
		p.mu.Unlock()

		conn, err := net.DialTimeout("tcp", endpoint, 3*time.Second)
		if err == nil {
			return conn, nil
		}

		lastErr = err
		time.Sleep(time.Duration(attempt+1) * time.Second) // Exponential backoff
	}

	return nil, fmt.Errorf("failed to connect after %d attempts: %v", maxAttempts, lastErr)
}
