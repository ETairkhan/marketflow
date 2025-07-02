package models

import (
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

func (p *ExchangePool) GetConnection() (net.Conn, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	// Safe type conversion for the modulo operation
	idx := int(atomic.LoadUint32(&p.current)) % len(p.endpoints)
	endpoint := p.endpoints[idx]

	// Increment for next call
	atomic.AddUint32(&p.current, 1)

	return net.DialTimeout("tcp", endpoint, 3*time.Second)
}
