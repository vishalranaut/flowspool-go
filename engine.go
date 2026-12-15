package engine

import (
	"fmt"
	"sync"
)

type cursor struct{ ack, sent int }
type Broker struct {
	mu                            sync.Mutex
	size, cap, credit, base, tail int
	data                          [][]string
	subs                          map[string]*cursor
}

func New(size, cap, credit int, ids ...string) *Broker {
	if size < 1 || cap < 1 || credit < 1 || len(ids) == 0 {
		panic("bad configuration")
	}
	b := &Broker{size: size, cap: cap, credit: credit, subs: map[string]*cursor{}}
	for _, id := range ids {
		if b.subs[id] != nil {
			panic("duplicate")
		}
		b.subs[id] = &cursor{}
	}
	return b
}
func (b *Broker) Append(value string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.tail%b.size == 0 {
		if len(b.data) >= b.cap {
			return false
		}
		b.data = append(b.data, []string{})
	}
	last := len(b.data) - 1
	b.data[last] = append(b.data[last], value)
	b.tail++
	return true
}
func (b *Broker) Read(id string) (int, []string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	c := b.subs[id]
	if c == nil {
		return -1, nil
	}
	start := c.sent
	var v []string
	for c.sent < b.tail && c.sent-c.ack < b.credit {
		n := c.sent - b.base
		v = append(v, b.data[n/b.size][n%b.size])
		c.sent++
	}
	return start, v
}
func (b *Broker) Reconnect(id string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if c := b.subs[id]; c != nil {
		c.sent = c.ack
	}
}
func (b *Broker) Ack(id string, end int) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	c := b.subs[id]
	if c == nil || end < c.ack || end > c.sent {
		return fmt.Errorf("invalid acknowledgement")
	}
	c.ack = end
	low := b.tail
	for _, v := range b.subs {
		low = min(low, v.ack)
	}
	for low-b.base >= b.size {
		b.data[0] = nil
		b.data = b.data[1:]
		b.base += b.size
	}
	return nil
}
