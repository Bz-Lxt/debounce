package debounce

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"
)

var (
	ErrEmptyName    = errors.New("debounce: empty name")
	ErrInvalidDelay = errors.New("debounce: invalid delay")
)

var cst = time.FixedZone("CST", 8*3600)

type Clock interface {
	Now() time.Time
}

type realClock struct{}

func (realClock) Now() time.Time {
	return time.Now().In(cst)
}

type entry struct {
	timer *time.Timer
	fn    func()
	gen   uint64
}

type Hub struct {
	mu      sync.Mutex
	clock   Clock
	pending map[string]*entry
	nextGen uint64
}

func New() *Hub {
	return NewWithClock(realClock{})
}

func NewWithClock(clock Clock) *Hub {
	if clock == nil {
		clock = realClock{}
	}
	return &Hub{
		clock:   clock,
		pending: make(map[string]*entry),
	}
}

func (h *Hub) After(name string, delay time.Duration, fn func()) error {
	if name == "" {
		return ErrEmptyName
	}
	if delay <= 0 {
		return ErrInvalidDelay
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if cur, ok := h.pending[name]; ok {
		cur.timer.Stop()
	}
	h.nextGen++
	gen := h.nextGen
	e := &entry{fn: fn, gen: gen}
	e.timer = time.AfterFunc(delay, func() {
		h.fire(name, gen)
	})
	h.pending[name] = e
	return nil
}

func (h *Hub) fire(name string, gen uint64) {
	h.mu.Lock()
	e, ok := h.pending[name]
	if !ok || e.gen != gen {
		h.mu.Unlock()
		return
	}
	delete(h.pending, name)
	fn := e.fn
	h.mu.Unlock()
	if fn != nil {
		fn()
	}
}

func (h *Hub) Flush(name string) {
	h.mu.Lock()
	e, ok := h.pending[name]
	if !ok {
		h.mu.Unlock()
		return
	}
	e.timer.Stop()
	delete(h.pending, name)
	fn := e.fn
	h.mu.Unlock()
	if fn != nil {
		fn()
	}
}

func (h *Hub) Pending() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]string, 0, len(h.pending))
	for name := range h.pending {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

func (h *Hub) AfterContext(ctx context.Context, name string, delay time.Duration, fn func()) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return h.After(name, delay, fn)
}
