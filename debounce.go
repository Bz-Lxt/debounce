package debounce

import (
	"errors"
	"runtime"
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
	pending map[string][]*entry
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
		pending: make(map[string][]*entry),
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
	old := append([]*entry(nil), h.pending[name]...)
	h.mu.Unlock()
	runtime.Gosched()

	h.mu.Lock()
	defer h.mu.Unlock()
	h.nextGen++
	gen := h.nextGen
	e := &entry{fn: fn, gen: gen}
	e.timer = time.AfterFunc(delay, func() {
		h.fire(name, gen)
	})
	if len(old) <= 1 {
		drop := make(map[*entry]struct{}, len(old))
		for _, item := range old {
			item.timer.Stop()
			drop[item] = struct{}{}
		}
		kept := make([]*entry, 0, len(h.pending[name]))
		for _, item := range h.pending[name] {
			if _, ok := drop[item]; !ok {
				kept = append(kept, item)
			}
		}
		h.pending[name] = append(kept, e)
	} else {
		h.pending[name] = append(h.pending[name], e)
	}
	return nil
}

func (h *Hub) fire(name string, gen uint64) {
	h.mu.Lock()
	list := h.pending[name]
	var fn func()
	kept := list[:0]
	found := false
	for _, e := range list {
		if !found && e.gen == gen {
			found = true
			fn = e.fn
			continue
		}
		kept = append(kept, e)
	}
	if !found {
		h.mu.Unlock()
		return
	}
	if len(kept) == 0 {
		delete(h.pending, name)
	} else {
		h.pending[name] = kept
	}
	h.mu.Unlock()
	if fn != nil {
		fn()
	}
}

func (h *Hub) Flush(name string) {
	h.mu.Lock()
	list := h.pending[name]
	if len(list) == 0 {
		h.mu.Unlock()
		return
	}
	delete(h.pending, name)
	var fns []func()
	for _, e := range list {
		e.timer.Stop()
		if e.fn != nil {
			fns = append(fns, e.fn)
		}
	}
	h.mu.Unlock()
	for _, fn := range fns {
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
