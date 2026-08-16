package debounce

import (
	"errors"
	"sync"
	"testing"
	"time"
)

func TestAfterResetsSameName(t *testing.T) {
	h := New()
	var mu sync.Mutex
	var got []int
	if err := h.After("a", 40*time.Millisecond, func() {
		mu.Lock()
		got = append(got, 1)
		mu.Unlock()
	}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(10 * time.Millisecond)
	if err := h.After("a", 40*time.Millisecond, func() {
		mu.Lock()
		got = append(got, 2)
		mu.Unlock()
	}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(got)
		mu.Unlock()
		if n >= 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(20 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 1 || got[0] != 2 {
		t.Fatalf("want only second fn, got %v", got)
	}
}

func TestFlushRunsAndClears(t *testing.T) {
	h := New()
	ran := false
	if err := h.After("save", time.Hour, func() { ran = true }); err != nil {
		t.Fatal(err)
	}
	if p := h.Pending(); len(p) != 1 || p[0] != "save" {
		t.Fatalf("pending want [save], got %v", p)
	}
	h.Flush("save")
	if !ran {
		t.Fatal("flush should run pending fn")
	}
	if p := h.Pending(); len(p) != 0 {
		t.Fatalf("pending should be empty, got %v", p)
	}
	h.Flush("save")
}

func TestEmptyName(t *testing.T) {
	h := New()
	err := h.After("", 20*time.Millisecond, func() {})
	if !errors.Is(err, ErrEmptyName) {
		t.Fatalf("want ErrEmptyName, got %v", err)
	}
}

func TestInvalidDelay(t *testing.T) {
	h := New()
	err := h.After("a", 0, func() {})
	if !errors.Is(err, ErrInvalidDelay) {
		t.Fatalf("want ErrInvalidDelay, got %v", err)
	}
	err = h.After("a", -time.Millisecond, func() {})
	if !errors.Is(err, ErrInvalidDelay) {
		t.Fatalf("want ErrInvalidDelay, got %v", err)
	}
}

func TestPendingCopyAndOrder(t *testing.T) {
	h := New()
	if err := h.After("b", time.Hour, func() {}); err != nil {
		t.Fatal(err)
	}
	if err := h.After("a", time.Hour, func() {}); err != nil {
		t.Fatal(err)
	}
	got := h.Pending()
	if len(got) != 2 || got[0] != "a" || got[1] != "b" {
		t.Fatalf("want [a b], got %v", got)
	}
	got[0] = "z"
	again := h.Pending()
	if len(again) != 2 || again[0] != "a" || again[1] != "b" {
		t.Fatalf("copy mutated internal, got %v", again)
	}
	h.Flush("a")
	h.Flush("b")
}

func TestFlushAfterResetRunsLatest(t *testing.T) {
	h := New()
	var mu sync.Mutex
	var got []int
	if err := h.After("a", 40*time.Millisecond, func() {
		mu.Lock()
		got = append(got, 1)
		mu.Unlock()
	}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(10 * time.Millisecond)
	if err := h.After("a", 40*time.Millisecond, func() {
		mu.Lock()
		got = append(got, 2)
		mu.Unlock()
	}); err != nil {
		t.Fatal(err)
	}
	h.Flush("a")
	time.Sleep(60 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 1 || got[0] != 2 {
		t.Fatalf("want only second fn after flush, got %v", got)
	}
}

func TestConcurrentAfterFlush(t *testing.T) {
	h := New()
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = h.After("x", 30*time.Millisecond, func() {})
			_ = h.Pending()
		}()
	}
	wg.Wait()
	h.Flush("x")
	if p := h.Pending(); len(p) != 0 {
		t.Fatalf("want empty pending, got %v", p)
	}
}
