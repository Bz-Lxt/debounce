package debounce_test

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Bz-Lxt/debounce"
)

func TestFlushSameNameRunsOnce(t *testing.T) {
	h := debounce.New()
	var n int32
	const workers = 200
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			<-start
			_ = h.After("k", time.Hour, func() {
				atomic.AddInt32(&n, 1)
			})
		}()
	}
	close(start)
	wg.Wait()
	h.Flush("k")
	if got := atomic.LoadInt32(&n); got != 1 {
		t.Fatalf("ran=%d want 1", got)
	}
}
