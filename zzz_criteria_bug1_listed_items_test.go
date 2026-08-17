package debounce_test

import (
	"testing"
	"time"

	"github.com/Bz-Lxt/debounce"
)

func TestListedItemsDoNotAliasAcrossCalls(t *testing.T) {
	h := debounce.New()
	if err := h.After("a", time.Hour, func() {}); err != nil {
		t.Fatal(err)
	}
	if err := h.After("b", time.Hour, func() {}); err != nil {
		t.Fatal(err)
	}
	first := h.Pending()
	second := h.Pending()
	if len(first) < 2 {
		t.Fatalf("got %v", first)
	}
	first[0] = "mutated"
	if second[0] == "mutated" {
		t.Fatalf("caller edit leaked into the other listing: %v", second)
	}
	h.Flush("a")
	h.Flush("b")
}
