package main

import (
	"fmt"
	"time"

	"github.com/Bz-Lxt/debounce"
)

func main() {
	h := debounce.New()
	_ = h.After("save", time.Hour, func() {
		fmt.Println("first")
	})
	_ = h.After("save", time.Hour, func() {
		fmt.Println("once")
	})
	h.Flush("save")
}
