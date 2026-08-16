# debounce

按名字登记回调：每次 After 重置等待，到期或 Flush 时只跑最后一次登记的函数。

```go
h := debounce.New()
_ = h.After("save", 50*time.Millisecond, func() {})
h.Flush("save")
```

演示命令：

```bash
go run ./cmd/debounce
```
