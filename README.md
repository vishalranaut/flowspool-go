# flowspool-go

Protect unacknowledged messages from premature retention.

Each consumer has a committed and a delivered cursor. Reads consume credit until cumulative acknowledgements advance. Reconnect resets delivery to the committed cursor. Trim whole closed segments only below the slowest acknowledgement, and apply producer backpressure at the segment cap.

## Run the checks

Use Go 1.23 or newer with a C compiler for the race detector. From the repository root run the same checks as CI.

```sh
bash verify.sh
```

## Executable example

[Source](engine.go) · [Full test suite](engine_test.go) · [Design decision](docs/design.md)

Hold back an acknowledgement while publishing. Verify retention limits and exercise concurrent writers with the Go race detector. The following example is the full contents of `engine_test.go`.

```go
package engine

import "testing"
import "sync"

func TestSlowReader(t *testing.T) {
	b := New(2, 1, 2, "x", "y")
	b.Append("a")
	b.Append("b")
	b.Read("x")
	b.Ack("x", 2)
	if b.Append("c") {
		t.Fatal("lost slow reader")
	}
	b.Read("y")
	b.Ack("y", 1)
	b.Reconnect("y")
	s, v := b.Read("y")
	if s != 1 || len(v) != 1 || v[0] != "b" {
		t.Fatal(s, v)
	}
	if b.Ack("y", 3) == nil {
		t.Fatal("future ack")
	}
	b.Ack("y", 2)
	if !b.Append("c") {
		t.Fatal("not reclaimed")
	}
}
func TestWriters(t *testing.T) {
	b := New(10, 10, 5, "a")
	var w sync.WaitGroup
	for i := 0; i < 100; i++ {
		w.Add(1)
		go func() { defer w.Done(); b.Append("data") }()
	}
	w.Wait()
	for i := 0; i < 20; i++ {
		s, v := b.Read("a")
		if s != i*5 || len(v) != 5 {
			t.Fatal(i)
		}
		b.Ack("a", s+5)
	}
}
```

## Limits

In-memory single broker with fixed subscribers. Payloads are strings. Offsets are exclusive for acknowledgements. A disconnected subscriber can deliberately stall writers. Long-lived streams must rotate before integer offset exhaustion.

## Further work

Replicate segments. See [contribution notes](CONTRIBUTING.md) and [license](LICENSE).
