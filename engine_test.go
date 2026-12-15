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
