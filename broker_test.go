package main

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

// Basic FIFO + 404 semantics.
func TestBasic(t *testing.T) {
	b := newBroker()
	b.put("pet", "cat")
	b.put("pet", "dog")
	if m, ok := b.get("pet", 0); !ok || m != "cat" {
		t.Fatalf("want cat, got %q %v", m, ok)
	}
	if m, ok := b.get("pet", 0); !ok || m != "dog" {
		t.Fatalf("want dog, got %q %v", m, ok)
	}
	if _, ok := b.get("pet", 0); ok {
		t.Fatal("want 404 on empty")
	}
}

// Long-poll: producer arrives during the wait window.
func TestLongPoll(t *testing.T) {
	b := newBroker()
	go func() { time.Sleep(50 * time.Millisecond); b.put("x", "hi") }()
	m, ok := b.get("x", 2*time.Second)
	if !ok || m != "hi" {
		t.Fatalf("want hi, got %q %v", m, ok)
	}
}

// Timeout expiry returns 404.
func TestTimeoutExpiry(t *testing.T) {
	b := newBroker()
	start := time.Now()
	if _, ok := b.get("none", 300*time.Millisecond); ok {
		t.Fatal("want 404")
	}
	if d := time.Since(start); d < 250*time.Millisecond {
		t.Fatalf("returned too early: %v", d)
	}
}

// FIFO fairness: first waiter to register gets first message.
func TestWaiterFairness(t *testing.T) {
	b := newBroker()
	r1 := make(chan string, 1)
	go func() { m, _ := b.get("q", 2*time.Second); r1 <- m }()
	time.Sleep(50 * time.Millisecond)
	r2 := make(chan string, 1)
	go func() { m, _ := b.get("q", 2*time.Second); r2 <- m }()
	time.Sleep(50 * time.Millisecond)
	b.put("q", "first")
	b.put("q", "second")
	if m := <-r1; m != "first" {
		t.Fatalf("waiter1 want first, got %q", m)
	}
	if m := <-r2; m != "second" {
		t.Fatalf("waiter2 want second, got %q", m)
	}
}

// Stress: no loss, no duplication even when timeouts race with delivery.
// Run with -race.
func TestStressNoLossNoDup(t *testing.T) {
	b := newBroker()
	const K = 5000
	produced := make([]string, K)
	for i := range produced {
		produced[i] = fmt.Sprintf("m%d", i)
	}

	var wg sync.WaitGroup
	// Producers (concurrent, tiny jitter to overlap with consumers' timeouts).
	for i := 0; i < K; i++ {
		wg.Add(1)
		go func(v string) {
			defer wg.Done()
			b.put("q", v)
		}(produced[i])
	}
	// Consumers with deliberately tiny timeouts to maximise the
	// timeout-vs-delivery boundary race.
	var mu sync.Mutex
	seen := map[string]int{}
	stop := make(chan struct{})
	var cwg sync.WaitGroup
	for g := 0; g < 64; g++ {
		cwg.Add(1)
		go func() {
			defer cwg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if m, ok := b.get("q", time.Millisecond); ok {
					mu.Lock()
					seen[m]++
					mu.Unlock()
				}
			}
		}()
	}
	wg.Wait()                         // all puts done
	time.Sleep(50 * time.Millisecond) // let consumers catch up
	close(stop)
	cwg.Wait()
	// Drain anything left synchronously.
	for {
		m, ok := b.get("q", 0)
		if !ok {
			break
		}
		seen[m]++
	}

	if len(seen) != K {
		t.Fatalf("coverage: got %d distinct, want %d (loss or extra)", len(seen), K)
	}
	for v, n := range seen {
		if n != 1 {
			t.Fatalf("message %q delivered %d times (want 1)", v, n)
		}
	}
}
