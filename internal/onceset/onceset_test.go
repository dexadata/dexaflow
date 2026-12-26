package onceset

import (
	"strconv"
	"sync"
	"testing"
	"time"
)

var testNow = time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)

func TestClaimAcceptsAnIDOnceUntilItExpires(t *testing.T) {
	var s Set
	if !s.Claim("a", testNow.Add(time.Minute), testNow) {
		t.Fatal("first claim refused")
	}
	if s.Claim("a", testNow.Add(time.Minute), testNow.Add(30*time.Second)) {
		t.Error("second claim before expiry accepted")
	}
	if !s.Claim("b", testNow.Add(time.Minute), testNow) {
		t.Error("another id refused")
	}
	if !s.Claim("a", testNow.Add(3*time.Minute), testNow.Add(time.Minute)) {
		t.Error("claim at the expiry instant refused, want accepted (now is no longer before it)")
	}
}

// Once full, expired entries make room and live ones never do: a full set of
// live entries refuses rather than forgetting one, which would reopen a replay.
func TestFullSetForgetsOnlyExpiredEntries(t *testing.T) {
	var s Set
	for i := range Max {
		if !s.Claim(strconv.Itoa(i), testNow.Add(time.Minute), testNow) {
			t.Fatalf("claim %d refused before the set was full", i)
		}
	}
	if s.Claim("one-more", testNow.Add(time.Minute), testNow) {
		t.Fatal("claim on a full set of live entries = true, want refused")
	}
	if s.Claim("0", testNow.Add(time.Minute), testNow) {
		t.Fatal("a live entry was forgotten by a refused claim")
	}
	later := testNow.Add(2 * time.Minute)
	if !s.Claim("one-more", later.Add(time.Minute), later) {
		t.Error("claim after every entry expired = false, want accepted")
	}
	if n := s.Len(); n != 1 {
		t.Errorf("set holds %d entries after pruning, want 1", n)
	}
}

func TestClaimIsSafeForConcurrentUse(t *testing.T) {
	var s Set
	var wg sync.WaitGroup
	won := make(chan bool, 64)
	for range 64 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			won <- s.Claim("same", testNow.Add(time.Minute), testNow)
		}()
	}
	wg.Wait()
	close(won)
	n := 0
	for w := range won {
		if w {
			n++
		}
	}
	if n != 1 {
		t.Errorf("%d concurrent claims of one id won, want exactly 1", n)
	}
}
