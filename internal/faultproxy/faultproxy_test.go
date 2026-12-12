package faultproxy

import (
	"bufio"
	"context"
	"net"
	"testing"
	"time"
)

// echoServer answers every line with the same line.
func echoServer(t *testing.T) string {
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close() //nolint:errcheck // test server
				r := bufio.NewReader(c)
				for {
					line, err := r.ReadString('\n')
					if err != nil {
						return
					}
					if _, err := c.Write([]byte(line)); err != nil {
						return
					}
				}
			}()
		}
	}()
	return ln.Addr().String()
}

func startProxy(t *testing.T) *Proxy {
	t.Helper()
	p, err := Start(echoServer(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	return p
}

func dial(t *testing.T, p *Proxy) (net.Conn, *bufio.Reader) {
	t.Helper()
	c, err := (&net.Dialer{}).DialContext(context.Background(), "tcp", p.Addr())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c, bufio.NewReader(c)
}

// roundTrip sends one line and waits up to d for its echo.
func roundTrip(c net.Conn, r *bufio.Reader, line string, d time.Duration) (string, error) {
	if err := c.SetDeadline(time.Now().Add(d)); err != nil {
		return "", err
	}
	if _, err := c.Write([]byte(line + "\n")); err != nil {
		return "", err
	}
	got, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}
	return got[:len(got)-1], nil
}

func TestProxyForwards(t *testing.T) {
	c, r := dial(t, startProxy(t))
	if got, err := roundTrip(c, r, "hello", 2*time.Second); err != nil || got != "hello" {
		t.Fatalf("round trip = %q, %v; want hello", got, err)
	}
}

// A paused proxy answers nothing, keeps the connection, and delivers what it
// held once resumed.
func TestPauseHoldsBytesUntilResume(t *testing.T) {
	p := startProxy(t)
	c, r := dial(t, p)
	if _, err := roundTrip(c, r, "before", 2*time.Second); err != nil {
		t.Fatal(err)
	}
	p.Pause()
	if got, err := roundTrip(c, r, "held", 200*time.Millisecond); err == nil {
		t.Fatalf("a paused proxy answered %q", got)
	}
	p.Resume()
	if err := c.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	got, err := r.ReadString('\n')
	if err != nil || got != "held\n" {
		t.Fatalf("after resume read %q, %v; want the held line", got, err)
	}
}

// Down closes the open connections and refuses new ones until Resume.
func TestDownClosesAndRefusesUntilResume(t *testing.T) {
	p := startProxy(t)
	c, r := dial(t, p)
	if _, err := roundTrip(c, r, "before", 2*time.Second); err != nil {
		t.Fatal(err)
	}
	p.Down()
	if _, err := roundTrip(c, r, "after", 2*time.Second); err == nil {
		t.Fatal("an open connection survived Down")
	}
	c2, r2 := dial(t, p)
	if _, err := roundTrip(c2, r2, "new", 2*time.Second); err == nil {
		t.Fatal("a new connection was served while down")
	}
	p.Resume()
	c3, r3 := dial(t, p)
	if got, err := roundTrip(c3, r3, "back", 2*time.Second); err != nil || got != "back" {
		t.Fatalf("after resume = %q, %v; want back", got, err)
	}
}

// Down while a chunk is held by a pause drops it instead of delivering it.
func TestDownDuringPauseDropsTheHeldBytes(t *testing.T) {
	p := startProxy(t)
	c, r := dial(t, p)
	p.Pause()
	if _, err := roundTrip(c, r, "held", 200*time.Millisecond); err == nil {
		t.Fatal("a paused proxy answered")
	}
	p.Down()
	p.Resume()
	if err := c.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if got, err := r.ReadString('\n'); err == nil {
		t.Fatalf("read %q after Down, want the connection closed", got)
	}
}

func TestCloseIsIdempotent(t *testing.T) {
	p := startProxy(t)
	if err := p.Close(); err != nil {
		t.Fatalf("Close() = %v", err)
	}
	if err := p.Close(); err != nil {
		t.Fatalf("second Close() = %v, want nil", err)
	}
}
