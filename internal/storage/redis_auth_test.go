package storage

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
)

func TestRedisURLHasPassword(t *testing.T) {
	cases := map[string]bool{
		"":                              false,
		"redis://redis:6379/0":          false,
		"redis://user@redis:6379/0":     false,
		"redis://:secret@redis:6379/0":  true,
		"redis://app:secret@redis:6379": true,
		"rediss://:secret@redis:6380/0": true,
		"rediss://redis:6380/0":         false,
		"redis://:@redis:6379/0":        false,
		"not a url":                     false,
	}
	for raw, want := range cases {
		if got := RedisURLHasPassword(raw); got != want {
			t.Errorf("RedisURLHasPassword(%q) = %v, want %v", raw, got, want)
		}
	}
}

func TestWarnUnauthenticatedRedisLogsOnlyWithoutAPassword(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))

	if WarnUnauthenticatedRedis(RedisOptions{URL: "redis://:secret@redis:6379/0"}, logger) {
		t.Fatal("warned for a URL with a password")
	}
	if buf.Len() != 0 {
		t.Fatalf("logged for a URL with a password: %s", buf.String())
	}

	if !WarnUnauthenticatedRedis(RedisOptions{URL: "redis://redis:6379/0"}, logger) {
		t.Fatal("did not warn for a URL without a password")
	}
	if !strings.Contains(buf.String(), "level=WARN") || !strings.Contains(buf.String(), "carries no password") {
		t.Fatalf("missing warning: %s", buf.String())
	}
}
