package logs

import (
	"bytes"
	"encoding/json"
	"math/rand"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

// The fast encoder must write exactly what json.Marshal writes, or stored
// logs would change shape under their readers.
func TestAppendEventJSONMatchesEncodingJSON(t *testing.T) {
	ts := time.Date(2026, 12, 1, 10, 0, 5, 123456789, time.UTC)
	cases := []string{
		"", "plain line", `quote " and backslash \`, "tab\tnewline\nreturn\r",
		"\b\f\x00\x01\x1f\x7f", "<script>alert(1)</script> & co",
		"line sep \u2028 para sep \u2029", "acentuação e 日本語 e emoji 🎉",
		"bad utf8 \xff\xfe end", "truncated \xe2\x82", strings.Repeat("x", 5000),
	}
	r := rand.New(rand.NewSource(1))
	for i := 0; i < 5000; i++ {
		b := make([]byte, r.Intn(40))
		for j := range b {
			b[j] = byte(r.Intn(256))
		}
		cases = append(cases, string(b))
	}
	for _, msg := range cases {
		for _, tm := range []time.Time{ts, ts.Truncate(time.Second), ts.Truncate(time.Millisecond), time.Date(1, 1, 1, 0, 0, 0, 1, time.UTC)} {
			ev := Event{Time: tm, Level: "info", Stream: "stdout", Message: msg}
			want, err := json.Marshal(ev)
			if err != nil {
				t.Fatal(err)
			}
			got, ok := appendEventJSON(nil, ev)
			if !ok || !bytes.Equal(got, want) {
				t.Fatalf("message %q:\n got %s\nwant %s", msg, got, want)
			}
		}
	}
}

// A time outside UTC is left to json.Marshal.
func TestAppendEventJSONLeavesOtherZonesToEncodingJSON(t *testing.T) {
	loc := time.FixedZone("x", -3*3600)
	if _, ok := appendEventJSON(nil, Event{Time: time.Now().In(loc)}); ok {
		t.Error("a non-UTC time should fall back to json.Marshal")
	}
	ev := Event{Time: time.Date(2026, 1, 2, 3, 4, 5, 0, loc), Message: "m"}
	want, _ := json.Marshal(ev)
	if got := EncodeLine(ev); got != string(want) {
		t.Errorf("EncodeLine = %s, want %s", got, want)
	}
}

func FuzzAppendEventJSON(f *testing.F) {
	f.Add("info", "stdout", "hello <world> & \u2028", int64(1764583205123456789))
	f.Fuzz(func(t *testing.T, level, stream, msg string, nanos int64) {
		ev := Event{Time: time.Unix(0, nanos).UTC(), Level: level, Stream: stream, Message: msg}
		want, err := json.Marshal(ev)
		got, ok := appendEventJSON(nil, ev)
		if err != nil || !ok {
			return
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("got %s want %s (valid utf8 %v)", got, want, utf8.ValidString(msg))
		}
	})
}

func BenchmarkEncodeLine(b *testing.B) {
	ev := Event{Time: time.Now().UTC(), Level: "info", Stream: "stdout", Message: "INFO processed batch 42 of 1000 in 12ms"}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = EncodeLine(ev)
	}
}
