package xcom

import (
	"bytes"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func TestEnvelopeRoundTrip(t *testing.T) {
	created := time.Date(2026, 12, 1, 10, 0, 5, 123456789, time.UTC)
	for _, entry := range []Entry{
		{Value: []byte(`{"rows":5}`), ContentType: "application/json", SizeBytes: 10, CreatedAt: created},
		{Value: []byte{0, 1, 2, 0xff}, ContentType: "application/octet-stream", SizeBytes: 4, CreatedAt: created},
		{Value: []byte{}, ContentType: "", SizeBytes: 0},
	} {
		got, err := decodeEntry(encodeEntry(entry))
		if err != nil {
			t.Fatalf("decode: %v", err)
		}
		if !bytes.Equal(got.Value, entry.Value) || got.ContentType != entry.ContentType ||
			got.SizeBytes != entry.SizeBytes || !got.CreatedAt.Equal(entry.CreatedAt) {
			t.Errorf("round trip = %+v, want %+v", got, entry)
		}
	}
}

// The envelope costs a few bytes over the payload, where the JSON envelope
// cost a third more (#2360).
func TestEnvelopeSizeFollowsThePayload(t *testing.T) {
	value := make([]byte, 200<<10)
	for i := range value {
		value[i] = byte(i)
	}
	entry := Entry{Value: value, ContentType: "application/json", SizeBytes: len(value), CreatedAt: time.Now()}
	if n := len(encodeEntry(entry)); n > len(value)+64 {
		t.Errorf("envelope is %d bytes for a %d byte value", n, len(value))
	}
	old, _ := json.Marshal(entry)
	if len(old) < len(value)*4/3 {
		t.Fatalf("the JSON envelope was expected to cost a third more, got %d", len(old))
	}
}

// A value pushed by an older release, in the JSON envelope, still reads.
func TestEnvelopeReadsTheJSONEnvelope(t *testing.T) {
	entry := Entry{Value: []byte(`[1,2]`), ContentType: "application/json", SizeBytes: 5, CreatedAt: time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)}
	old, err := json.Marshal(entry)
	if err != nil {
		t.Fatal(err)
	}
	got, err := decodeEntry(old)
	if err != nil || string(got.Value) != "[1,2]" || got.ContentType != "application/json" || !got.CreatedAt.Equal(entry.CreatedAt) {
		t.Errorf("decode of the JSON envelope = %+v, %v", got, err)
	}
}

func TestEnvelopeRefusesATruncatedValue(t *testing.T) {
	full := encodeEntry(Entry{Value: []byte("v"), ContentType: "application/json", CreatedAt: time.Now()})
	for _, cut := range []int{len(envelopeMagic), len(envelopeMagic) + 1, len(envelopeMagic) + 5} {
		if _, err := decodeEntry(full[:cut]); !errors.Is(err, errBadEnvelope) {
			t.Errorf("decode of %d bytes = %v, want errBadEnvelope", cut, err)
		}
	}
}
