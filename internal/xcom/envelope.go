package xcom

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"time"
)

// The Redis backend stores an entry as a compact binary envelope (#2360):
//
//	magic "\x00xc1"            4 bytes, never the first bytes of the JSON envelope
//	uvarint len(content_type)  then the content type
//	varint  created_at         Unix nanoseconds, 0 for none
//	value                      the payload as is, to the end
//
// The JSON envelope used before held the value base64 encoded, 1.33 bytes per
// payload byte, and cost an encode on every push and fetch. Values written by
// an older release keep their JSON envelope until their TTL ends, and
// decodeEntry reads both. SizeBytes is len(value), as Push sets it.
var envelopeMagic = []byte("\x00xc1")

// errBadEnvelope is a value that carries the magic but not a whole envelope.
var errBadEnvelope = errors.New("truncated xcom envelope")

// encodeEntry returns entry in the binary envelope.
func encodeEntry(entry Entry) []byte {
	buf := make([]byte, 0, len(envelopeMagic)+2*binary.MaxVarintLen64+len(entry.ContentType)+len(entry.Value))
	buf = append(buf, envelopeMagic...)
	buf = binary.AppendUvarint(buf, uint64(len(entry.ContentType)))
	buf = append(buf, entry.ContentType...)
	var nanos int64
	if !entry.CreatedAt.IsZero() {
		nanos = entry.CreatedAt.UnixNano()
	}
	buf = binary.AppendVarint(buf, nanos)
	return append(buf, entry.Value...)
}

// decodeEntry reads a stored entry in either envelope.
func decodeEntry(raw []byte) (Entry, error) {
	if !bytes.HasPrefix(raw, envelopeMagic) {
		var entry Entry
		if err := json.Unmarshal(raw, &entry); err != nil {
			return Entry{}, err
		}
		return entry, nil
	}
	rest := raw[len(envelopeMagic):]
	n, k := binary.Uvarint(rest)
	if k <= 0 || n > uint64(len(rest)-k) { //nolint:gosec // len(rest)-k is positive: k is at most len(rest)
		return Entry{}, errBadEnvelope
	}
	rest = rest[k:]
	contentType := string(rest[:n])
	rest = rest[n:]
	nanos, k := binary.Varint(rest)
	if k <= 0 {
		return Entry{}, errBadEnvelope
	}
	value := rest[k:]
	var created time.Time
	if nanos != 0 {
		created = time.Unix(0, nanos).UTC()
	}
	return Entry{
		Value:       value,
		ContentType: contentType,
		SizeBytes:   len(value),
		CreatedAt:   created,
	}, nil
}
