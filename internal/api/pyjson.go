package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode/utf16"
	"unicode/utf8"
)

// jsonNode is a decoded JSON value that keeps the order of an object's keys
// and the text of a number, so it can be written back the way Python's
// json.dumps writes what json.loads read. Two edges still differ from Python:
// a number keeps its text (Python writes 1e3 back as 1000.0), and a duplicate
// key is kept twice (Python keeps the last value at the first key's place).
type jsonNode struct {
	kind   byte // '{', '[', 's' (string), 'n' (number), 'l' (true, false, null)
	keys   []string
	values []*jsonNode // object values (in keys order) or array elements
	text   string      // a string's value, a number's or a literal's text
}

// errNotJSON reports trailing data after the value.
var errNotJSON = errors.New("trailing data after the JSON value")

// parseOrderedJSON decodes raw into a jsonNode tree.
func parseOrderedJSON(raw string) (*jsonNode, error) {
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.UseNumber()
	n, err := decodeNode(dec)
	if err != nil {
		return nil, err
	}
	if _, err := dec.Token(); err == nil {
		return nil, errNotJSON
	}
	return n, nil
}

// decodeNode reads one value from dec.
func decodeNode(dec *json.Decoder) (*jsonNode, error) {
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	switch t := tok.(type) {
	case json.Delim:
		return decodeContainer(dec, t)
	case string:
		return &jsonNode{kind: 's', text: t}, nil
	case json.Number:
		return &jsonNode{kind: 'n', text: t.String()}, nil
	case bool:
		return &jsonNode{kind: 'l', text: fmt.Sprint(t)}, nil
	case nil:
		return &jsonNode{kind: 'l', text: "null"}, nil
	}
	return nil, fmt.Errorf("unexpected JSON token %v", tok)
}

// decodeContainer reads the rest of an object or an array opened by open.
func decodeContainer(dec *json.Decoder, open json.Delim) (*jsonNode, error) {
	n := &jsonNode{kind: '['}
	if open == '{' {
		n.kind = '{'
	}
	for dec.More() {
		if open == '{' {
			tok, err := dec.Token()
			if err != nil {
				return nil, err
			}
			key, ok := tok.(string)
			if !ok {
				return nil, fmt.Errorf("unexpected JSON object key %v", tok)
			}
			n.keys = append(n.keys, key)
		}
		v, err := decodeNode(dec)
		if err != nil {
			return nil, err
		}
		n.values = append(n.values, v)
	}
	if _, err := dec.Token(); err != nil { // the closing delimiter
		return nil, err
	}
	return n, nil
}

// writePython writes n as Python's json.dumps does with its defaults:
// ", " and ": " separators, keys in their order, non-ASCII as \u escapes.
func (n *jsonNode) writePython(b *bytes.Buffer) {
	switch n.kind {
	case '{':
		b.WriteByte('{')
		for i, k := range n.keys {
			if i > 0 {
				b.WriteString(", ")
			}
			writePythonString(b, k)
			b.WriteString(": ")
			n.values[i].writePython(b)
		}
		b.WriteByte('}')
	case '[':
		b.WriteByte('[')
		for i, v := range n.values {
			if i > 0 {
				b.WriteString(", ")
			}
			v.writePython(b)
		}
		b.WriteByte(']')
	case 's':
		writePythonString(b, n.text)
	default:
		b.WriteString(n.text)
	}
}

// writePythonString writes s quoted with ensure_ascii escaping.
func writePythonString(b *bytes.Buffer, s string) {
	b.WriteByte('"')
	for _, r := range s {
		switch r {
		case '"':
			b.WriteString(`\"`)
		case '\\':
			b.WriteString(`\\`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		case '\b':
			b.WriteString(`\b`)
		case '\f':
			b.WriteString(`\f`)
		default:
			writePythonRune(b, r)
		}
	}
	b.WriteByte('"')
}

// writePythonRune writes a rune with no short escape: printable ASCII as is,
// anything else as \u escapes (a surrogate pair above the BMP).
func writePythonRune(b *bytes.Buffer, r rune) {
	switch {
	case r >= 0x20 && r < 0x7f:
		b.WriteRune(r)
	case r > 0xffff:
		r1, r2 := utf16.EncodeRune(r)
		fmt.Fprintf(b, `\u%04x\u%04x`, r1, r2)
	case r == utf8.RuneError:
		b.WriteString(`\ufffd`)
	default:
		fmt.Fprintf(b, `\u%04x`, r)
	}
}

// holdsSecret reports whether n has a sensitive key at any depth.
func (n *jsonNode) holdsSecret() bool {
	for i, v := range n.values {
		if n.kind == '{' && isSensitiveKey(n.keys[i]) {
			return true
		}
		if v.holdsSecret() {
			return true
		}
	}
	return false
}
