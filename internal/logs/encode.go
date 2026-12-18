package logs

import (
	"time"
	"unicode/utf8"
)

// appendEventJSON appends ev as encoding/json would encode it, byte for byte,
// for a UTC time in the range json accepts; ok is false for any other time,
// and the caller then uses json.Marshal. EncodeLine runs once per stored log
// line, and the reflection of json.Marshal was most of the control plane's
// cost per line (#2328). TestAppendEventJSONMatchesEncodingJSON and
// FuzzAppendEventJSON hold it to json.Marshal's output.
func appendEventJSON(dst []byte, ev Event) (out []byte, ok bool) {
	if ev.Time.Location() != time.UTC || !jsonEncodableTime(ev.Time) {
		return dst, false
	}
	// A runtime event's source and error detail go through encoding/json.
	if ev.Logger != "" || ev.Filename != "" || ev.Lineno != 0 || ev.ErrorDetail != "" {
		return dst, false
	}
	dst = append(dst, `{"ts":"`...)
	dst = ev.Time.AppendFormat(dst, time.RFC3339Nano)
	dst = append(dst, `","level":`...)
	dst = appendJSONString(dst, ev.Level)
	dst = append(dst, `,"stream":`...)
	dst = appendJSONString(dst, ev.Stream)
	dst = append(dst, `,"msg":`...)
	dst = appendJSONString(dst, ev.Message)
	return append(dst, '}'), true
}

const hexDigits = "0123456789abcdef"

// appendJSONString appends s as a JSON string the way encoding/json does with
// HTML escaping on: <, > and & as \u003c, \u003e and \u0026, U+2028 and U+2029
// escaped, and each byte of invalid UTF-8 replaced with \ufffd.
func appendJSONString(dst []byte, s string) []byte {
	dst = append(dst, '"')
	start := 0
	for i := 0; i < len(s); {
		if b := s[i]; b < utf8.RuneSelf {
			if b >= 0x20 && b != '"' && b != '\\' && b != '<' && b != '>' && b != '&' {
				i++
				continue
			}
			dst = appendEscapedASCII(append(dst, s[start:i]...), b)
			i++
			start = i
			continue
		}
		c, size := utf8.DecodeRuneInString(s[i:])
		if c == utf8.RuneError && size == 1 {
			dst = append(dst, s[start:i]...)
			dst = append(dst, `\ufffd`...)
			i += size
			start = i
			continue
		}
		if c == '\u2028' || c == '\u2029' {
			dst = append(dst, s[start:i]...)
			dst = append(dst, '\\', 'u', '2', '0', '2', hexDigits[c&0xF])
			i += size
			start = i
			continue
		}
		i += size
	}
	dst = append(dst, s[start:]...)
	return append(dst, '"')
}

// appendEscapedASCII appends the JSON escape of the ASCII byte b, one that
// appendJSONString does not copy as is.
func appendEscapedASCII(dst []byte, b byte) []byte {
	switch b {
	case '\\', '"':
		return append(dst, '\\', b)
	case '\b':
		return append(dst, '\\', 'b')
	case '\f':
		return append(dst, '\\', 'f')
	case '\n':
		return append(dst, '\\', 'n')
	case '\r':
		return append(dst, '\\', 'r')
	case '\t':
		return append(dst, '\\', 't')
	default:
		return append(dst, '\\', 'u', '0', '0', hexDigits[b>>4], hexDigits[b&0xF])
	}
}
