package connuri

import (
	"errors"
	"strconv"
	"strings"
	"unicode/utf8"
)

// The helpers in this file reproduce the parts of Python's urllib.parse that
// Airflow's Connection.from_uri relies on. Go's net/url is stricter (it refuses
// %2F or a space in a host) and splits a port differently, so a connection
// Airflow reads fine would be refused or misread by url.Parse.

// pyURLParts is the result of urllib.parse.urlsplit.
type pyURLParts struct {
	scheme, netloc, path, query string
}

// pyURLClean applies urlsplit's input sanitation: leading C0 controls and
// spaces are stripped, and tab, CR and LF are removed anywhere.
func pyURLClean(s string) string {
	s = strings.TrimLeftFunc(s, func(r rune) bool { return r <= ' ' })
	return strings.NewReplacer("\t", "", "\r", "", "\n", "").Replace(s)
}

// pySplitScheme returns the lowercased scheme and the rest of s, or "" and s
// when s has no scheme (urlsplit's rule: a letter, then letters, digits, `+`,
// `-` or `.`, then `:`).
func pySplitScheme(s string) (scheme, rest string) {
	i := strings.IndexByte(s, ':')
	if i <= 0 || !isASCIILetter(s[0]) {
		return "", s
	}
	for j := 1; j < i; j++ {
		c := s[j]
		if !isASCIILetter(c) && (c < '0' || c > '9') && c != '+' && c != '-' && c != '.' {
			return "", s
		}
	}
	return strings.ToLower(s[:i]), s[i+1:]
}

func isASCIILetter(c byte) bool { return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' }

// pyURLSplit is urllib.parse.urlsplit with the fragment dropped.
func pyURLSplit(s string) (pyURLParts, error) {
	var p pyURLParts
	p.scheme, s = pySplitScheme(s)
	if strings.HasPrefix(s, "//") {
		s = s[2:]
		end := strings.IndexAny(s, "/?#")
		if end < 0 {
			end = len(s)
		}
		p.netloc, s = s[:end], s[end:]
		if strings.Contains(p.netloc, "[") != strings.Contains(p.netloc, "]") {
			return p, errors.New("invalid IPv6 address in the host")
		}
	}
	s, _, _ = strings.Cut(s, "#")
	p.path, p.query, _ = strings.Cut(s, "?")
	return p, nil
}

// userinfo splits the netloc's userinfo like urlsplit's username and password.
func (p pyURLParts) userinfo() (user, pass string, hasUser, hasPass bool) {
	i := strings.LastIndexByte(p.netloc, '@')
	if i < 0 {
		return "", "", false, false
	}
	user, pass, hasPass = strings.Cut(p.netloc[:i], ":")
	return user, pass, true, hasPass
}

// hostinfo is urlsplit's _hostinfo: the host and port text after the userinfo.
func (p pyURLParts) hostinfo() (host, port string) {
	hi := p.netloc
	if i := strings.LastIndexByte(hi, '@'); i >= 0 {
		hi = hi[i+1:]
	}
	if _, bracketed, ok := strings.Cut(hi, "["); ok {
		host, port, _ = strings.Cut(bracketed, "]")
		_, port, _ = strings.Cut(port, ":")
		return host, port
	}
	host, port, _ = strings.Cut(hi, ":")
	return host, port
}

// connHost is Airflow's _parse_netloc_to_hostname over urlsplit's hostname: the
// lowercased, percent-decoded host, or, when the decoded host holds a `/`, the
// raw authority without userinfo and port, decoded and with its case kept.
func (p pyURLParts) connHost() string {
	h, _ := p.hostinfo()
	name, zone, hasZone := strings.Cut(h, "%")
	h = strings.ToLower(name)
	if hasZone {
		h += "%" + zone
	}
	h = pyUnquote(h)
	if !strings.Contains(h, "/") {
		return h
	}
	raw := p.netloc
	if i := strings.LastIndexByte(raw, '@'); i >= 0 {
		raw = raw[i+1:]
	}
	raw, _, _ = strings.Cut(raw, ":")
	return pyUnquote(raw)
}

// port is urlsplit's port: ok is false when the URI has none, and an error
// means it is not a number in 0..65535.
func (p pyURLParts) port() (port int, ok bool, err error) {
	_, s := p.hostinfo()
	if s == "" {
		return 0, false, nil
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, false, errors.New("port is not a number")
		}
	}
	n, err := strconv.Atoi(s)
	if err != nil || n > 65535 {
		return 0, false, errors.New("port is out of range")
	}
	return n, true, nil
}

// pyUnquote is urllib.parse.unquote: %XX sequences are decoded, malformed ones
// are kept as written, and invalid UTF-8 becomes U+FFFD.
func pyUnquote(s string) string {
	if !strings.Contains(s, "%") {
		return s
	}
	b := make([]byte, 0, len(s))
	for i := 0; i < len(s); i++ {
		if s[i] == '%' && i+2 < len(s) && isHex(s[i+1]) && isHex(s[i+2]) {
			b = append(b, unhex(s[i+1])<<4|unhex(s[i+2]))
			i += 2
			continue
		}
		b = append(b, s[i])
	}
	if utf8.Valid(b) {
		return string(b)
	}
	return strings.ToValidUTF8(string(b), "\uFFFD")
}

// pyParseQSL is urllib.parse.parse_qsl(q, keep_blank_values=True).
func pyParseQSL(q string) [][2]string {
	var out [][2]string
	for _, field := range strings.Split(q, "&") {
		if field == "" {
			continue
		}
		k, v, _ := strings.Cut(field, "=")
		k = pyUnquote(strings.ReplaceAll(k, "+", " "))
		v = pyUnquote(strings.ReplaceAll(v, "+", " "))
		out = append(out, [2]string{k, v})
	}
	return out
}

func isHex(c byte) bool {
	return c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F'
}

func unhex(c byte) byte {
	switch {
	case c >= '0' && c <= '9':
		return c - '0'
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10
	default:
		return c - 'A' + 10
	}
}
