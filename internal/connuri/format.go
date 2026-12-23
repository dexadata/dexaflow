package connuri

import (
	"fmt"
	"net/url"
	"strings"
)

// Format renders a connection as the Airflow connection URI a task
// reads from AIRFLOW_CONN_<ID>.
//
// It follows Airflow's own Connection.get_uri byte for byte, because the value
// is parsed by Airflow's from_uri inside the task and only Airflow's own
// encoding is known to round-trip through it:
//
//   - the scheme is the lowercased conn_type with `_` written as `-` (a
//     conn_type like google_cloud_platform is not a legal URI scheme);
//   - a host that carries its own protocol (`https://chat.example.com/v1/...`,
//     the form webhook and Databricks connections use) keeps that protocol in
//     front, unless it equals the conn_type, and the rest of the host is
//     percent-encoded with no safe characters, so `/ ? & = :` cannot be read as
//     URI delimiters;
//   - login, password and host are percent-encoded the same way, and so is the
//     schema except for `/`, the one place this differs from Airflow (see
//     schemaPath);
//   - a port with no host and no credentials is written `@:port`, and a port of
//     zero is left out, as Airflow does;
//   - extra always travels under the __extra__ query parameter. Airflow writes a
//     flat dict of strings as plain query parameters instead; both forms parse
//     back to the same extra, and __extra__ keeps every value a string-typed
//     JSON blob regardless of its shape.
func Format(c Fields) string {
	var b strings.Builder
	if c.ConnType != "" {
		b.WriteString(strings.ReplaceAll(strings.ToLower(c.ConnType), "_", "-"))
	}
	b.WriteString("://")

	host := c.Host
	if proto, rest, ok := strings.Cut(c.Host, "://"); ok && proto != c.ConnType {
		b.WriteString(proto)
		b.WriteString("://")
		host = rest
	}

	auth := ""
	if c.Login != "" || c.Password != "" {
		auth = pyQuote(c.Login)
		if c.Password != "" {
			auth += ":" + pyQuote(c.Password)
		}
		auth += "@"
	}
	b.WriteString(auth)

	hostBlock := pyQuote(host)
	if c.Port != nil && *c.Port != 0 {
		if hostBlock == "" && auth == "" {
			hostBlock += fmt.Sprintf("@:%d", *c.Port)
		} else {
			hostBlock += fmt.Sprintf(":%d", *c.Port)
		}
	}
	if c.Schema != "" {
		hostBlock += schemaPath(c.Schema)
	}
	b.WriteString(hostBlock)

	if c.Extra != "" {
		if c.Schema != "" {
			b.WriteString("?")
		} else {
			b.WriteString("/?")
		}
		b.WriteString(url.Values{"__extra__": {c.Extra}}.Encode())
	}
	return b.String()
}

// schemaPath is the URI path for a schema: `/` and the schema encoded like
// pyQuote, except that `/` stays as written and a schema that already starts
// with `/` gets no second one. Airflow encodes the slash
// (`sqlite:///%2Ftmp%2Fdb`); Dexaflow has always delivered `sqlite:///tmp/db`,
// and its sqlite and duckdb guidance reads the file path with
// urlparse(uri).path, which does not decode. No Airflow hook reads a file path
// from the schema (SqliteHook reads the host), and from_uri reads this form as
// it always did: the path without its leading slash.
func schemaPath(s string) string {
	parts := strings.Split(s, "/")
	for i, p := range parts {
		parts[i] = pyQuote(p)
	}
	path := strings.Join(parts, "/")
	if strings.HasPrefix(s, "/") {
		return path
	}
	return "/" + path
}

// pyQuote is Python's urllib.parse.quote(s, safe=""): every byte outside
// ASCII letters, digits and `_.-~` becomes %XX with uppercase hex.
func pyQuote(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if isPyAlwaysSafe(c) {
			b.WriteByte(c)
			continue
		}
		fmt.Fprintf(&b, "%%%02X", c)
	}
	return b.String()
}

func isPyAlwaysSafe(c byte) bool {
	return c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' ||
		c == '_' || c == '.' || c == '-' || c == '~'
}
