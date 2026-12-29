package connuri

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

// connExtraKey is the query parameter Airflow carries a connection's extra JSON
// blob under.
const connExtraKey = "__extra__"

// Parse reads an Airflow connection, in the AIRFLOW_CONN_<ID> form a task
// consumes, back into its fields. connID only names the connection in errors.
//
// It is the inverse of Format and follows Airflow's own
// Connection.from_uri (and from_json), because the value being parsed is one a
// user wrote for Airflow to read, and Airflow's reading is its meaning:
//
//   - a value starting with `{` is Airflow's JSON form (conn_type, host, login,
//     password, schema, port, extra);
//   - the scheme carries `-` where the conn_type has `_`, and `postgresql` means
//     `postgres`;
//   - a URI with two `://` carries a protocol in the host
//     (`http://https://chat.example.com%2Fv1...`), which is put back in front of
//     the decoded host;
//   - userinfo, host and schema are percent-decoded; a decoded host with a `/`
//     in it is read from the raw authority, as Airflow does;
//   - the path becomes the schema with ONE leading slash removed, so an
//     absolute sqlite path survives when its own slash is encoded
//     (`sqlite:///%2Ftmp%2Fdb`, as Airflow writes it) or doubled
//     (`sqlite:////tmp/db`, as Format writes it);
//   - `__extra__` carries the JSON blob; any other query parameters become the
//     extra as a JSON object of strings, the form Airflow writes for a flat
//     extra (`postgres://db/?sslmode=require`).
//
// No error returned here ever contains the URI: the value is a credential, and
// an error is the most likely thing to be logged, wrapped or printed. Errors
// name the connection and the problem.
//
// An empty conn_type is refused. A connection with no type cannot be delivered
// to a task in a form Airflow will accept, so storing one would replace a
// missing connection with a broken one.
func Parse(connID, uri string) (Fields, error) {
	trimmed := strings.TrimSpace(uri)
	if trimmed == "" {
		return Fields{}, fmt.Errorf("connection %q: empty URI", connID)
	}
	if strings.HasPrefix(trimmed, "{") {
		return parseConnectionJSON(connID, trimmed)
	}
	scheme, after, hostWithProtocol, err := splitConnURI(connID, pyURLClean(uri))
	if err != nil {
		return Fields{}, err
	}
	parts, err := pyURLSplit(after)
	if err != nil {
		return Fields{}, fmt.Errorf("connection %q: %w", connID, err)
	}
	return connFromParts(connID, scheme, parts, hostWithProtocol)
}

// splitConnURI is the first half of from_uri: it checks the URI's shape and
// returns the scheme and the rest of the URI ready for urlsplit, with the
// conn_type's `scheme://` removed (when the host carries its own protocol) or
// replaced by `//`.
func splitConnURI(connID, uri string) (scheme, after string, hostWithProtocol bool, err error) {
	schemes := strings.Count(uri, "://")
	if schemes > 2 {
		return "", "", false, fmt.Errorf("connection %q: URI has more than two `://`", connID)
	}
	scheme, rest := pySplitScheme(uri)
	if scheme == "" {
		return "", "", false, fmt.Errorf("connection %q: URI has no scheme (expected e.g. postgres://user:pass@host:5432/db)", connID)
	}
	// `host:5432/db` has a legal scheme (`host`) and would store a connection of
	// type "host" that no task can use. An Airflow connection URI always has an
	// authority, except the degenerate `type:` or `type:?query` forms an older
	// emitter wrote for a connection carrying only a type and extra.
	if !strings.HasPrefix(rest, "//") && rest != "" && !strings.HasPrefix(rest, "?") {
		return "", "", false, fmt.Errorf("connection %q: URI is missing `//` after the scheme (expected e.g. postgres://user:pass@host:5432/db)", connID)
	}
	if schemes < 2 {
		return scheme, strings.ReplaceAll(uri, scheme+"://", "//"), false, nil
	}
	after = strings.ReplaceAll(uri, scheme+"://", "")
	if head, _, _ := strings.Cut(after, "://"); strings.ContainsAny(head, "@:") {
		return "", "", false, fmt.Errorf("connection %q: the protocol inside the host is not valid", connID)
	}
	return scheme, after, true, nil
}

// connFromParts is the second half of from_uri: the connection fields read
// from the split URI.
func connFromParts(connID, scheme string, parts pyURLParts, hostWithProtocol bool) (Fields, error) {
	c := Fields{ConnType: normalizeConnType(scheme)}
	if c.Host = parts.connHost(); c.Host != "" && hostWithProtocol {
		c.Host = parts.scheme + "://" + c.Host
	}
	if user, pass, hasUser, hasPass := parts.userinfo(); hasUser {
		c.Login = pyUnquote(user)
		if hasPass {
			c.Password = pyUnquote(pass)
		}
	}
	port, hasPort, err := parts.port()
	if err != nil {
		return Fields{}, fmt.Errorf("connection %q: %w", connID, err)
	}
	if hasPort {
		c.Port = &port
	}
	if len(parts.path) > 1 {
		c.Schema = pyUnquote(parts.path[1:])
	}
	if parts.query != "" {
		c.Extra = extraFromQuery(parts.query)
	}
	return c, nil
}

// parseConnectionJSON reads Airflow's JSON connection form (Connection.from_json).
func parseConnectionJSON(connID, raw string) (Fields, error) {
	var v struct {
		ConnType string          `json:"conn_type"`
		Host     string          `json:"host"`
		Login    string          `json:"login"`
		Password string          `json:"password"`
		Schema   string          `json:"schema"`
		Port     json.RawMessage `json:"port"`
		Extra    json.RawMessage `json:"extra"`
	}
	if err := json.Unmarshal([]byte(raw), &v); err != nil {
		return Fields{}, fmt.Errorf("connection %q: not a valid JSON connection", connID)
	}
	if v.ConnType == "" {
		return Fields{}, fmt.Errorf("connection %q: JSON connection has no conn_type", connID)
	}
	c := Fields{
		ConnType: normalizeConnType(v.ConnType),
		Host:     v.Host, Login: v.Login, Password: v.Password, Schema: v.Schema,
	}
	if p := strings.Trim(strings.TrimSpace(string(v.Port)), `"`); p != "" && p != "null" && p != "0" {
		n, err := strconv.Atoi(p)
		if err != nil {
			return Fields{}, fmt.Errorf("connection %q: port is not a number", connID)
		}
		c.Port = &n
	}
	if e := bytes.TrimSpace(v.Extra); len(e) > 0 && string(e) != "null" {
		var s string
		if json.Unmarshal(e, &s) == nil {
			c.Extra = s
		} else {
			c.Extra = string(e)
		}
	}
	return c, nil
}

// normalizeConnType is Airflow's Connection._normalize_conn_type.
func normalizeConnType(t string) string {
	if t == "postgresql" {
		return "postgres"
	}
	return strings.ReplaceAll(t, "-", "_")
}

// extraFromQuery turns a connection URI query into the extra JSON text:
// __extra__ verbatim when present, otherwise the parameters as a JSON object
// of strings in the order they appear (later duplicates win).
func extraFromQuery(query string) string {
	pairs := pyParseQSL(query)
	keys := []string{}
	vals := map[string]string{}
	for _, kv := range pairs {
		if _, seen := vals[kv[0]]; !seen {
			keys = append(keys, kv[0])
		}
		vals[kv[0]] = kv[1]
	}
	if e, ok := vals[connExtraKey]; ok {
		return e
	}
	if len(keys) == 0 {
		return ""
	}
	var b bytes.Buffer
	b.WriteByte('{')
	for i, k := range keys {
		if i > 0 {
			b.WriteString(", ")
		}
		b.Write(jsonString(k))
		b.WriteString(": ")
		b.Write(jsonString(vals[k]))
	}
	b.WriteByte('}')
	return b.String()
}

func jsonString(s string) []byte {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(s) //nolint:errcheck // encoding a string cannot fail
	return bytes.TrimRight(b.Bytes(), "\n")
}
