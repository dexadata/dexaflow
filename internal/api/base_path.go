package api

import (
	"bufio"
	"context"
	"errors"
	"net"
	"net/http"
	"regexp"
	"strings"
)

// basePathKey carries the prefix the server is mounted under (#1145) in a
// request's context, for the pages that write links the browser follows.
type basePathKey struct{}

// MountAtBasePath serves h under prefix, such as /dexaflow, for a host shared
// by path (#1145). A request under the prefix reaches h with the prefix
// stripped, so every route, middleware and public-path check works as at the
// root. The root-relative URLs h writes back are put under the prefix: the
// Location of a redirect and the Path of a cookie. /healthz and /readyz also
// answer at the root, so the probes need no change; anything else outside
// the prefix is 404, and the bare prefix redirects to prefix + "/". An empty
// prefix returns h unchanged.
func MountAtBasePath(prefix string, h http.Handler) http.Handler {
	if prefix == "" {
		return h
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		switch {
		case p == "/healthz" || p == "/readyz":
			h.ServeHTTP(w, r)
		case p == prefix:
			target := prefix + "/"
			if r.URL.RawQuery != "" {
				target += "?" + r.URL.RawQuery
			}
			// The target is the validated server.base_path plus this request's
			// own query, so it always stays on this server.
			http.Redirect(w, r, target, http.StatusMovedPermanently) //nolint:gosec // G710: same-origin path from validated config

		case strings.HasPrefix(p, prefix+"/"):
			bw := &basePathWriter{ResponseWriter: w, prefix: prefix}
			ctx := context.WithValue(r.Context(), basePathKey{}, prefix)
			r2 := r.Clone(context.WithValue(ctx, basePathWriterKey{}, bw))
			r2.URL.Path = strings.TrimPrefix(p, prefix)
			// RawPath is kept only when it carries the prefix as written;
			// otherwise (an escaped prefix) the stripped Path stands alone.
			r2.URL.RawPath = ""
			if strings.HasPrefix(r.URL.RawPath, prefix+"/") {
				r2.URL.RawPath = strings.TrimPrefix(r.URL.RawPath, prefix)
			}
			r2.RequestURI = r2.URL.RequestURI()
			h.ServeHTTP(bw, r2)
		default:
			http.NotFound(w, r)
		}
	})
}

// basePath is the prefix the request was served under, "" at the root.
func basePath(ctx context.Context) string {
	if p, ok := ctx.Value(basePathKey{}).(string); ok {
		return p
	}
	return ""
}

// underBasePath puts a root-relative URL the server writes under prefix. The
// server only speaks the stripped path space, so every root-relative URL is
// prefixed, even one that starts with the prefix's letters: a route such as
// /dexaflow/api-tokens under /dexaflow is still a route of its own. A URL
// that is not root-relative (absolute, protocol-relative, relative) is left
// as it is.
func underBasePath(prefix, u string) string {
	if prefix == "" || !strings.HasPrefix(u, "/") || strings.HasPrefix(u, "//") {
		return u
	}
	return prefix + u
}

// appNext moves a post-login next, which the browser sends in its own path
// space, into the server's: the prefix is stripped, and a path outside the
// prefix, which the server cannot answer, becomes the root. Every handler
// that reads next calls it, so next is written back with withBasePath like
// any other URL.
func appNext(prefix, next string) string {
	next = sanitizeNext(next, "")
	if prefix == "" {
		return next
	}
	rest, ok := strings.CutPrefix(next, prefix)
	if !ok {
		return "/"
	}
	switch {
	case rest == "":
		return "/"
	case rest[0] == '/':
		return rest
	case rest[0] == '?' || rest[0] == '#':
		return "/" + rest
	}
	return "/"
}

// requestNext is the request's next, sanitized against its host and moved
// into the server's path space.
func requestNext(ctx context.Context, raw, host string) string {
	return appNext(basePath(ctx), sanitizeNext(raw, host))
}

// withBasePath is underBasePath for the request's own prefix.
func withBasePath(ctx context.Context, u string) string {
	return underBasePath(basePath(ctx), u)
}

// cookiePathAttr finds a cookie's Path attribute.
var cookiePathAttr = regexp.MustCompile(`(?i)(;\s*path=)([^;]*)`)

// basePathWriterKey holds the request's basePathWriter in its context.
type basePathWriterKey struct{}

// basePathWriter rewrites the root-relative Location and cookie paths of a
// response served under a prefix.
type basePathWriter struct {
	http.ResponseWriter
	prefix      string
	wroteHeader bool
	// rootCookies are Set-Cookie values added after the rewrite, so they keep
	// the paths they were written with.
	rootCookies []string
}

// setRootCookie sets a cookie at its own path, outside the prefix, when the
// request is served under one: the only use is clearing a session cookie an
// install set at "/" before it moved under the prefix. It does nothing at
// the root, where the handler's own cookie already has that path.
func setRootCookie(ctx context.Context, c *http.Cookie) {
	if bw, ok := ctx.Value(basePathWriterKey{}).(*basePathWriter); ok {
		if v := c.String(); v != "" {
			bw.rootCookies = append(bw.rootCookies, v)
		}
	}
}

func (w *basePathWriter) rewrite() {
	if w.wroteHeader {
		return
	}
	w.wroteHeader = true
	hdr := w.Header()
	if loc := hdr.Get("Location"); loc != "" {
		hdr.Set("Location", underBasePath(w.prefix, loc))
	}
	cookies := hdr.Values("Set-Cookie")
	for i, c := range cookies {
		cookies[i] = cookiePathAttr.ReplaceAllStringFunc(c, func(m string) string {
			parts := cookiePathAttr.FindStringSubmatch(m)
			path := strings.TrimSpace(parts[2])
			if path == "/" {
				return parts[1] + w.prefix
			}
			return parts[1] + underBasePath(w.prefix, path)
		})
	}
	for _, c := range w.rootCookies {
		hdr.Add("Set-Cookie", c)
	}
}

// WriteHeader rewrites the headers, then writes them.
func (w *basePathWriter) WriteHeader(code int) {
	w.rewrite()
	w.ResponseWriter.WriteHeader(code)
}

// Write rewrites the headers when nothing wrote them yet, then writes b.
func (w *basePathWriter) Write(b []byte) (int, error) {
	w.rewrite()
	return w.ResponseWriter.Write(b)
}

// Flush flushes a streamed response (a live log tail).
func (w *basePathWriter) Flush() {
	w.rewrite()
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

// Hijack hands over the connection when the underlying writer can.
func (w *basePathWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	if hj, ok := w.ResponseWriter.(http.Hijacker); ok {
		return hj.Hijack()
	}
	return nil, nil, errors.New("hijack not supported")
}

// Unwrap gives http.ResponseController the underlying writer.
func (w *basePathWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
