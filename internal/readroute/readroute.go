// Package readroute carries, on a context, whether its reads must go to the
// primary database rather than to a read replica (#2331). The API marks the
// requests that write, and storage's replica routing reads the mark.
package readroute

import "context"

type primaryKey struct{}

// Primary marks ctx so the reads made with it go to the primary, never to a
// replica: the reads of a request that writes, which must see its own write,
// and of a client that wrote a moment ago.
func Primary(ctx context.Context) context.Context {
	return context.WithValue(ctx, primaryKey{}, true)
}

// IsPrimary reports whether ctx was marked by Primary.
func IsPrimary(ctx context.Context) bool {
	v, ok := ctx.Value(primaryKey{}).(bool)
	return ok && v
}
