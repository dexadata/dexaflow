package dispatch

import "context"

// attemptClaimKey keys the holder a dispatch records its claimed epoch in.
type attemptClaimKey struct{}

// attemptClaim holds the attempt epoch one dispatch claimed. It is written and
// read by the goroutine that runs the dispatch, so it needs no lock.
type attemptClaim struct {
	epoch int
	ok    bool
}

// WithAttemptClaim returns a context in which a dispatch records the attempt
// epoch its resolver claims (ADR 0051 amendment). The buffered dispatcher's
// worker reports a failed dispatch after Dispatch returned, and an operator's
// clear may have started a new attempt by then; the recorded epoch lets the
// failure write match the attempt it belongs to, so a late report never fails
// the new one (ClaimedAttemptEpoch, read by storage).
func WithAttemptClaim(ctx context.Context) context.Context {
	return context.WithValue(ctx, attemptClaimKey{}, &attemptClaim{})
}

// RecordClaimedAttemptEpoch records epoch as the attempt the dispatch running
// in ctx claimed. It does nothing when ctx did not ask for it.
func RecordClaimedAttemptEpoch(ctx context.Context, epoch int) {
	if c, ok := ctx.Value(attemptClaimKey{}).(*attemptClaim); ok {
		c.epoch, c.ok = epoch, true
	}
}

// ClaimedAttemptEpoch returns the epoch recorded in ctx, and false when no
// dispatch claimed one (none ran, or it failed before the claim). Without a
// claim a failure write keeps matching the task's active row, as before.
func ClaimedAttemptEpoch(ctx context.Context) (int, bool) {
	c, ok := ctx.Value(attemptClaimKey{}).(*attemptClaim)
	if !ok || !c.ok {
		return 0, false
	}
	return c.epoch, true
}
