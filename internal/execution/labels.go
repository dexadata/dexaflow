package execution

import (
	"fmt"
	"strings"
)

// StagingClaimName is the deterministic PVC name for a run's staging volume. It
// must be stable across retries and clear+re-run so the same PVC is re-attached
// (ADR 0022), and DNS-safe.
func StagingClaimName(dagID, runID string) string {
	return fmt.Sprintf("leoflow-staging-%s-%s", SanitizeLabel(dagID), SanitizeLabel(runID))
}

// SanitizeLabel lowercases s and replaces every character a Kubernetes label
// value or DNS name does not allow with a dash, trimming dashes at the ends.
func SanitizeLabel(s string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(s) {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9', r == '-':
			b.WriteRune(r)
		default:
			b.WriteRune('-')
		}
	}
	return strings.Trim(b.String(), "-")
}
