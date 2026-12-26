package auth

import (
	"errors"
	"fmt"
	"path"
	"strings"
	"unicode"
)

// MaxDagIDPatterns bounds how many dag_ids one credential may carry.
const MaxDagIDPatterns = 50

// maxDagIDPatternLen bounds one pattern, as Airflow bounds a dag_id.
const maxDagIDPatternLen = 250

// ValidateDagIDPatterns checks the DAG limit of a deploy credential
// (User.DagIDs, #2817): each pattern is a path.Match pattern of a dag_id,
// such as "etl" or "team_a_*". An empty pattern, a malformed one, one with a
// slash or a space (no dag_id has them) and one that is only wildcards
// (which would limit nothing) are refused, so a typo never widens the
// credential to every DAG. No patterns at all is valid: no limit.
func ValidateDagIDPatterns(patterns []string) error {
	if len(patterns) > MaxDagIDPatterns {
		return fmt.Errorf("dag_ids: at most %d patterns, got %d", MaxDagIDPatterns, len(patterns))
	}
	for _, p := range patterns {
		if err := validateDagIDPattern(p); err != nil {
			return fmt.Errorf("dag_ids: %q %w", p, err)
		}
	}
	return nil
}

func validateDagIDPattern(p string) error {
	switch {
	case p == "":
		return errors.New("is empty")
	case len(p) > maxDagIDPatternLen:
		return fmt.Errorf("is longer than %d characters", maxDagIDPatternLen)
	case strings.ContainsFunc(p, func(r rune) bool { return r == '/' || unicode.IsSpace(r) || unicode.IsControl(r) }):
		return errors.New("has a slash or a space, which no dag_id has")
	}
	if _, err := path.Match(p, ""); err != nil {
		return errors.New("is not a valid pattern (path.Match: * ? [a-z] and \\ escapes)")
	}
	if matchesEveryDAG(p) {
		return errors.New("matches every DAG; leave dag_ids out for no limit")
	}
	return nil
}

// everyDAGProbes are dag_ids no limit that means something leaves out all
// of: one character of each kind a dag_id has, and a longer mixed one.
var everyDAGProbes = []string{"a", "Z", "0", "_", ".", "-", "a.b-c_9"}

// matchesEveryDAG reports whether a pattern matches every dag_id: one that
// takes every probe, such as *, ?* or a class broad enough. A pattern of ?
// alone matches only one-character ids, so it is not refused.
func matchesEveryDAG(p string) bool {
	for _, id := range everyDAGProbes {
		// A malformed pattern is refused by the check before this one.
		if ok, err := path.Match(p, id); err != nil || !ok {
			return false
		}
	}
	return true
}
