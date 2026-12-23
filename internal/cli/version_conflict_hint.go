package cli

import (
	"fmt"
	"net/http"
	"strings"
)

// labelOrigin records where a DAG version label came from, so a 409 on
// register can say which way out applies.
type labelOrigin int

const (
	// labelUnknown is a dag.json compiled elsewhere (`dexaflow push`).
	labelUnknown labelOrigin = iota
	// labelExplicit is a label the caller passed with --dag-version.
	labelExplicit
	// labelDefault is the content-derived default label (defaultDAGVersion).
	labelDefault
)

const conflictPreamble = "hint: version %q of this DAG is already registered with different content, and versions are immutable.\n"

// versionConflictHint turns the bare 409 the control plane answers when a
// version label is reused with different content into the way out. Versions
// are immutable and an identical spec is a no-op, so a 409 always means the
// same label with something different in it.
//
// With the default label, derived from the DAG's inputs, the hashed inputs
// cannot differ; what differs is the image, rebuilt to a new digest, or a file
// the hash does not cover. With an explicit
// --dag-version, the label was reused. Every other error passes through.
func versionConflictHint(err error, label string, origin labelOrigin) error {
	if err == nil || !strings.Contains(err.Error(), "server returned 409") {
		return err
	}
	// A 409 about something else than the label (#2830).
	if strings.Contains(err.Error(), "was deleted while this version was being registered") {
		return err
	}
	var why string
	switch origin {
	case labelExplicit:
		why = "      The label came from --dag-version: pass a new --dag-version or omit it, so the label is derived from the DAG's content."
	case labelDefault:
		why = "      The default label is derived from the DAG's inputs, so the hashed inputs are unchanged: either the image was rebuilt to a new digest,\n" +
			"      or the DAG reads files outside its source and include_paths (add them to include_paths). To register anyway, pass a new --dag-version."
	default:
		why = "      If the label came from --dag-version, compile again with a new --dag-version or omit it, so the label is derived from the DAG's content.\n" +
			"      With the default label the sources are unchanged and the image was rebuilt to a new digest: the registered version already runs these sources."
	}
	return fmt.Errorf("%w\n"+conflictPreamble+"%s", err, label, why)
}

// currentVersionHeader is the header of the register's 409 that says another
// deploy made a version current after this one read it (#2816); its value is
// that version's label.
const currentVersionHeader = "Dexaflow-Current-Version"

// movedCurrentVersion returns the label current now when status and header
// are the 409 of a register whose expected current version moved.
func movedCurrentVersion(status int, header http.Header) (string, bool) {
	if status != http.StatusConflict {
		return "", false
	}
	values, ok := header[http.CanonicalHeaderKey(currentVersionHeader)]
	if !ok || len(values) == 0 {
		return "", false
	}
	return values[0], true
}

// overtakenError is the error of a deploy refused because another deploy
// made current, between this one's check and its register, the version
// labeled current: nothing was registered, and it says how to deploy again.
func overtakenError(dagID, label, current string, cause error) error {
	if current == "" {
		current = "none"
	}
	return fmt.Errorf("%w\nhint: another deploy of %s made version %s current while this one built %s, so this deploy registered nothing and left that one current.\n"+
		"      If this checkout is the newer one, deploy again: the check then reads %s as current. --force registers it without the check", cause, dagID, current, label, current)
}
