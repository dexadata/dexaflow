// Package sourcecheck holds what a server and a CLI do with a version's
// source package (ADR 0125) on top of sourcepkg: its spec form, decoding and
// the register's checks. It is apart from internal/domain, which links no
// other package of the module, and from sourcepkg, which the agent links
// without the domain.
package sourcecheck

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/sourcepkg"
)

// Encode returns the spec form of the package data built by
// sourcepkg.Build for a DAG source named entry: its format, entry, the hex
// SHA-256 of data and data base64 encoded (ADR 0125).
func Encode(entry string, data []byte) *domain.SourcePackage {
	sum := sha256.Sum256(data)
	return &domain.SourcePackage{Format: domain.SourcePackageFormat, Entry: entry, SHA256: hex.EncodeToString(sum[:]), Data: base64.StdEncoding.EncodeToString(data)}
}

// Decode returns the bytes of package p after checking the format, the
// encoded size against domain.MaxSourceModeBytes and the digest.
func Decode(p *domain.SourcePackage) ([]byte, error) {
	if p.Format != domain.SourcePackageFormat {
		return nil, fmt.Errorf("source package: format %q is not %q", p.Format, domain.SourcePackageFormat)
	}
	if n := len(p.Data); n > domain.MaxSourceModeBytes {
		return nil, fmt.Errorf("source package: %d bytes encoded, over the %d byte limit; build an image instead", n, domain.MaxSourceModeBytes)
	}
	data, err := base64.StdEncoding.DecodeString(p.Data)
	if err != nil {
		return nil, fmt.Errorf("source package: data is not base64: %w", err)
	}
	return data, sourcepkg.CheckDigest(data, p.SHA256)
}

// CheckSpec is the register's check of a version's source package
// (ADR 0125), nil for a version without one. A package runs only in source
// mode, on the runtime image modeImage, and only while the operator turned
// packages on (packagesOn, execution.source_mode.packages): a server that
// would run the task without its files refuses the version instead. The
// package must decode, pass sourcepkg.Check (the checks the agent runs before
// it extracts), and hold its Entry, a .py file at its root, with exactly the
// spec's Source, so the Code view shows what runs. previous lists the
// runtime images a version registered before a switch may still name
// (execution.source_mode.previous_images): making such a version current
// again, a rollback, takes its package as dispatch does.
func CheckSpec(spec *domain.DAGSpec, modeImage string, packagesOn bool, previous ...string) error {
	p := spec.SourcePackage
	if p == nil {
		return nil
	}
	if modeImage == "" || (spec.Image != modeImage && !slices.Contains(previous, spec.Image)) {
		return fmt.Errorf("source package: DAG %q carries a source package, which runs only in source mode on the runtime image; deploy it in source mode or build an image", spec.DagID)
	}
	if !packagesOn {
		return fmt.Errorf("source package: DAG %q carries a source package, but this server does not run them (execution.source_mode.packages is off); build an image, or ask the operator to turn packages on", spec.DagID)
	}
	if strings.Contains(p.Entry, "/") || !strings.HasSuffix(p.Entry, ".py") || sourcepkg.CheckPath(p.Entry) != nil {
		return fmt.Errorf("source package: entry %q is not a .py file at the package root", strings.ToValidUTF8(p.Entry, "?"))
	}
	data, err := Decode(p)
	if err != nil {
		return err
	}
	files, err := sourcepkg.Check(data)
	if err != nil {
		return err
	}
	for _, f := range files {
		if f.Path == p.Entry {
			if string(f.Data) != spec.Source {
				return fmt.Errorf("source package: %s in the package is not the version's source", p.Entry)
			}
			return nil
		}
	}
	return fmt.Errorf("source package: the package does not hold its entry %s", p.Entry)
}
