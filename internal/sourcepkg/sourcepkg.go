// Package sourcepkg builds, checks and extracts the source package of a
// source-mode version (ADR 0125): a gzip compressed tar of the DAG source and
// the local modules and data files beside it, shipped base64 encoded in the
// version's spec and in the task pod's annotation.
//
// The bytes come from whoever may deploy to a tenant, and the task namespace
// is shared, so the same checks run when the server registers a version and
// when the agent extracts it: regular files only (no links, devices,
// directories or other entries), clean relative paths from a small character
// set, no two paths that differ only by case, and caps on the file count,
// each file's size and the total size, counted on the bytes read and never on
// what a header claims. Extraction writes through an os.Root, so no path can
// leave the directory even if a check had a hole.
package sourcepkg

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// Limits of a package. Fixed, not knobs: the encoded cap bounds what a
// package can carry, and the others bound what its decompression can cost.
const (
	// MaxEncodedBytes caps the base64 package, which travels in a pod
	// annotation: domain.MaxSourceModeBytes, the cap of a single file source,
	// repeated here because the agent links this package and not the domain
	// (a test keeps the two equal).
	MaxEncodedBytes = 128 << 10
	// MaxFiles caps the files a package holds.
	MaxFiles = 1000
	// MaxFileBytes caps one file, decompressed.
	MaxFileBytes = 4 << 20
	// MaxTotalBytes caps all the files together, decompressed.
	MaxTotalBytes = 16 << 20
	// MaxPathBytes caps one path.
	MaxPathBytes = 255
)

// File is one file of a package: its slash path relative to the package root
// and its content.
type File struct {
	Path string
	Data []byte
}

// Build returns the package of files: a deterministic tar (sorted paths,
// mode 0644, owner 0, modification time 0) compressed with a gzip header
// that names no file and no time, so the same files always give the same
// bytes and the same version. It refuses a file Check would refuse.
func Build(files []File) ([]byte, error) {
	sorted := append([]File(nil), files...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Path < sorted[j].Path })
	if len(sorted) > MaxFiles {
		return nil, fmt.Errorf("source package: %d files, over the %d file limit", len(sorted), MaxFiles)
	}
	var buf bytes.Buffer
	zw, err := gzip.NewWriterLevel(&buf, gzip.BestCompression)
	if err != nil {
		return nil, fmt.Errorf("source package: %w", err)
	}
	tw := tar.NewWriter(zw)
	seen := pathSet{}
	var total int64
	for _, f := range sorted {
		if perr := seen.add(f.Path); perr != nil {
			return nil, perr
		}
		size := int64(len(f.Data))
		if size > MaxFileBytes {
			return nil, fmt.Errorf("source package: %s is %d bytes, over the %d byte limit for one file", f.Path, size, MaxFileBytes)
		}
		if total += size; total > MaxTotalBytes {
			return nil, fmt.Errorf("source package: the files total over %d bytes", MaxTotalBytes)
		}
		hdr := &tar.Header{Typeflag: tar.TypeReg, Name: f.Path, Mode: 0o644, Size: size, ModTime: time.Unix(0, 0), Format: tar.FormatPAX}
		if werr := tw.WriteHeader(hdr); werr != nil {
			return nil, fmt.Errorf("source package: %s: %w", f.Path, werr)
		}
		if _, werr := tw.Write(f.Data); werr != nil {
			return nil, fmt.Errorf("source package: %s: %w", f.Path, werr)
		}
	}
	if err := tw.Close(); err != nil {
		return nil, fmt.Errorf("source package: %w", err)
	}
	if err := zw.Close(); err != nil {
		return nil, fmt.Errorf("source package: %w", err)
	}
	return buf.Bytes(), nil
}

// CheckDigest refuses data whose hex SHA-256 is not want.
func CheckDigest(data []byte, want string) error {
	sum := sha256.Sum256(data)
	if got := hex.EncodeToString(sum[:]); got != want {
		return fmt.Errorf("source package: SHA-256 is %s, the version says %q", got, want)
	}
	return nil
}

// Check reads the package data and returns its files, refusing anything
// Extract would refuse.
func Check(data []byte) ([]File, error) {
	var files []File
	err := walk(data, func(name string, r io.Reader) error {
		content, rerr := io.ReadAll(r)
		if rerr != nil {
			return rerr
		}
		files = append(files, File{Path: name, Data: content})
		return nil
	})
	return files, err
}

// Extract writes the files of the package data under dir, which must exist,
// files read only (0444) and directories 0755. It refuses the whole package
// on the first entry Check would refuse, and writes through an os.Root on
// dir, so no entry can be written outside it.
func Extract(data []byte, dir string) error {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return fmt.Errorf("source package: %w", err)
	}
	defer root.Close() //nolint:errcheck // read-only handle on the directory
	return walk(data, func(name string, r io.Reader) error {
		if parent := path.Dir(name); parent != "." {
			if merr := root.MkdirAll(filepath.FromSlash(parent), 0o755); merr != nil {
				return merr
			}
		}
		f, oerr := root.OpenFile(filepath.FromSlash(name), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o444)
		if oerr != nil {
			return oerr
		}
		if _, cerr := io.Copy(f, r); cerr != nil {
			_ = f.Close() //nolint:errcheck // the copy error is the one reported
			return cerr
		}
		return f.Close()
	})
}

// walk calls fn for every file of the package data with a reader of its
// content, after checking the entry, and checks the caps on the bytes fn
// reads.
func walk(data []byte, fn func(name string, r io.Reader) error) error {
	zr, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("source package: not gzip: %w", err)
	}
	zr.Multistream(false)
	tr := tar.NewReader(zr)
	seen := pathSet{}
	var total int64
	for count := 0; ; count++ {
		hdr, herr := tr.Next()
		if errors.Is(herr, io.EOF) {
			return nil
		}
		if herr != nil {
			return fmt.Errorf("source package: reading the tar: %w", herr)
		}
		if count >= MaxFiles {
			return fmt.Errorf("source package: over the %d file limit", MaxFiles)
		}
		if hdr.Typeflag != tar.TypeReg {
			return fmt.Errorf("source package: %s is not a regular file (tar type %q); a package holds regular files only", printable(hdr.Name), hdr.Typeflag)
		}
		if perr := seen.add(hdr.Name); perr != nil {
			return perr
		}
		left := min(int64(MaxFileBytes), MaxTotalBytes-total)
		counted := &countingReader{r: io.LimitReader(tr, left+1)}
		if ferr := fn(hdr.Name, counted); ferr != nil {
			return fmt.Errorf("source package: %s: %w", hdr.Name, ferr)
		}
		if counted.n > left {
			return fmt.Errorf("source package: %s goes over the %d byte limit for one file or %d bytes in all", hdr.Name, MaxFileBytes, MaxTotalBytes)
		}
		// fn may stop early: the rest of the entry still counts.
		rest, cerr := io.Copy(io.Discard, io.LimitReader(tr, left+1-counted.n))
		if cerr != nil {
			return fmt.Errorf("source package: %s: %w", hdr.Name, cerr)
		}
		if counted.n+rest > left {
			return fmt.Errorf("source package: %s goes over the %d byte limit for one file or %d bytes in all", hdr.Name, MaxFileBytes, MaxTotalBytes)
		}
		total += counted.n + rest
	}
}

// countingReader counts the bytes read through it.
type countingReader struct {
	r io.Reader
	n int64
}

// Read implements io.Reader.
func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

// pathSet holds the paths of a package, folded to lower case, so that two
// paths that name one file on a case-insensitive filesystem are refused.
type pathSet map[string]bool

// add checks name (CheckPath) and refuses it if the set holds it, or a path
// that differs from it only by case, or a file where name needs a directory
// or the other way around.
func (s pathSet) add(name string) error {
	if err := CheckPath(name); err != nil {
		return err
	}
	folded := strings.ToLower(name)
	if s[folded] {
		return fmt.Errorf("source package: %s is in the package twice (paths are compared without case)", name)
	}
	for dir := path.Dir(folded); dir != "."; dir = path.Dir(dir) {
		if s[dir] {
			return fmt.Errorf("source package: %s is under %s, which is a file", name, dir)
		}
		s[dir+"/"] = true
	}
	if s[folded+"/"] {
		return fmt.Errorf("source package: %s is a file and a directory", name)
	}
	s[folded] = true
	return nil
}

// CheckPath refuses a package path that is not a clean relative slash path
// (fs.ValidPath: no leading slash, no "." or ".." element, no empty element)
// of at most MaxPathBytes made of ASCII letters, digits and . _ - + = @ and
// the slash. A narrow set on purpose: no backslash, colon, control
// character or non-ASCII letter that one filesystem reads differently from
// another.
func CheckPath(name string) error {
	if name == "" || len(name) > MaxPathBytes {
		return fmt.Errorf("source package: path %q is empty or longer than %d bytes", printable(name), MaxPathBytes)
	}
	if !fs.ValidPath(name) || name == "." {
		return fmt.Errorf("source package: path %q is not a clean relative path", printable(name))
	}
	for _, r := range name {
		if !pathRune(r) {
			return fmt.Errorf("source package: path %q holds %q; package paths use ASCII letters, digits and . _ - + = @ /", printable(name), r)
		}
	}
	return nil
}

// pathRune reports whether r may appear in a package path.
func pathRune(r rune) bool {
	switch {
	case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		return true
	}
	return strings.ContainsRune("._-+=@/", r)
}

// printable bounds and quotes-safe s for an error message.
func printable(s string) string {
	const maxShown = 80
	if len(s) > maxShown {
		s = s[:maxShown] + "..."
	}
	return strings.ToValidUTF8(s, "?")
}
