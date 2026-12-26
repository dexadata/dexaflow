package sourcepkg

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// rawPackage writes hdrs (with their content) into a gzip compressed tar as
// they are, so a test can build what Build never would.
func rawPackage(t *testing.T, entries ...rawEntry) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	tw := tar.NewWriter(zw)
	for _, e := range entries {
		if e.hdr.Size == 0 && e.hdr.Typeflag == tar.TypeReg {
			e.hdr.Size = int64(len(e.data))
		}
		if err := tw.WriteHeader(e.hdr); err != nil {
			t.Fatalf("header %s: %v", e.hdr.Name, err)
		}
		if len(e.data) > 0 {
			if _, err := tw.Write(e.data); err != nil {
				t.Fatalf("write %s: %v", e.hdr.Name, err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

type rawEntry struct {
	hdr  *tar.Header
	data []byte
}

func reg(name, content string) rawEntry {
	return rawEntry{hdr: &tar.Header{Typeflag: tar.TypeReg, Name: name, Mode: 0o644}, data: []byte(content)}
}

func projectFiles() []File {
	return []File{
		{Path: "dag.py", Data: []byte("from lib.transform import clean\n")},
		{Path: "lib/__init__.py", Data: nil},
		{Path: "lib/transform.py", Data: []byte("def clean(x):\n    return x\n")},
		{Path: "sql/orders.sql", Data: []byte("select 1\n")},
	}
}

func TestBuildCheckExtractRoundTrip(t *testing.T) {
	data, err := Build(projectFiles())
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	files, err := Check(data)
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	if len(files) != 4 || files[0].Path != "dag.py" || files[3].Path != "sql/orders.sql" {
		t.Fatalf("Check files = %+v", files)
	}
	dir := t.TempDir()
	if xerr := Extract(data, dir); xerr != nil {
		t.Fatalf("Extract: %v", xerr)
	}
	got, err := os.ReadFile(filepath.Join(dir, "lib", "transform.py"))
	if err != nil || string(got) != "def clean(x):\n    return x\n" {
		t.Fatalf("lib/transform.py = %q, %v", got, err)
	}
	info, err := os.Stat(filepath.Join(dir, "sql", "orders.sql"))
	if err != nil {
		t.Fatal(err)
	}
	if perm := info.Mode().Perm(); perm != 0o444 {
		t.Errorf("extracted file mode = %o, want 0444", perm)
	}
}

func TestBuildIsDeterministic(t *testing.T) {
	a, err := Build(projectFiles())
	if err != nil {
		t.Fatal(err)
	}
	reversed := projectFiles()
	for i, j := 0, len(reversed)-1; i < j; i, j = i+1, j-1 {
		reversed[i], reversed[j] = reversed[j], reversed[i]
	}
	b, err := Build(reversed)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(a, b) {
		t.Fatal("the same files in another order built different bytes")
	}
	zr, err := gzip.NewReader(bytes.NewReader(a))
	if err != nil {
		t.Fatal(err)
	}
	if zr.Name != "" || !zr.ModTime.IsZero() {
		t.Errorf("gzip header names %q at %v, want neither", zr.Name, zr.ModTime)
	}
}

func TestCheckRefusesUnsafeEntries(t *testing.T) {
	cases := map[string][]rawEntry{
		"symlink":       {{hdr: &tar.Header{Typeflag: tar.TypeSymlink, Name: "evil", Linkname: "/etc/passwd"}}},
		"hardlink":      {reg("a.py", "x"), {hdr: &tar.Header{Typeflag: tar.TypeLink, Name: "b.py", Linkname: "a.py"}}},
		"directory":     {{hdr: &tar.Header{Typeflag: tar.TypeDir, Name: "lib/", Mode: 0o755}}},
		"char device":   {{hdr: &tar.Header{Typeflag: tar.TypeChar, Name: "tty", Devmajor: 5}}},
		"fifo":          {{hdr: &tar.Header{Typeflag: tar.TypeFifo, Name: "pipe"}}},
		"dot dot":       {reg("../escape.py", "x")},
		"inner dot dot": {reg("lib/../../escape.py", "x")},
		"absolute":      {reg("/etc/cron.d/x", "x")},
		"backslash":     {reg(`lib\..\x.py`, "x")},
		"colon":         {reg("c:x.py", "x")},
		"non ascii":     {reg("caf\u00e9.py", "x")},
		"empty element": {reg("lib//x.py", "x")},
		"duplicate":     {reg("a.py", "x"), reg("a.py", "y")},
		"case clash":    {reg("Lib.py", "x"), reg("lib.py", "y")},
		"file and dir":  {reg("lib", "x"), reg("lib/x.py", "y")},
		"dir and file":  {reg("lib/x.py", "y"), reg("lib", "x")},
		"long path":     {reg(strings.Repeat("a", MaxPathBytes+1), "x")},
	}
	for name, entries := range cases {
		t.Run(name, func(t *testing.T) {
			data := rawPackage(t, entries...)
			if _, err := Check(data); err == nil {
				t.Fatal("Check accepted it")
			}
			dir := t.TempDir()
			if err := Extract(data, dir); err == nil {
				t.Fatal("Extract accepted it")
			}
		})
	}
}

func TestExtractWritesNothingOutsideDir(t *testing.T) {
	parent := t.TempDir()
	dir := filepath.Join(parent, "pkg")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	data := rawPackage(t, reg("ok.py", "x"), reg("../escape.py", "x"))
	if err := Extract(data, dir); err == nil {
		t.Fatal("Extract accepted a .. path")
	}
	if _, err := os.Stat(filepath.Join(parent, "escape.py")); !os.IsNotExist(err) {
		t.Fatalf("escape.py was written beside the package dir: %v", err)
	}
}

func TestCheckCapsFilesAndSizes(t *testing.T) {
	t.Run("file count", func(t *testing.T) {
		entries := make([]rawEntry, 0, MaxFiles+1)
		for i := range MaxFiles + 1 {
			entries = append(entries, reg("f"+strings.Repeat("x", i%7)+"_"+itoa(i)+".txt", ""))
		}
		if _, err := Check(rawPackage(t, entries...)); err == nil || !strings.Contains(err.Error(), "file limit") {
			t.Fatalf("Check = %v, want the file limit", err)
		}
	})
	t.Run("one file", func(t *testing.T) {
		big := strings.Repeat("a", MaxFileBytes+1)
		if _, err := Check(rawPackage(t, reg("big.txt", big))); err == nil || !strings.Contains(err.Error(), "byte limit") {
			t.Fatalf("Check = %v, want the byte limit", err)
		}
	})
	t.Run("total", func(t *testing.T) {
		chunk := strings.Repeat("a", MaxFileBytes)
		entries := make([]rawEntry, 0, MaxTotalBytes/MaxFileBytes+1)
		for i := range MaxTotalBytes/MaxFileBytes + 1 {
			entries = append(entries, reg("part"+itoa(i)+".txt", chunk))
		}
		if _, err := Check(rawPackage(t, entries...)); err == nil || !strings.Contains(err.Error(), "in all") {
			t.Fatalf("Check = %v, want the total limit", err)
		}
	})
	t.Run("not gzip", func(t *testing.T) {
		if _, err := Check([]byte("plain text")); err == nil {
			t.Fatal("Check accepted bytes that are not gzip")
		}
	})
}

func TestBuildRefusesWhatCheckRefuses(t *testing.T) {
	for name, files := range map[string][]File{
		"dot dot":    {{Path: "../x.py"}},
		"case clash": {{Path: "A.py"}, {Path: "a.py"}},
		"too big":    {{Path: "big.txt", Data: make([]byte, MaxFileBytes+1)}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := Build(files); err == nil {
				t.Fatal("Build accepted it")
			}
		})
	}
}

func itoa(i int) string {
	const digits = "0123456789"
	if i < 10 {
		return digits[i : i+1]
	}
	return itoa(i/10) + digits[i%10:i%10+1]
}
