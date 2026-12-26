package cli

import (
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// flakyRegisterServer is a control plane whose register answers are scripted
// (#2820): answers[i] is the status of the i-th POST, and a POST past the
// script gets the last one. commitOn is the POST (counted from 1) that stores
// the version, whatever it answers; 0 never stores it. After the commit the
// details say the version is current and the versions list holds it with
// image.
type flakyRegisterServer struct {
	mu       sync.Mutex
	answers  []int
	commitOn int
	image    string
	posts    int
	landed   bool
	// manifests counts the dbt manifest PUTs, by version.
	manifests map[string]int
}

func (s *flakyRegisterServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/api/v2/dags/etl/versions":
		_, _ = io.Copy(io.Discard, r.Body)
		s.posts++
		status := s.answers[min(s.posts, len(s.answers))-1]
		if s.posts == s.commitOn {
			s.landed = true
		}
		if status == 0 {
			// Drop the connection with no answer, as a timeout after the
			// commit looks to the client.
			hj, _ := w.(http.Hijacker)
			conn, _, _ := hj.Hijack()
			_ = conn.Close()
			return
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, `{"spec_hash":"h"}`)
	case r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/dbtManifest"):
		_, _ = io.Copy(io.Discard, r.Body)
		if s.manifests == nil {
			s.manifests = map[string]int{}
		}
		s.manifests[strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/v2/dags/etl/versions/"), "/dbtManifest")]++
		w.WriteHeader(http.StatusNoContent)
	case r.URL.Path == "/api/v2/dags/etl/details":
		if !s.landed {
			_, _ = io.WriteString(w, `{"bundle_version":"v0"}`)
			return
		}
		_, _ = io.WriteString(w, `{"bundle_version":"v1"}`)
	case r.URL.Path == "/api/v2/dags/etl/dagVersions":
		if !s.landed {
			_, _ = io.WriteString(w, `{"dag_versions":[],"total_entries":0}`)
			return
		}
		_, _ = fmt.Fprintf(w, `{"dag_versions":[{"bundle_version":"v1","version_number":1,"image":%q}],"total_entries":1}`, s.image)
	default:
		http.NotFound(w, r)
	}
}

func retryRegister(t *testing.T, s *flakyRegisterServer) (deployResult, string, error) {
	t.Helper()
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	out := filepath.Join(t.TempDir(), "dag.json")
	if err := os.WriteFile(out, []byte(pushSpec), 0o600); err != nil {
		t.Fatal(err)
	}
	var sb strings.Builder
	res, err := registerDeployedDAG(context.Background(), &sb, registerRequest{serverURL: srv.URL, token: "tok", output: out,
		digestRef: s.image, version: "v1", origin: labelDefault, warn: io.Discard,
		retryWaits: []time.Duration{time.Millisecond, time.Millisecond, time.Millisecond}})
	return res, sb.String(), err
}

// TestRegisterRetriesAGatewayError: a 503 during a rolling restart is retried
// and the deploy succeeds on the next answer.
func TestRegisterRetriesAGatewayError(t *testing.T) {
	t.Parallel()
	s := &flakyRegisterServer{answers: []int{http.StatusServiceUnavailable, http.StatusBadGateway, http.StatusCreated}, commitOn: 3, image: "r@sha256:a"}
	res, out, err := retryRegister(t, s)
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	if s.posts != 3 || res.Status != deployStatusRegistered || !strings.Contains(out, "Deployed etl") {
		t.Errorf("posts %d, result %+v, output %q; want 3 posts and a registered deploy", s.posts, res, out)
	}
}

// TestRegisterLostAnswerThenAlreadyRegisteredIsADeploy: the first register
// commits but its answer is lost; the retry gets 200 (the server already has
// this exact spec), and since the version is now current that is this
// deploy's register, not the "nothing new was registered" warning.
func TestRegisterLostAnswerThenAlreadyRegisteredIsADeploy(t *testing.T) {
	t.Parallel()
	s := &flakyRegisterServer{answers: []int{0, http.StatusOK}, commitOn: 1, image: "r@sha256:a"}
	res, out, err := retryRegister(t, s)
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	if res.Status != deployStatusRegistered || strings.Contains(out, "nothing new was registered") || !strings.Contains(out, "Deployed etl") {
		t.Errorf("result %+v, output %q; want the earlier attempt's register reported as the deploy", res, out)
	}
}

// TestRegisterFailedButLandedIsADeploy: every attempt fails, but the version
// is current with this digest, so the deploy reports success.
func TestRegisterFailedButLandedIsADeploy(t *testing.T) {
	t.Parallel()
	s := &flakyRegisterServer{answers: []int{http.StatusGatewayTimeout}, commitOn: 1, image: "r@sha256:a"}
	res, out, err := retryRegister(t, s)
	if err != nil {
		t.Fatalf("register: %v (output %q)", err, out)
	}
	if s.posts != 4 || res.Status != deployStatusRegistered || !strings.Contains(out, "Deployed etl") {
		t.Errorf("posts %d, result %+v, output %q; want 4 posts and the landed version reported", s.posts, res, out)
	}
}

// TestRegisterFailedAndNotLandedFails: every attempt fails and the version is
// not there, so the deploy fails with the last answer.
func TestRegisterFailedAndNotLandedFails(t *testing.T) {
	t.Parallel()
	s := &flakyRegisterServer{answers: []int{http.StatusServiceUnavailable}, image: "r@sha256:a"}
	_, _, err := retryRegister(t, s)
	if err == nil || !strings.Contains(err.Error(), "503") {
		t.Fatalf("err = %v, want the 503", err)
	}
	if s.posts != 4 {
		t.Errorf("posts = %d, want 4 (one try and three retries)", s.posts)
	}
}

// TestRegisterDoesNotRetryARefusal: a 4xx or a 500 is the server's answer,
// not a transient, and is not sent again.
func TestRegisterDoesNotRetryARefusal(t *testing.T) {
	t.Parallel()
	for _, status := range []int{http.StatusBadRequest, http.StatusConflict, http.StatusInternalServerError} {
		s := &flakyRegisterServer{answers: []int{status}, image: "r@sha256:a"}
		if _, _, err := retryRegister(t, s); err == nil {
			t.Errorf("%d: want an error", status)
		}
		if s.posts != 1 {
			t.Errorf("%d: posts = %d, want 1", status, s.posts)
		}
	}
}

// TestRegisterLandedNeedsTheSameDigest: a current version with the same label
// but another image is not this deploy's register.
func TestRegisterLandedNeedsTheSameDigest(t *testing.T) {
	t.Parallel()
	s := &flakyRegisterServer{answers: []int{http.StatusServiceUnavailable}, commitOn: 1, image: "r@sha256:other"}
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	s.posts = 1
	s.landed = true
	if versionLanded(context.Background(), srv.URL, "tok", "etl", "v1", "r@sha256:a") {
		t.Error("a version with another image must not count as landed")
	}
	if !versionLanded(context.Background(), srv.URL, "tok", "etl", "v1", "r@sha256:other") {
		t.Error("the same label and image is landed")
	}
}

// TestRegisterLandedStillStoresTheDbtManifest: a register that landed with
// no clean answer still stores the dbt manifest with its version, as a
// register that answered does.
func TestRegisterLandedStillStoresTheDbtManifest(t *testing.T) {
	t.Parallel()
	s := &flakyRegisterServer{answers: []int{http.StatusGatewayTimeout}, commitOn: 1, image: "r@sha256:a"}
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	dir := t.TempDir()
	out := filepath.Join(dir, "dag.json")
	if err := os.WriteFile(out, []byte(pushSpec), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "dag"+dbtManifestInfix+".json.gz"), []byte("gz"), 0o600); err != nil {
		t.Fatal(err)
	}
	var sb strings.Builder
	if _, err := registerDeployedDAG(context.Background(), &sb, registerRequest{serverURL: srv.URL, token: "tok", output: out,
		digestRef: s.image, version: "v1", origin: labelDefault, warn: io.Discard,
		retryWaits: []time.Duration{time.Millisecond, time.Millisecond, time.Millisecond}}); err != nil {
		t.Fatalf("register: %v (output %q)", err, sb.String())
	}
	if s.manifests["v1"] != 1 {
		t.Errorf("manifest PUTs %v; want one for v1", s.manifests)
	}
}

// TestRegisterRetryAnswered409ButLandedIsADeploy: an older server answers a
// retry of a register that already committed with a 409; when the version is
// current with this digest, that is this deploy's register.
func TestRegisterRetryAnswered409ButLandedIsADeploy(t *testing.T) {
	t.Parallel()
	s := &flakyRegisterServer{answers: []int{0, http.StatusConflict}, commitOn: 1, image: "r@sha256:a"}
	res, out, err := retryRegister(t, s)
	if err != nil {
		t.Fatalf("register: %v (output %q)", err, out)
	}
	if res.Status != deployStatusRegistered || !strings.Contains(out, "Deployed etl") {
		t.Errorf("result %+v, output %q; want the landed register reported as the deploy", res, out)
	}
	// A 409 to the first attempt is the server's verdict, not a lost answer.
	s = &flakyRegisterServer{answers: []int{http.StatusConflict}, commitOn: 1, image: "r@sha256:a"}
	if _, _, err := retryRegister(t, s); err == nil {
		t.Error("a 409 to the first attempt must stay an error")
	}
}

// TestRegisterDoesNotRetryACertificateError: a TLS failure does not heal in
// seconds, so the register is not sent again.
func TestRegisterDoesNotRetryACertificateError(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	conns := 0
	srv := httptest.NewUnstartedServer(http.NotFoundHandler())
	srv.Config.ConnState = func(_ net.Conn, st http.ConnState) {
		if st == http.StateNew {
			mu.Lock()
			conns++
			mu.Unlock()
		}
	}
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.StartTLS()
	t.Cleanup(srv.Close)
	_, _, _, _, err := postVersionRetrying(context.Background(), versionPost{serverURL: srv.URL, dagID: "etl", spec: []byte(pushSpec)},
		[]time.Duration{time.Millisecond, time.Millisecond, time.Millisecond})
	if err == nil {
		t.Fatal("want the certificate error")
	}
	mu.Lock()
	defer mu.Unlock()
	if conns != 1 {
		t.Errorf("connections = %d, want 1 (no retry of a certificate error)", conns)
	}
}
