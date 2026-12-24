package cli

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// registerRetryWaits are the waits before each retry of a register (#2820):
// three retries over about seven seconds, enough for a control plane replica
// to be replaced during a rolling restart.
var registerRetryWaits = []time.Duration{time.Second, 2 * time.Second, 4 * time.Second}

// retryableRegisterStatus reports whether a register answered status may
// be sent again: a gateway error (502, 503, 504) is a proxy or a restarting
// replica, not the server's verdict on the spec.
func retryableRegisterStatus(status int) bool {
	return status == http.StatusBadGateway || status == http.StatusServiceUnavailable || status == http.StatusGatewayTimeout
}

// postVersionRetrying is postVersion retried after each of waits (nil is
// registerRetryWaits) while the attempt got no answer or a gateway error.
// Sending the register again is safe: the server answers 200 for a spec it
// already holds. retried is true when an attempt after the first answered.
// A canceled ctx ends the retries with the last attempt's result.
func postVersionRetrying(ctx context.Context, p versionPost, waits []time.Duration) (status int, header http.Header, body []byte, retried bool, err error) {
	if waits == nil {
		waits = registerRetryWaits
	}
	for attempt := 0; ; attempt++ {
		status, header, body, err = postVersion(ctx, p)
		retried = attempt > 0
		if !retryableRegisterAttempt(status, err) || attempt == len(waits) || ctx.Err() != nil {
			return status, header, body, retried, err
		}
		select {
		case <-ctx.Done():
			return status, header, body, retried, err
		case <-time.After(waits[attempt]):
		}
	}
}

// retryableRegisterAttempt reports whether an attempt that answered status
// (0 for none) with err may be sent again: a gateway error, or a request
// that got no answer because the connection failed or timed out. An answer
// the server gave, a request that could not be built and a certificate
// error do not heal in seconds.
func retryableRegisterAttempt(status int, err error) bool {
	if status != 0 {
		return retryableRegisterStatus(status)
	}
	if err == nil {
		return false
	}
	var ue *url.Error
	if !errors.As(err, &ue) || ue.Op == "parse" {
		return false
	}
	var (
		unknownAuthority x509.UnknownAuthorityError
		invalid          x509.CertificateInvalidError
		hostname         x509.HostnameError
		verification     *tls.CertificateVerificationError
	)
	return !errors.As(err, &unknownAuthority) && !errors.As(err, &invalid) &&
		!errors.As(err, &hostname) && !errors.As(err, &verification)
}

// versionLanded reports whether the version labeled label is the DAG's
// current version with the image digestRef: what a register whose answer
// was lost or refused by a gateway left behind when it committed. A version
// list without images (an Airflow-shaped server) is judged by the label
// alone, which is content-addressed by default. Any read that fails counts
// as not landed.
func versionLanded(ctx context.Context, serverURL, token, dagID, label, digestRef string) bool {
	if dagID == "" || label == "" {
		return false
	}
	base := strings.TrimRight(serverURL, "/") + "/api/v2/dags/" + url.PathEscape(dagID)
	var details struct {
		BundleVersion *string `json:"bundle_version"`
	}
	if getJSON(ctx, base+"/details", token, &details) != nil || details.BundleVersion == nil || *details.BundleVersion != label {
		return false
	}
	versions, err := listRegisteredVersions(base, func(u string, page any) (bool, error) {
		if gerr := getJSON(ctx, u, token, page); gerr != nil {
			return false, gerr
		}
		return true, nil
	})
	if err != nil {
		return false
	}
	want := digestOf(digestRef)
	for _, v := range versions {
		if v.Label == label {
			return v.Image == "" || want == "" || digestOf(v.Image) == want
		}
	}
	return false
}

// landedResult is the result of a register that failed to answer but whose
// version is current (versionLanded): the deploy succeeded.
// The dbt manifest is stored with the version as after any register; the
// register's own answer (its warnings, the pause state, the links) was lost.
func landedResult(ctx context.Context, out io.Writer, r registerRequest, dagID string) (deployResult, error) {
	uploadDbtManifests(ctx, r.warn, r.serverURL, r.token, dagID, r.output, []byte(fmt.Sprintf(`{"version":%q}`, r.version)))
	res := deployResult{DagID: dagID, Version: r.version, Image: r.digestRef, Digest: digestOf(r.digestRef), Status: deployStatusRegistered}
	_, err := fmt.Fprintf(out, "Deployed %s -> %s\n  image %s\n  registered version %s (the register got no clean answer, but the version is current on the server)\n",
		dagID, r.serverURL, r.digestRef, r.version)
	return res, err
}

// sendRegister posts the register with retries (postVersionRetrying). landed
// is true when no attempt got a clean answer (no answer, or a gateway error
// after the last retry), or a retry was refused with a 409, but the version
// is current with this digest
// (versionLanded): the register committed. A retry answered 200 ("already
// registered") whose version is current is an earlier attempt's register
// whose answer was lost, so its status reads as 201.
func sendRegister(ctx context.Context, r registerRequest, dagID string, post versionPost) (status int, header http.Header, raw []byte, landed bool, err error) {
	status, header, raw, retried, err := postVersionRetrying(ctx, post, r.retryWaits)
	if err != nil || retryableRegisterStatus(status) {
		return status, header, raw, versionLanded(ctx, r.serverURL, r.token, dagID, r.version, r.digestRef), err
	}
	// A server without the expected-current check (before 0.6.4) can refuse
	// the retry of a register that already committed with a 409.
	if retried && status == http.StatusConflict && versionLanded(ctx, r.serverURL, r.token, dagID, r.version, r.digestRef) {
		return status, header, raw, true, nil
	}
	if retried && status == http.StatusOK && versionLanded(ctx, r.serverURL, r.token, dagID, r.version, r.digestRef) {
		status = http.StatusCreated
	}
	return status, header, raw, false, nil
}
