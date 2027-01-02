package config

import (
	"fmt"
)

// LogsSection configures task log shipping.
type LogsSection struct {
	// Dir is the root directory for the disk log sink (the default backend).
	Dir string `mapstructure:"dir"`
	// Backend selects the durable task-log store: "disk" (default) writes files
	// under Dir; "s3" ships each attempt to an S3-compatible bucket (AWS S3,
	// MinIO, Ceph RGW); "gcs" ships to Google Cloud Storage via its native SDK.
	// Object storage is opt-in, Lite and every deployment that does not set this
	// keep the exact on-disk path unchanged.
	Backend string `mapstructure:"backend"`
	// PersistenceEnabled indicates whether the log sink storage is backed by
	// durable persistence (a PVC in Kubernetes or host disk in Lite). When false
	// with backend "disk", logs are kept in an ephemeral emptyDir and will not
	// survive a pod restart.
	PersistenceEnabled bool `mapstructure:"persistence_enabled"`
	// Sink configures the object-store backend; read only when Backend is "s3" or
	// "gcs".
	Sink ObjectLogSection `mapstructure:"sink"`
	// Tail configures the live-tail fan-out of task log lines.
	Tail LogTailSection `mapstructure:"tail"`
	// MaxBytesPerAttempt bounds the bytes one attempt's log stream stores
	// (#3076). The line that would cross it is replaced by a marker that names
	// this setting, and the rest of the attempt's output is not stored or
	// tailed. 512 MiB by default from 0.7.0; 0 bounds nothing.
	MaxBytesPerAttempt int64 `mapstructure:"max_bytes_per_attempt"`
	// MaxBytesPerSecond bounds the rate of one log stream, as a token bucket
	// that holds two seconds of it (#3076). A line over the rate is dropped,
	// never queued, so no other stream waits on it, and the next stored line
	// is preceded by a marker that counts what was dropped. 8 MiB per second
	// by default from 0.7.0; 0 bounds nothing.
	MaxBytesPerSecond int64 `mapstructure:"max_bytes_per_second"`
}

// Live-tail publish modes (logs.tail.publish).
const (
	// LogTailPublishAlways publishes every received log line for the live
	// tail as it arrives (the default until 0.6.0).
	LogTailPublishAlways = "always"
	// LogTailPublishOnDemand publishes only while a follower is subscribed,
	// probing at most once a second per log stream and replaying the lines
	// held since the last probe that found nobody. The default from 0.6.1
	// on a server with Redis (#2356).
	LogTailPublishOnDemand = "on_demand"
)

// LogTailSection configures the live-tail fan-out.
type LogTailSection struct {
	// Publish is "on_demand" (lines are published only while someone follows
	// the attempt; a new follower may see its first live lines up to about a
	// second late) or "always" (every line is published). Empty, the default
	// from 0.6.1, is on_demand on a server with Redis or a Cluster server
	// without it (the Postgres tail, #2733) and always in Lite, see OnDemand;
	// the default until 0.6.0 was always. The Postgres tail refuses always.
	// Bind via DEXAFLOW_LOGS_TAIL_PUBLISH (legacy LEOFLOW_LOGS_TAIL_PUBLISH).
	Publish string `mapstructure:"publish"`
	// ReplayBudgetBytes bounds what the on_demand gates of all log streams hold
	// for replay together (#1621). Each stream holds at most 1 MiB, so without
	// it a thousand silent streams can hold about 500 MiB; over the budget the
	// longest silent stream's held lines are dropped first: a follower that
	// subscribes later reads them from the stored log, and one already waiting
	// for them sees them only when it reloads the log. The default is 64 MiB from
	// 0.6.1 (#2356); 0 bounds nothing, the default until 0.6.0. Read only with
	// Publish "on_demand".
	ReplayBudgetBytes int64 `mapstructure:"replay_budget_bytes"`
}

// OnDemand reports whether the live tail publishes on demand: when Publish
// says so, or, unset, when the tail is shared between processes, through
// Redis (#2356) or Postgres (#2733). The in-process tailer of Lite publishes
// for next to nothing, and its subscribers' buffers are smaller than a replay
// burst, so Lite keeps publishing every line.
func (t LogTailSection) OnDemand(shared bool) bool {
	return t.Publish == LogTailPublishOnDemand || (t.Publish == "" && shared)
}

// PostgresTail reports whether the live tail runs on Postgres LISTEN/NOTIFY:
// a server on the Postgres datastore that is the Cluster edition or is split
// into api and scheduler processes (ADR 0117, #2733, #2735). A split process
// cannot keep the tail in its own memory: the scheduler receives the lines
// and an api process serves the follower. A single process outside the
// Cluster edition, such as Lite, keeps the in-process tailer.
func (c *ServerConfig) PostgresTail() bool {
	return c.PostgresDatastore() && (c.ClusterEdition() || c.Server.EffectiveRole() != RoleAll)
}

// SharedTail reports whether the live tail crosses processes, through Redis
// or Postgres, which makes on_demand the default publish mode.
func (c *ServerConfig) SharedTail() bool {
	return !c.PostgresDatastore() || c.PostgresTail()
}

// ObjectLogSection configures the object-store log backend for both the "s3" and
// "gcs" providers. Auth is keyless-first (ADR 0035): leave the credential fields
// empty to use the ambient chain, IRSA / instance profile for S3, GKE Workload
// Identity (ADC) for GCS. Static keys and credential files are a discouraged
// escape hatch for dev and clusters without an identity broker.
//
// Bucket and Prefix apply to both providers. Region, Endpoint, ForcePathStyle,
// AccessKeyID and SecretAccessKey are S3-only. CredentialsFile is GCS-only. A
// field set for the other provider is simply ignored.
type ObjectLogSection struct {
	// Bucket is the target bucket. Required when Backend is "s3" or "gcs".
	Bucket string `mapstructure:"bucket"`
	// Prefix is an optional key prefix under which attempt objects are laid out.
	Prefix string `mapstructure:"prefix"`
	// Region is the S3 store region (e.g. "us-east-1"). Required by AWS S3;
	// ignored by some S3-compatible stores. S3-only.
	Region string `mapstructure:"region"`
	// Endpoint overrides the S3 endpoint for S3-compatible stores (MinIO, Ceph
	// RGW). Empty uses the AWS default endpoint. S3-only, it is NOT the way to
	// reach GCS, which has its own keyless "gcs" backend.
	Endpoint string `mapstructure:"endpoint"`
	// ForcePathStyle uses path-style addressing (bucket in the path, not the
	// host). Required by MinIO and some S3-compatible stores. S3-only.
	ForcePathStyle bool `mapstructure:"force_path_style"`
	// AccessKeyID is a static S3 access key. Empty (recommended) uses the keyless
	// credential chain (ADR 0035). S3-only.
	AccessKeyID string `mapstructure:"access_key_id"`
	// SecretAccessKey pairs with AccessKeyID. Discouraged; prefer keyless. S3-only.
	SecretAccessKey string `mapstructure:"secret_access_key"`
	// CredentialsFile is a path to a GCS service-account JSON key. Empty
	// (recommended) uses Application Default Credentials, GKE Workload Identity
	// keyless. GCS-only.
	CredentialsFile string `mapstructure:"credentials_file"`
	// Layout selects how new attempts are written to the bucket: "single"
	// (default) keeps one object per attempt at {try}.log, rewritten on every
	// flush; "segmented" writes numbered segments under {try}.log.d/
	// ({try}.e{epoch}.log.d/ for a later execution of the try) so a flush
	// uploads only the open segment. Both layouts are always readable. Turn
	// segmented on only once every replica runs a version that reads it.
	Layout string `mapstructure:"layout"`
}

// AlertsSection guards the destinations of native on-failure alerts (#424).
// An alert's URL and headers come from a tenant's connection, so on a shared
// engine a tenant could otherwise point one at the control plane's own network:
// loopback, a private service, or the cloud metadata endpoint.
type AlertsSection struct {
	// BlockPrivateDestinations refuses alert requests to loopback, private,
	// link-local (including 169.254.169.254), shared, unspecified, multicast and
	// broadcast addresses. The check runs on the address actually dialed, after
	// DNS resolution and on every redirect, and the guarded client does not use
	// the proxy environment. Off by default, so an existing install that alerts
	// an in-cluster endpoint keeps working.
	BlockPrivateDestinations bool `mapstructure:"block_private_destinations"`
	// AllowedCIDRs exempts these ranges (CIDRs or single addresses) from the
	// block, e.g. an on-premises chat server. Validated at startup even while the
	// block is off, so a typo surfaces before anyone turns it on; applied only
	// while it is on.
	AllowedCIDRs []string `mapstructure:"allowed_cidrs"`
}

// validateLogs rejects an unknown logs.backend and requires a bucket when an
// object backend is selected, so a misconfigured object sink fails closed at
// boot instead of losing every task log to a nonexistent bucket. Empty and
// "disk" are always valid, the on-disk default is unaffected.
func (c *ServerConfig) validateLogs() error {
	switch c.Logs.Tail.Publish {
	case "", LogTailPublishAlways, LogTailPublishOnDemand:
	default:
		return fmt.Errorf(`unknown logs.tail.publish %q (want %q or %q)`, c.Logs.Tail.Publish, LogTailPublishAlways, LogTailPublishOnDemand)
	}
	if c.Logs.Tail.Publish == LogTailPublishAlways && c.PostgresTail() {
		return fmt.Errorf(`logs.tail.publish %q needs Redis: on the Postgres datastore every NOTIFY takes the database's commit lock, so the live tail publishes only while someone follows (leave it unset or set %q, ADR 0117)`, LogTailPublishAlways, LogTailPublishOnDemand)
	}
	if c.Logs.MaxBytesPerAttempt < 0 {
		return fmt.Errorf("logs.max_bytes_per_attempt must not be negative (got %d); 0 means no cap", c.Logs.MaxBytesPerAttempt)
	}
	if c.Logs.MaxBytesPerSecond < 0 {
		return fmt.Errorf("logs.max_bytes_per_second must not be negative (got %d); 0 means no rate limit", c.Logs.MaxBytesPerSecond)
	}
	if c.Logs.Tail.ReplayBudgetBytes < 0 {
		return fmt.Errorf("logs.tail.replay_budget_bytes must not be negative (got %d); 0 means no budget", c.Logs.Tail.ReplayBudgetBytes)
	}
	switch c.Logs.Backend {
	case "", "disk":
		return nil
	case "s3", "gcs":
		if c.Logs.Sink.Bucket == "" {
			return fmt.Errorf(`logs.sink.bucket is required when logs.backend is %q (set LEOFLOW_LOGS_SINK_BUCKET)`, c.Logs.Backend)
		}
		switch c.Logs.Sink.Layout {
		case "", "single", "segmented":
			return nil
		default:
			return fmt.Errorf(`unknown logs.sink.layout %q (want "single" or "segmented")`, c.Logs.Sink.Layout)
		}
	default:
		return fmt.Errorf(`unknown logs.backend %q (want "disk", "s3" or "gcs")`, c.Logs.Backend)
	}
}
