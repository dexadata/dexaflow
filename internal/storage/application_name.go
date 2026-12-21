package storage

import (
	"context"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dexadata/dexaflow/internal/version"
)

// Session names (ADR 0113, section 6).
//
// Every pool of this release names its sessions with the release and the
// capabilities it handles, dexaflow/<release>;caps=<cap>[,<cap>...], so the
// callback gate can tell, from pg_stat_activity, that a session of an older
// release is still connected: the previous release never writes the replica
// registry, so without this a rolling upgrade would open the gate while old
// replicas still serve. A fenced leader's sessions keep their
// dexaflow-leader/<term> name (ADR 0106) and carry the capabilities after it.
// An application_name the database URL sets is kept after the marker as
// ;app=<name>, and the whole name is cut to the 63 bytes Postgres keeps, so
// the marker, which comes first, always survives.

// SessionCapabilities is the capability list this release's sessions carry.
const SessionCapabilities = CapabilityDagCallbacks

// capsMarker is the part of a session name that lists its capabilities.
const capsMarker = ";caps=" + SessionCapabilities

// maxApplicationName is the longest application_name Postgres keeps
// (NAMEDATALEN - 1); a longer one is cut by the server.
const maxApplicationName = 63

// maxReleaseInName bounds the release in a session name, so a long build
// string cannot push the capabilities out of it.
const maxReleaseInName = 24

// sessionApplicationName is the application_name of a session of this
// release, keeping dsnName, the one the database URL sets, after the marker.
func sessionApplicationName(dsnName string) string {
	release := version.Get().Version
	if len(release) > maxReleaseInName {
		release = release[:maxReleaseInName]
	}
	name := "dexaflow/" + release + capsMarker
	if dsnName != "" && !strings.Contains(dsnName, capsMarker) {
		name += ";app=" + dsnName
	}
	return truncateName(name)
}

// leaderApplicationName is the application_name of a fenced leader's session
// tagged with term.
func leaderApplicationName(term string) string {
	return truncateName("dexaflow-leader/" + term + capsMarker)
}

// truncateName cuts name to the bytes Postgres keeps, on a rune boundary.
func truncateName(name string) string {
	if len(name) <= maxApplicationName {
		return name
	}
	cut := maxApplicationName
	for cut > 0 && !utf8RuneStart(name[cut]) {
		cut--
	}
	return name[:cut]
}

// utf8RuneStart reports whether b starts a UTF-8 sequence.
func utf8RuneStart(b byte) bool { return b&0xC0 != 0x80 }

// nameSessions sets the application_name of every session pc opens.
func nameSessions(pc *pgxpool.Config) {
	params := pc.ConnConfig.RuntimeParams
	params["application_name"] = sessionApplicationName(params["application_name"])
}

// ConnectSession opens one connection to dsn named as a session of this
// release (sessionApplicationName), for a tool of this release that holds a
// session outside a pool, such as the key-migration lock `dexaflow lite`
// keeps while it runs. Unnamed, such a session reads to the callback gate as
// a replica of an older release and keeps DAG-level callbacks from running.
func ConnectSession(ctx context.Context, dsn string) (*pgx.Conn, error) {
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parsing the database URL: %w", err)
	}
	cfg.RuntimeParams["application_name"] = sessionApplicationName(cfg.RuntimeParams["application_name"])
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connecting to the database: %w", err)
	}
	return conn, nil
}
