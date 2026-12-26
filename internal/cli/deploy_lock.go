package cli

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// lockDeployProject takes the deploy lock of the project folder dir and
// returns its release (#2819). A deploy compiles into <dir>/dag.json,
// rewrites it with the pushed digest, and writes and removes generated build
// files in dir, so two deploys from one folder at once (staging and prod in
// parallel, or --watch next to a manual deploy) could register each other's
// spec or delete each other's files. The second one is refused with a
// message that says why instead.
//
// The lock is a flock on a file under the user's cache directory named by a
// hash of the folder's resolved path, so it adds nothing to the project and
// one folder reached through two spellings is one lock. Without a cache
// directory (no HOME, as in some CI containers) the deploy goes on unlocked:
// the lock guards against a mistake, and refusing every deploy there would
// be worse.
func lockDeployProject(dir string) (func(), error) {
	resolved, err := resolvedDir(dir)
	if err != nil {
		return nil, fmt.Errorf("resolving %s: %w", dir, err)
	}
	f, ok := openDeployLock(resolved)
	if !ok {
		return func() {}, nil
	}
	release, err := flockFile(f, configLockExclusive, false)
	if errors.Is(err, errConfigLocked) {
		return nil, fmt.Errorf("another dexaflow deploy is running from %s (a parallel deploy, or a deploy --watch saving its redeploy); "+
			"deploys from one project folder share its dag.json and generated build files, so run them one after the other, "+
			"or from separate checkouts", dir)
	}
	return release, err
}

// openDeployLock opens the lock file of the folder at resolved under the
// user's cache directory, creating it; ok is false when there is no cache
// directory or it cannot be written.
func openDeployLock(resolved string) (f *os.File, ok bool) {
	cache, err := os.UserCacheDir()
	if err != nil {
		return nil, false
	}
	locks := filepath.Join(cache, "dexaflow", "deploy-locks")
	if os.MkdirAll(locks, 0o700) != nil {
		return nil, false
	}
	sum := sha256.Sum256([]byte(resolved))
	path := filepath.Join(locks, hex.EncodeToString(sum[:8])+".lock")
	f, err = os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600) //nolint:gosec // a hashed name under the user's own cache directory
	return f, err == nil
}
