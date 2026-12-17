package storage

import (
	"log/slog"

	"github.com/redis/go-redis/v9"
)

// unauthenticatedRedisMessage is the boot warning for a Redis reached with no
// password. Redis holds the XCom values and the live log tail of every tenant,
// and task pods run tenant code on the same network, so a Redis that answers
// without a password is readable and writable by any task that can reach it.
const unauthenticatedRedisMessage = "redis: the URL carries no password; Redis holds the XCom values and live logs of every tenant, " +
	"so any pod that reaches it, task pods included, can read and change them. Set a password (or an ACL user) in the URL, " +
	"and keep task pods from reaching Redis (Helm taskNetworkPolicy.extraExcept, or a NetworkPolicy on Redis)"

// RedisURLHasPassword reports whether the Redis URL gives a password, alone
// (`redis://:secret@host`) or with an ACL user (`redis://user:secret@host`).
// An empty or unparsable URL has none.
func RedisURLHasPassword(rawURL string) bool {
	if rawURL == "" {
		return false
	}
	opts, err := redis.ParseURL(rawURL)
	if err != nil {
		return false
	}
	return opts.Password != ""
}

// WarnUnauthenticatedRedis logs a warning at boot when the configured Redis
// is reached without a password. It never refuses to boot: a Redis on a
// private network the operator fenced off is a valid deployment.
func WarnUnauthenticatedRedis(opts RedisOptions, logger *slog.Logger) bool {
	if RedisURLHasPassword(opts.URL) {
		return false
	}
	logger.Warn(unauthenticatedRedisMessage)
	return true
}
