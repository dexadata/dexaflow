package auth

import "github.com/golang-jwt/jwt/v5"

// hmacKeys is what an HS256 token is checked against: the secret that signs
// new tokens and, while a rotation is under way, the previous secrets that
// only verify (auth.jwt.previous_secrets, #2689). A token signed with a
// previous secret is accepted, and a renewal re-signs it with the current one.
type hmacKeys struct {
	current  []byte
	previous [][]byte
}

// newHMACKeys builds the keys for secret and the verify-only previous ones,
// skipping an empty entry and one equal to secret.
func newHMACKeys(secret string, previous []string) hmacKeys {
	k := hmacKeys{current: []byte(secret)}
	for _, p := range previous {
		if p != "" && p != secret {
			k.previous = append(k.previous, []byte(p))
		}
	}
	return k
}

// keyfunc returns the current secret alone, or the current secret then the
// previous ones as a key set the parser tries in order.
func (k hmacKeys) keyfunc(*jwt.Token) (any, error) {
	if len(k.previous) == 0 {
		return k.current, nil
	}
	set := jwt.VerificationKeySet{Keys: make([]jwt.VerificationKey, 0, 1+len(k.previous))}
	set.Keys = append(set.Keys, k.current)
	for _, p := range k.previous {
		set.Keys = append(set.Keys, p)
	}
	return set, nil
}

// AcceptPreviousSecrets lets the authenticator verify user and agent tokens
// signed with any of secrets, besides its own secret, which still signs every
// token it mints. Call it before the authenticator serves; it is for a secret
// rotation (auth.jwt.previous_secrets).
func (a *JWTAuthenticator) AcceptPreviousSecrets(secrets []string) {
	a.previous = newHMACKeys(string(a.secret), secrets).previous
}

// verifyKey is the keyfunc of every token the authenticator verifies.
func (a *JWTAuthenticator) verifyKey(t *jwt.Token) (any, error) {
	return hmacKeys{current: a.secret, previous: a.previous}.keyfunc(t)
}
