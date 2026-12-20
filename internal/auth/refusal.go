package auth

import "errors"

// The reasons a password sign-in is refused (#655). They are for the server
// log and the audit trail only: the client is told "invalid credentials"
// whatever the reason, so an attacker cannot tell an unknown address from a
// wrong password.
const (
	// LoginUnknownUser: no user of the tenant has that address.
	LoginUnknownUser = "unknown_user"
	// LoginUserInactive: the user exists and is deactivated.
	LoginUserInactive = "user_inactive"
	// LoginNoPassword: the user signs in through single sign-on and has no
	// password.
	LoginNoPassword = "sso_only_user"
	// LoginWrongPassword: the password does not match.
	LoginWrongPassword = "wrong_password"
)

// loginRefusal is a refused password sign-in carrying its reason. It matches
// ErrInvalidCredentials, so every caller that tests for that keeps working.
type loginRefusal struct{ reason string }

// Error is ErrInvalidCredentials' text and the reason.
func (e loginRefusal) Error() string { return ErrInvalidCredentials.Error() + ": " + e.reason }

// Is makes a refusal match ErrInvalidCredentials.
func (e loginRefusal) Is(target error) bool { return target == ErrInvalidCredentials }

// RefuseLogin is ErrInvalidCredentials carrying reason, one of the Login*
// constants, for the server log and audit trail.
func RefuseLogin(reason string) error { return loginRefusal{reason: reason} }

// LoginRefusalReason is the reason RefuseLogin attached to err, or "" when it
// carries none.
func LoginRefusalReason(err error) string {
	var r loginRefusal
	if errors.As(err, &r) {
		return r.reason
	}
	return ""
}

// ErrUserInactive is joined with ErrInvalidToken when a valid token's user
// has been deactivated since it was issued (#655).
var ErrUserInactive = errors.New("the token's user is inactive")

// ErrAPITokenRevoked is joined with ErrInvalidToken when an API token was
// revoked (#655).
var ErrAPITokenRevoked = errors.New("the api token was revoked")

// ErrAPITokenExpired is joined with ErrInvalidToken when an API token is past
// its expiry (#655).
var ErrAPITokenExpired = errors.New("the api token expired")

// ErrAPITokenTenantMismatch is joined with ErrInvalidToken when an API
// token's owner is now in another tenant than the token was created in
// (#655).
var ErrAPITokenTenantMismatch = errors.New("the api token's owner is in another tenant")

// ErrSessionRevoked is joined with ErrInvalidToken when a valid token's
// session began before its user's sign-out cutoff (#655).
var ErrSessionRevoked = errors.New("the token's session was revoked")
