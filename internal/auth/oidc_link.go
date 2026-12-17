package auth

import "errors"

// The reasons a link of an OIDC identity to an existing account by verified
// email is refused (#1166). The account is found by address alone, so each of
// them is a case where binding the identity would hand an IdP account more
// than a fresh login of its own would get.
var (
	// ErrLinkAmbiguous is returned when more than one account of the tenant
	// holds the address in some spelling: the link cannot know which is meant.
	ErrLinkAmbiguous = errors.New("more than one account holds this address")
	// ErrLinkInactive is returned when the account holding the address is
	// deactivated; a login must not bring it back.
	ErrLinkInactive = errors.New("the account holding this address is inactive")
	// ErrLinkAlreadyLinked is returned when the account already carries an OIDC
	// identity. Only that identity signs in to it; a second one never replaces it.
	ErrLinkAlreadyLinked = errors.New("the account holding this address already has an OIDC identity")
	// ErrLinkPrivileged is returned when the account is an administrator: a role
	// named admin, the admin action, or a write on users. Such accounts stay
	// local (break-glass) and are never claimed by an address match.
	ErrLinkPrivileged = errors.New("the account holding this address has administrative permissions")
)

// OIDCLinkResult describes an identity bound to an existing account.
type OIDCLinkResult struct {
	// User is the linked account, with the tenant name and its roles before the
	// login's role reconciliation replaces them.
	User *User
	// PasswordCleared reports whether the account had a local password, which
	// the link removed: from then on the identity provider is its only sign-in.
	PasswordCleared bool
	// TokensRevoked is how many live API tokens of the account the link
	// revoked. Its sessions end too (sessions_valid_after).
	TokensRevoked int64
}
