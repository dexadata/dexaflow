package domain

import "time"

// User is a control-plane account as returned by the admin user-management API.
// It never carries the password or its hash — those are write-only. Roles is the
// full set of role names the user holds: the list path aggregates every role
// grant, and the create path echoes back the roles it granted (empty when none
// were requested).
type User struct {
	ID        string
	Email     string
	Roles     []string
	IsActive  bool
	CreatedAt time.Time
}

// UserChange is what an admin changes on an account through PATCH
// /api/v2/users/{user_id} (#2229). A nil field stays as it is. Roles replaces
// the whole set (an empty set removes every role) and, like Password, applies
// to a local password account only.
type UserChange struct {
	IsActive *bool
	Roles    *[]string
	Password *string
}
