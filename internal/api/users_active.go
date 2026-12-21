package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
)

// maxUserPatchBody caps a PATCH /api/v2/users/{user_id} body: a boolean, a
// password of at most auth.MaxPasswordBytes and a list of role names.
const maxUserPatchBody = 16 << 10

// UserUpdater changes accounts for the admin user API (#960, #2229). The store
// applies the change and records an audit entry per changed part
// (user.activate or user.deactivate, user.roles_set, user.password_set) in one
// transaction, with actorUserID as the acting admin. A user that is not in
// tenant is domain.ErrNotFound, an unknown role domain.ErrValidation, and a
// role or password change on a single sign-on user, or a change that leaves
// the tenant without an active admin, domain.ErrConflict.
type UserUpdater interface {
	UpdateUser(ctx context.Context, tenant, actorUserID, userID string, change domain.UserChange) (domain.User, error)
}

// patchUserBody is the PATCH /api/v2/users/{user_id} payload. At least one
// field is set; a role list replaces the user's roles.
type patchUserBody struct {
	IsActive *bool     `json:"is_active"`
	Roles    *[]string `json:"roles"`
	Password *string   `json:"password"`
}

// patchUserHandler serves PATCH /api/v2/users/{user_id}: it activates or
// deactivates an account of the caller's tenant, replaces a local account's
// roles, or sets its password. A deactivated user's sessions and API tokens
// stop working at their next request, because every request reloads the user
// and refuses an inactive one; a new password ends the user's sessions. An
// admin cannot deactivate their own account, and no change may leave the
// tenant without an active admin.
func patchUserHandler(store UserUpdater) gin.HandlerFunc {
	return func(c *gin.Context) {
		var body patchUserBody
		dec := json.NewDecoder(http.MaxBytesReader(c.Writer, c.Request.Body, maxUserPatchBody))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&body); err != nil || dec.More() || (body.IsActive == nil && body.Roles == nil && body.Password == nil) {
			AbortProblem(c, http.StatusBadRequest, "bad request",
				"the body must be a JSON object with is_active (true or false), roles (a list of role names) or password")
			return
		}
		if msg := patchUserBodyProblem(body); msg != "" {
			AbortProblem(c, http.StatusBadRequest, "bad request", msg)
			return
		}
		userID := c.Param("user_id")
		actorID := ""
		if actor, ok := UserFromContext(c); ok {
			actorID = actor.ID
		}
		if body.IsActive != nil && !*body.IsActive && actorID != "" && actorID == userID {
			AbortProblem(c, http.StatusConflict, "conflict", "you cannot deactivate your own account")
			return
		}
		user, err := store.UpdateUser(c.Request.Context(), tenantOf(c), actorID, userID,
			domain.UserChange{IsActive: body.IsActive, Roles: body.Roles, Password: body.Password})
		if err != nil {
			handleRepoError(c, err)
			return
		}
		c.JSON(http.StatusOK, toUserDTO(user))
	}
}

// patchUserBodyProblem checks the password and the role names, with the same
// password bounds as the create-user API.
func patchUserBodyProblem(body patchUserBody) string {
	if body.Password != nil {
		switch {
		case len(*body.Password) < minPasswordLength:
			return fmt.Sprintf("password must be at least %d characters", minPasswordLength)
		case len(*body.Password) > auth.MaxPasswordBytes:
			return fmt.Sprintf("password must be at most %d bytes", auth.MaxPasswordBytes)
		}
	}
	if body.Roles != nil {
		for _, r := range *body.Roles {
			if r == "" {
				return "a role name cannot be empty"
			}
		}
	}
	return ""
}
