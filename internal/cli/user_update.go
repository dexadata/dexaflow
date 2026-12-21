package cli

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"

	"github.com/dexadata/dexaflow/internal/cli/httpclient"

	"github.com/spf13/cobra"

	apiclient "github.com/dexadata/dexaflow/pkg/client"
)

// userPageSize is how many users one page of the email lookup asks for.
const userPageSize = 100

// updateUserFlags holds the flags of `dexaflow auth update-user`.
type updateUserFlags struct {
	serverURL, token, id, email, password string
	passwordStdin, noRoles                bool
	activate, deactivate                  bool
	roles                                 []string
}

// newUpdateUserCommand builds `dexaflow auth update-user` (#2229): it changes
// an account of the caller's tenant through PATCH /api/v2/users/{user_id}, as
// an admin. The user is named by --id or --email; --role (repeatable) or
// --no-roles replace its roles, --activate or --deactivate set whether it can
// sign in, and --password or --password-stdin set its password.
func newUpdateUserCommand() *cobra.Command {
	var f updateUserFlags
	cmd := &cobra.Command{
		Use:   "update-user",
		Short: "Change a user's roles, password or active state (admin only).",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			body, err := f.request(cmd)
			if err != nil {
				return err
			}
			server, token, err := resolveServerToken(cmd, f.serverURL, f.token)
			if err != nil {
				return err
			}
			c, err := httpclient.NewAPI(server, token)
			if err != nil {
				return err
			}
			ctx := cmdContext(cmd)
			id := f.id
			if id == "" {
				if id, err = findUserID(ctx, c, f.email); err != nil {
					return err
				}
			}
			updated, err := patchUser(ctx, c, id, body)
			if err != nil {
				return err
			}
			state := "active"
			if !updated.IsActive {
				state = "inactive"
			}
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "Updated user %s (id %s, roles %s, %s)\n",
				updated.Email, updated.Id, rolesOrNone(updated.Roles), state)
			return err
		},
	}
	fl := cmd.Flags()
	fl.StringVar(&f.serverURL, "server", "", "control plane base URL, over --target (default: the target in use, then server_url from the config file)")
	fl.StringVar(&f.token, "token", os.Getenv("LEOFLOW_TOKEN"), "admin JWT bearer token (default: config token)")
	fl.StringVar(&f.id, "id", "", "id of the user to change")
	fl.StringVar(&f.email, "email", "", "email of the user to change, instead of --id")
	fl.StringArrayVar(&f.roles, "role", nil, "role the user ends up with (repeatable); replaces every role it has")
	fl.BoolVar(&f.noRoles, "no-roles", false, "remove every role of the user")
	fl.BoolVar(&f.activate, "activate", false, "let the user sign in again")
	fl.BoolVar(&f.deactivate, "deactivate", false, "stop the user's access: its sessions and API tokens end")
	fl.StringVar(&f.password, "password", "", "new password; ends the user's sessions")
	fl.BoolVar(&f.passwordStdin, "password-stdin", false, "read the new password from stdin instead of --password (avoids ps/shell-history exposure)")
	cmd.MarkFlagsMutuallyExclusive("id", "email")
	cmd.MarkFlagsMutuallyExclusive("role", "no-roles")
	cmd.MarkFlagsMutuallyExclusive("activate", "deactivate")
	cmd.MarkFlagsMutuallyExclusive("password", "password-stdin")
	return cmd
}

// request turns the flags into the PATCH body, refusing a call that names no
// user or changes nothing.
func (f *updateUserFlags) request(cmd *cobra.Command) (apiclient.PatchUserRequest, error) {
	var body apiclient.PatchUserRequest
	if f.id == "" && f.email == "" {
		return body, errors.New("name the user with --id or --email")
	}
	switch {
	case f.noRoles:
		body.Roles = &[]string{}
	case len(f.roles) > 0:
		roles := append([]string{}, f.roles...)
		body.Roles = &roles
	}
	switch {
	case f.activate:
		body.IsActive = boolptrCLI(true)
	case f.deactivate:
		body.IsActive = boolptrCLI(false)
	}
	if f.password != "" || f.passwordStdin {
		pw, err := resolvePassword(cmd, f.password, f.passwordStdin)
		if err != nil {
			return body, err
		}
		if pw == "" {
			return body, errors.New("the new password is empty")
		}
		body.Password = &pw
	}
	if body.Roles == nil && body.IsActive == nil && body.Password == nil {
		return body, errors.New("nothing to change: give --role, --no-roles, --activate, --deactivate, --password or --password-stdin")
	}
	return body, nil
}

// findUserID resolves an email to a user id through the user list, comparing
// addresses without case like the server does.
func findUserID(ctx context.Context, c *apiclient.ClientWithResponses, email string) (string, error) {
	limit, offset := apiclient.Limit(userPageSize), 0
	for {
		off := offset
		resp, err := c.ListUsersWithResponse(ctx, &apiclient.ListUsersParams{Limit: &limit, Offset: &off})
		if err != nil {
			return "", fmt.Errorf("listing users: %w", err)
		}
		if resp.StatusCode() != http.StatusOK || resp.JSON200 == nil {
			return "", apiStatusError(resp.StatusCode(), resp.Body)
		}
		var page []apiclient.UserListItem
		if resp.JSON200.Users != nil {
			page = *resp.JSON200.Users
		}
		for _, u := range page {
			if strings.EqualFold(u.Email, email) {
				return u.Id, nil
			}
		}
		offset += len(page)
		if len(page) < userPageSize || (resp.JSON200.TotalEntries != nil && offset >= *resp.JSON200.TotalEntries) {
			return "", fmt.Errorf("no user with email %s in your tenant", email)
		}
	}
}

// patchUser sends the change and returns the user as it now is.
func patchUser(ctx context.Context, c *apiclient.ClientWithResponses, id string, body apiclient.PatchUserRequest) (apiclient.User, error) {
	resp, err := c.PatchUserWithResponse(ctx, id, body)
	if err != nil {
		return apiclient.User{}, fmt.Errorf("changing user %s: %w", id, err)
	}
	if resp.StatusCode() != http.StatusOK {
		return apiclient.User{}, apiStatusError(resp.StatusCode(), resp.Body)
	}
	if resp.JSON200 == nil {
		return apiclient.User{}, errors.New("server returned no user")
	}
	return *resp.JSON200, nil
}

func boolptrCLI(b bool) *bool { return &b }
