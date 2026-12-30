package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"text/tabwriter"

	"github.com/spf13/cobra"

	"github.com/dexadata/dexaflow/internal/domain"
	apiclient "github.com/dexadata/dexaflow/pkg/client"
)

// newAdminUndeclaredSecretsCommand builds `dexaflow admin dags
// undeclared-secrets`: the DAGs whose tasks receive no Variable or Connection
// under auth.secret_scoping: enforce because they declare none (#3070), read
// from each DAG's current version.
func newAdminUndeclaredSecretsCommand() *cobra.Command {
	var f adminFlags
	cmd := &cobra.Command{
		Use:   "undeclared-secrets [dag_id...]",
		Short: "List the tasks that receive no secrets under auth.secret_scoping: enforce because they declare none.",
		Long: "Reads the current version of every DAG (or of the DAGs named) and lists, per DAG and secret " +
			"kind, the tasks that declare no Variable or no Connection, on their own or through the DAG. " +
			"Under auth.secret_scoping: permissive those tasks receive the whole tenant vault of that kind; " +
			"under enforce, the cluster default since 0.7.0, they receive none of it. A task that reads no " +
			"secret of a kind needs no declaration; the secret.scope_warning events of the audit log name " +
			"the DAGs that did read the vault.",
		RunE: func(cmd *cobra.Command, args []string) error {
			c, _, err := adminClient(cmd, f)
			if err != nil {
				return err
			}
			_, err = listUndeclaredSecrets(cmdContext(cmd), cmd.OutOrStdout(), c, args)
			return err
		},
	}
	addAdminFlags(cmd, &f)
	return cmd
}

// listUndeclaredSecrets writes one tab-separated line per DAG and kind with
// tasks that declare nothing of the kind, and returns how many DAGs it listed.
// With no ids it reads every registered DAG.
func listUndeclaredSecrets(ctx context.Context, w io.Writer, c *apiclient.ClientWithResponses, ids []string) (int, error) {
	if len(ids) == 0 {
		all, err := listAllDagIDs(ctx, c)
		if err != nil {
			return 0, err
		}
		ids = all
	}
	var lines []string
	listed := 0
	for _, id := range ids {
		spec, err := currentSpec(ctx, c, id)
		if err != nil {
			return 0, err
		}
		found := false
		for _, kind := range []string{domain.SecretKindVariables, domain.SecretKindConnections} {
			if tasks := spec.UndeclaredTasks(kind); len(tasks) > 0 {
				lines = append(lines, id+"\t"+kind+"\t"+strings.Join(tasks, ", "))
				found = true
			}
		}
		if found {
			listed++
		}
	}
	if listed == 0 {
		return 0, writeLine(w, fmt.Sprintf("Every DAG declares the secrets of its tasks (%d read): nothing changes under auth.secret_scoping: enforce.", len(ids)))
	}
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	for _, l := range append([]string{"DAG\tKIND\tTASKS THAT DECLARE NONE"}, lines...) {
		if _, err := fmt.Fprintln(tw, l); err != nil {
			return 0, err
		}
	}
	if err := tw.Flush(); err != nil {
		return 0, err
	}
	return listed, writeLine(w, fmt.Sprintf("\n%d of %d DAGs have tasks that receive no secret of a kind under enforce. "+
		"Declare what each task reads in dexaflow.yaml (variables:, connections:), or keep auth.secret_scoping: permissive until they do.", listed, len(ids)))
}

// currentSpec reads the spec of dagID's current version.
func currentSpec(ctx context.Context, c *apiclient.ClientWithResponses, dagID string) (*domain.DAGSpec, error) {
	resp, err := c.GetDagSpecWithResponse(ctx, dagID)
	if err != nil {
		return nil, fmt.Errorf("reading the spec of %s: %w", dagID, err)
	}
	if resp.StatusCode() != http.StatusOK {
		return nil, fmt.Errorf("reading the spec of %s: %w", dagID, apiStatusError(resp.StatusCode(), resp.Body))
	}
	var spec domain.DAGSpec
	if err := json.Unmarshal(resp.Body, &spec); err != nil {
		return nil, fmt.Errorf("decoding the spec of %s: %w", dagID, err)
	}
	return &spec, nil
}
