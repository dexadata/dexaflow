package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"github.com/dexadata/dexaflow/internal/cli/httpclient"
	apiclient "github.com/dexadata/dexaflow/pkg/client"
)

// newDagsCommand groups DAG-management subcommands.
func newDagsCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "dags",
		Short: "Manage registered DAGs.",
	}
	cmd.AddCommand(newDagsListCommand())
	cmd.AddCommand(newDagsDeleteCommand())
	cmd.AddCommand(newDagsVersionsCommand())
	cmd.AddCommand(newDagsDbtManifestCommand())
	return cmd
}

// newDagsListCommand lists registered DAGs — the read counterpart to delete, so
// verifying a registration no longer means hitting /api/v2/dags by hand.
func newDagsListCommand() *cobra.Command {
	var serverURL, token string
	cmd := &cobra.Command{
		Use:   "list",
		Short: "List registered DAGs.",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			base, bearer, err := resolveServerToken(cmd, serverURL, token)
			if err != nil {
				return err
			}
			c, err := httpclient.NewAPI(base, bearer)
			if err != nil {
				return err
			}
			resp, err := c.ListDagsWithResponse(cmdContext(cmd), nil)
			if err != nil {
				return fmt.Errorf("listing DAGs: %w", err)
			}
			if resp.StatusCode() != http.StatusOK {
				return apiStatusError(resp.StatusCode(), resp.Body)
			}
			return printDagList(cmd.OutOrStdout(), resp.JSON200)
		},
	}
	cmd.Flags().StringVar(&serverURL, "server", "", "control plane base URL (default: config server_url)")
	cmd.Flags().StringVar(&token, "token", "", serverTokenFlagHelp)
	return cmd
}

// printDagList renders the DAG collection as an aligned table (DAG_ID, PAUSED,
// OWNERS), or a friendly line when nothing is registered.
func printDagList(w io.Writer, coll *apiclient.DAGCollection) error {
	if coll == nil || coll.Dags == nil || len(*coll.Dags) == 0 {
		_, err := fmt.Fprintln(w, "No DAGs registered.")
		return err
	}
	tw := tabwriter.NewWriter(w, 0, 2, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "DAG_ID\tPAUSED\tOWNERS"); err != nil {
		return err
	}
	for _, d := range *coll.Dags {
		id := ""
		if d.DagId != nil {
			id = *d.DagId
		}
		paused := "no"
		if d.IsPaused != nil && *d.IsPaused {
			paused = "yes"
		}
		owners := ""
		if d.Owners != nil {
			owners = strings.Join(*d.Owners, ",")
		}
		if _, err := fmt.Fprintf(tw, "%s\t%s\t%s\n", id, paused, owners); err != nil {
			return err
		}
	}
	return tw.Flush()
}

// newDagsDeleteCommand clears a DAG's history or deregisters it (ADR 0020).
func newDagsDeleteCommand() *cobra.Command {
	var serverURL, token string
	var deregister, keepSchedule, resetSchedule bool
	cmd := &cobra.Command{
		Use:   "delete <dag_id>",
		Short: "Clear a DAG's run history, or fully deregister it with --deregister.",
		Long: "By default this clears the DAG's run history (runs, task instances and XCom) but keeps " +
			"the DAG and its versions registered, the same as the UI's \"Clear Dag history\" action " +
			"(ADR 0020). The schedule then starts over: the latest slot runs again, or with catchup " +
			"the whole history from start_date, unless the server sets dag_clear_keeps_schedule. " +
			"--keep-schedule keeps the schedule's place, so it continues after the newest cleared run, " +
			"and --reset-schedule starts it over, whatever the server's setting. " +
			"With --deregister it removes the DAG artifact entirely.\n\n" +
			"Both refuse (409) while a task of the DAG is running: wait for it, or mark its run failed.\n\n" +
			"GitOps note: deregister is not permanent while the DAG's source still exists. " +
			"In production the next deploy that includes it re-registers it as a new version; under " +
			"`dexaflow lite` the watcher re-registers it on the next reload. To remove a DAG, remove " +
			"its source first: under `dexaflow lite` deleting the project folder is enough; in a cluster " +
			"pause it (`dexaflow sync <dir> --prune`), then deregister it.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			dagID := args[0]
			reset, ferr := resetScheduleFlags(deregister, keepSchedule, resetSchedule)
			if ferr != nil {
				return ferr
			}
			base, bearer, err := resolveServerToken(cmd, serverURL, token)
			if err != nil {
				return err
			}
			res, err := deleteDagWith(cmdContext(cmd), base, bearer, dagID, deregister, reset)
			if err != nil {
				return err
			}
			if res.status >= http.StatusMultipleChoices {
				return apiStatusError(res.status, []byte(res.body))
			}
			warnScheduleIgnored(cmd.ErrOrStderr(), reset, res.schedule)
			out := cmd.OutOrStdout()
			if deregister {
				if _, werr := fmt.Fprintf(out, "Deregistered %q (artifact removed).\n", dagID); werr != nil {
					return werr
				}
				_, werr := fmt.Fprintln(out, "Note: deregister is not permanent while the source exists — in prod the next "+
					"deploy re-registers it; under `dexaflow lite` the next reload does, unless you delete the file.")
				return werr
			}
			_, werr := fmt.Fprintf(out, "Cleared %q's run history (DAG still registered). Use --deregister to remove the artifact.\n", dagID)
			return werr
		},
	}
	cmd.Flags().StringVar(&serverURL, "server", "", "control plane base URL (default: config server_url)")
	cmd.Flags().StringVar(&token, "token", "", serverTokenFlagHelp)
	cmd.Flags().BoolVar(&deregister, "deregister", false, "remove the DAG artifact entirely, not just its run history")
	cmd.Flags().BoolVar(&keepSchedule, "keep-schedule", false, "keep the schedule's place: it continues after the newest cleared run instead of starting over")
	cmd.Flags().BoolVar(&resetSchedule, "reset-schedule", false, "start the schedule over, whatever the server's dag_clear_keeps_schedule")
	return cmd
}

// resetScheduleFlags turns --keep-schedule and --reset-schedule into the
// reset_schedule a history clear sends (#2872): nil when neither is given,
// so the server's setting decides. They exclude each other and --deregister,
// which always starts over.
func resetScheduleFlags(deregister, keep, reset bool) (*bool, error) {
	switch {
	case keep && reset:
		return nil, errors.New("--keep-schedule and --reset-schedule exclude each other")
	case deregister && (keep || reset):
		return nil, errors.New("--keep-schedule and --reset-schedule apply to a history clear; a deregister always starts the schedule over")
	case keep:
		return &[]bool{false}[0], nil
	case reset:
		return &[]bool{true}[0], nil
	}
	return nil, nil //nolint:nilnil // neither flag: the server decides
}

// deleteDag calls DELETE /api/v2/dags/{id}, adding ?deregister=true to remove the
// artifact rather than only clearing history (ADR 0020).
func deleteDag(ctx context.Context, serverURL, token, dagID string, deregister bool) (status int, body string, err error) {
	res, err := deleteDagWith(ctx, serverURL, token, dagID, deregister, nil)
	return res.status, res.body, err
}

// dagDeleteAnswer is the answer of DELETE /api/v2/dags/{dag_id}: its status
// and body, and the Dexaflow-Schedule header ("kept", "reset", or "" from a
// server before 0.6.4).
type dagDeleteAnswer struct {
	status         int
	body, schedule string
}

// warnScheduleIgnored warns on w when --keep-schedule or --reset-schedule
// was given and the server did not say what it did with the schedule: a
// server before 0.6.4 ignores reset_schedule and always starts over.
func warnScheduleIgnored(w io.Writer, reset *bool, schedule string) {
	if reset == nil || schedule != "" {
		return
	}
	what := "may not have kept the schedule's place"
	if *reset {
		what = "may not have started the schedule over on purpose"
	}
	//nolint:errcheck // advisory: the clear succeeded
	fmt.Fprintf(w, "warning: the server did not confirm the schedule flag (it may predate reset_schedule) and %s; a server before 0.6.4 always starts it over.\n", what)
}

// deleteDagWith is deleteDag that also sends reset_schedule when it is set,
// and returns the Dexaflow-Schedule answer.
func deleteDagWith(ctx context.Context, serverURL, token, dagID string, deregister bool, resetSchedule *bool) (dagDeleteAnswer, error) {
	u := strings.TrimRight(serverURL, "/") + "/api/v2/dags/" + url.PathEscape(dagID)
	switch {
	case deregister:
		u += "?deregister=true"
	case resetSchedule != nil:
		u += "?reset_schedule=" + strconv.FormatBool(*resetSchedule)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, u, http.NoBody)
	if err != nil {
		return dagDeleteAnswer{}, fmt.Errorf("building request: %w", err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := httpclient.NewHTTP(30 * time.Second).Do(req)
	if err != nil {
		return dagDeleteAnswer{}, fmt.Errorf("calling %s: %w", u, err)
	}
	ans := dagDeleteAnswer{status: resp.StatusCode, schedule: resp.Header.Get("Dexaflow-Schedule")}
	raw, readErr := io.ReadAll(resp.Body)
	closeErr := resp.Body.Close()
	if readErr != nil {
		return ans, fmt.Errorf("reading response: %w", readErr)
	}
	if closeErr != nil {
		return ans, fmt.Errorf("closing response: %w", closeErr)
	}
	ans.body = string(raw)
	return ans, nil
}
