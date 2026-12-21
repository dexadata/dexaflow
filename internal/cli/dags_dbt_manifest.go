package cli

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/dexadata/dexaflow/internal/cli/httpclient"
)

// newDagsDbtManifestCommand exports the dbt manifest.json stored with a
// version of a DAG (ADR 0112, #570), the deployed state dbt's Slim CI diffs
// against.
func newDagsDbtManifestCommand() *cobra.Command {
	var serverURL, token, version, group, output string
	var keepGzip bool
	cmd := &cobra.Command{
		Use:   "dbt-manifest <dag_id>",
		Short: "Export the dbt manifest.json a DAG version was compiled from.",
		Long: "Export the dbt manifest.json a version of a DAG was compiled from, the current version by default. " +
			"It is the deployed state dbt's Slim CI compares against:\n\n" +
			"  dexaflow dags dbt-manifest shop -o prod-state/manifest.json\n" +
			"  dbt build --select state:modified+ --defer --state prod-state\n\n" +
			"A DAG that embeds several dbt_group projects has one manifest per group; name it with --group. " +
			"The manifest is stored by push and deploy from 0.6.1 on; a version pushed before has none.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			base, bearer, err := resolveServerToken(cmd, serverURL, token)
			if err != nil {
				return err
			}
			gz, err := fetchDbtManifest(cmd, base, bearer, args[0], version, group)
			if err != nil {
				return err
			}
			data := gz
			if !keepGzip {
				if data, err = gunzip(gz); err != nil {
					return fmt.Errorf("decompressing the manifest: %w", err)
				}
			}
			if output == "" || output == "-" {
				_, err = cmd.OutOrStdout().Write(data)
				return err
			}
			if werr := os.WriteFile(output, data, 0o600); werr != nil {
				return fmt.Errorf("writing %s: %w", output, werr)
			}
			_, err = fmt.Fprintf(cmd.ErrOrStderr(), "wrote %s\n", output)
			return err
		},
	}
	cmd.Flags().StringVar(&serverURL, "server", "", "control plane base URL (default: config server_url)")
	cmd.Flags().StringVar(&token, "token", os.Getenv("LEOFLOW_TOKEN"), "JWT bearer token (default: config token)")
	cmd.Flags().StringVar(&version, "version", "", "DAG version (default: the current one)")
	cmd.Flags().StringVar(&group, "group", "", "dbt_group whose manifest to export, when the DAG embeds several")
	cmd.Flags().StringVarP(&output, "output", "o", "", "file to write (default: stdout)")
	cmd.Flags().BoolVar(&keepGzip, "gzip", false, "write the manifest gzip-compressed, as stored")
	return cmd
}

func fetchDbtManifest(cmd *cobra.Command, base, bearer, dagID, version, group string) ([]byte, error) {
	q := url.Values{}
	if version != "" {
		q.Set("version", version)
	}
	if group != "" {
		q.Set("group", group)
	}
	u := strings.TrimRight(base, "/") + "/api/v2/dags/" + url.PathEscape(dagID) + "/dbtManifest"
	if len(q) > 0 {
		u += "?" + q.Encode()
	}
	req, err := http.NewRequestWithContext(cmdContext(cmd), http.MethodGet, u, http.NoBody)
	if err != nil {
		return nil, err
	}
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	resp, err := httpclient.NewHTTP(2 * time.Minute).Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetching the dbt manifest: %w", err)
	}
	defer func() { _ = resp.Body.Close() }() //nolint:errcheck // read-only
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("reading the dbt manifest: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, apiStatusError(resp.StatusCode, body)
	}
	return body, nil
}

func gunzip(gz []byte) ([]byte, error) {
	zr, err := gzip.NewReader(bytes.NewReader(gz))
	if err != nil {
		return nil, err
	}
	return io.ReadAll(zr)
}
