package cli

import (
	"context"
	"fmt"

	"github.com/spf13/cobra"
	"github.com/vesahyp/clavesa/internal/service"
)

// newCredentialConnectGoogleCmd is `clavesa credential connect-google`:
// a browser consent that stores a google-oauth credential for a
// search-console source. Same service calls as the UI's Connect Google
// button (ADR-015).
func newCredentialConnectGoogleCmd() *cobra.Command {
	var store string
	var noBrowser bool
	var in service.GoogleClientInput
	cmd := &cobra.Command{
		Use:   "connect-google <name>",
		Short: "Connect a Google account for Search Console (browser consent)",
		Long: `Connect a Google account and store its refresh token as a
google-oauth credential, for a search-console source.

The OAuth client is a Desktop app client (Google Cloud console,
Credentials, Create OAuth client ID, Desktop app). It comes from
--client-file (the client's JSON download; a Web application client is
refused), or --client-id with --client-secret-env VAR (the name of an
environment variable that holds the client secret), or the environment
variables CLAVESA_GOOGLE_CLIENT_ID and CLAVESA_GOOGLE_CLIENT_SECRET.

The command listens on http://127.0.0.1:53682/callback (Google accepts
this loopback redirect for a Desktop app client without registration),
opens the consent page and waits up to 5 minutes. A request to the
callback without this connect's state is answered 400 and ignored.
The secret is written to .clavesa/credentials/<name>.secret (mode 0600,
gitignored), or with --store aws to the Secrets Manager secret
clavesa/<workspace>/<name>, which a cloud deploy needs.

Connecting an existing google-oauth credential again replaces its token.

Example:
  clavesa credential connect-google gsc --client-file ~/Downloads/client_secret.json
  clavesa source add search --kind search-console --site-url sc-domain:example.com --credentials gsc`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			name := args[0]
			if store != "file" && store != "aws" {
				return fmt.Errorf("--store must be file or aws (got %q)", store)
			}
			client, err := service.ResolveGoogleClient(in)
			if err != nil {
				return err
			}
			svc, _, err := newService(cmd)
			if err != nil {
				return err
			}
			cb, err := svc.ListenGoogleCallback()
			if err != nil {
				return err
			}
			start, err := svc.StartGoogleConnect(service.GoogleConnectRequest{Name: name, Store: store, Client: client})
			if err != nil {
				cb.Close()
				return err
			}
			fmt.Printf("Open this URL to connect Google (waiting up to %s):\n  %s\n", service.GoogleConnectWait(), start.AuthURL)
			if !noBrowser {
				openBrowser(start.AuthURL)
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), service.GoogleConnectWait())
			defer cancel()
			cred, err := cb.Wait(ctx, start.State)
			if err != nil {
				return err
			}
			fmt.Printf("Connected credential %s (%s, %s backend)\n", cred.Name, cred.Kind, cred.SecretBackend())
			fmt.Printf("Next: clavesa source add <name> --kind search-console --site-url sc-domain:<domain> --credentials %s\n", cred.Name)
			return nil
		},
	}
	cmd.Flags().StringVar(&store, "store", "file", "where the secret goes: file (.clavesa/credentials/<name>.secret) or aws (Secrets Manager)")
	cmd.Flags().StringVar(&in.ClientFile, "client-file", "", "the JSON download of a Desktop app OAuth client")
	cmd.Flags().StringVar(&in.ClientID, "client-id", "", "Desktop app OAuth client ID (default $CLAVESA_GOOGLE_CLIENT_ID)")
	cmd.Flags().StringVar(&in.ClientSecretEnv, "client-secret-env", "", "name of the environment variable that holds the client secret (default CLAVESA_GOOGLE_CLIENT_SECRET)")
	cmd.Flags().BoolVar(&noBrowser, "no-browser", false, "print the consent URL only; do not open a browser")
	return cmd
}
