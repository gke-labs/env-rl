// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Command ate-env is a CLI for the environment service. Environment commands go
// through the ate-env-api service using the env SDK; manifest generates
// Kubernetes manifests for setting up the system on a cluster.
//
// The API endpoint can be set with the --api flag or the
// SUBSTRATE_ENV_API environment variable.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/agent-substrate/env/clients/go"
	"github.com/agent-substrate/env/internal/apiservice"
	"github.com/agent-substrate/env/internal/routertls"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"github.com/spf13/cobra"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/durationpb"
)

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// escapeSingleLine formats s on a single line with control characters escaped.
func escapeSingleLine(s string) string {
	q := strconv.Quote(s)
	return q[1 : len(q)-1]
}

// authFlags are the caller-token and TLS flags of the commands that call
// ate-env-api.
type authFlags struct {
	token string
	file  string

	tlsCAFile, tlsServerName, tlsClientCert string
}

func (a *authFlags) register(cmd *cobra.Command, persistent bool) {
	fs := cmd.Flags()
	if persistent {
		fs = cmd.PersistentFlags()
	}
	// The default of --auth-token stays empty: cobra prints a flag default
	// in --help, and a default read from SUBSTRATE_ENV_AUTH_TOKEN would
	// print the token. resolve reads both variables at run time.
	fs.StringVar(&a.token, "auth-token", "", "bearer token for ate-env-api (default: $"+authTokenEnv+"); the value shows in ps output and shell history, thus prefer "+authTokenEnv+", "+authTokenFileEnv+" or --auth-token-file")
	fs.StringVar(&a.file, "auth-token-file", strings.TrimSpace(os.Getenv(authTokenFileEnv)), "file that holds the bearer token for ate-env-api, or $"+authTokenFileEnv+"; surrounding whitespace is ignored")
	fs.StringVar(&a.tlsCAFile, "tls-ca-file", strings.TrimSpace(os.Getenv(tlsCAFileEnv)), "PEM trust bundle that signs the certificate of an https:// --api, instead of the system roots")
	fs.StringVar(&a.tlsServerName, "tls-server-name", strings.TrimSpace(os.Getenv(tlsServerNameEnv)), "name the certificate of an https:// --api must hold, instead of its host (e.g. ate-env-api.ate-env.svc over a port-forward)")
	fs.StringVar(&a.tlsClientCert, "tls-client-cert", strings.TrimSpace(os.Getenv(tlsClientCertEnv)), "PEM credential bundle (certificate chain and key in one file) presented to an https:// --api")
}

// The variables that hold the defaults of the TLS flags, as in the Python
// client.
const (
	tlsCAFileEnv     = "SUBSTRATE_ENV_TLS_CA_FILE"
	tlsServerNameEnv = "SUBSTRATE_ENV_TLS_SERVER_NAME"
	tlsClientCertEnv = "SUBSTRATE_ENV_TLS_CLIENT_CERT"
)

// The variables that hold the caller token or its file when neither flag is
// set, as in the Python client.
const (
	authTokenEnv     = "SUBSTRATE_ENV_AUTH_TOKEN"
	authTokenFileEnv = "SUBSTRATE_ENV_AUTH_TOKEN_FILE"
)

// resolve returns either the static token or the token file path from
// --auth-token, --auth-token-file, SUBSTRATE_ENV_AUTH_TOKEN and
// SUBSTRATE_ENV_AUTH_TOKEN_FILE. An explicit flag wins over both environment
// variables. Both flags together, or both environment variables with neither
// flag set, are an error.
func (a *authFlags) resolve(cmd *cobra.Command) (token, tokenFile string, err error) {
	tokenSet := cmd.Flags().Changed("auth-token")
	fileSet := cmd.Flags().Changed("auth-token-file")
	if tokenSet && fileSet {
		return "", "", errors.New("--auth-token and --auth-token-file cannot be used together")
	}
	if tokenSet {
		return a.token, "", nil
	}
	if fileSet {
		if a.file == "" {
			return "", "", errors.New("--auth-token-file must not be empty")
		}
		return "", a.file, nil
	}
	envToken := strings.TrimSpace(os.Getenv(authTokenEnv))
	envFile := strings.TrimSpace(os.Getenv(authTokenFileEnv))
	if envToken != "" && envFile != "" {
		return "", "", fmt.Errorf("%s and %s cannot both be set", authTokenEnv, authTokenFileEnv)
	}
	return envToken, envFile, nil
}

// newClient dials endpoint with the token or token file of resolve and, for
// an https:// endpoint, the TLS flags. A TLS flag with a plaintext endpoint
// is an error.
func (a *authFlags) newClient(cmd *cobra.Command, endpoint string) (*env.Client, error) {
	token, tokenFile, err := a.resolve(cmd)
	if err != nil {
		return nil, err
	}
	tokenFileSource := authTokenFileEnv
	if cmd.Flags().Changed("auth-token-file") {
		tokenFileSource = "--auth-token-file"
	}
	opts := env.ClientOptions{Endpoint: endpoint, AuthToken: token, AuthTokenFile: tokenFile}
	if a.tlsCAFile != "" || a.tlsServerName != "" || a.tlsClientCert != "" {
		if !strings.HasPrefix(endpoint, "https://") {
			return nil, fmt.Errorf("--tls-ca-file, --tls-server-name and --tls-client-cert (or $%s, $%s and $%s) need an https:// --api endpoint, got %q",
				tlsCAFileEnv, tlsServerNameEnv, tlsClientCertEnv, endpoint)
		}
		if opts.TLSConfig, err = routertls.APIClientConfig(a.tlsCAFile, a.tlsServerName, a.tlsClientCert); err != nil {
			return nil, err
		}
	}
	c, err := env.NewClient(opts)
	if err != nil && tokenFile != "" && strings.Contains(err.Error(), tokenFile) {
		return nil, fmt.Errorf("%s: %w", tokenFileSource, err)
	}
	return c, err
}

func newGuestCommand(id string, sigs <-chan os.Signal) *cobra.Command {
	var (
		endpoint string
		atespace string
		auth     authFlags
		client   *env.Client
	)

	guestCmd := &cobra.Command{
		Use:   id,
		Short: fmt.Sprintf("Manage environment %s", id),
		PersistentPreRunE: func(cmd *cobra.Command, args []string) error {
			var err error
			client, err = auth.newClient(cmd, endpoint)
			return err
		},
		PersistentPostRun: func(cmd *cobra.Command, args []string) {
			if client != nil {
				client.Close()
			}
		},
	}
	guestCmd.PersistentFlags().StringVar(&endpoint, "api", envOr("SUBSTRATE_ENV_API", "127.0.0.1:7777"), "address of the ate-env-api service (e.g. localhost:7777, or https://host:7777 for TLS)")
	guestCmd.PersistentFlags().StringVar(&atespace, "atespace", apiservice.DefaultAtespace, "Substrate atespace")
	auth.register(guestCmd, true)

	guestCmd.AddCommand(&cobra.Command{
		Use:   "read <path>",
		Short: "Print an environment file to stdout",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			rc, err := client.Env(atespace, id).ReadFile(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			defer rc.Close()
			_, err = io.Copy(os.Stdout, rc)
			return err
		},
	})

	guestCmd.AddCommand(&cobra.Command{
		Use:   "write <path>",
		Short: "Write stdin to an environment file",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return client.Env(atespace, id).WriteFile(cmd.Context(), args[0], os.Stdin, 0o644)
		},
	})

	var (
		shellStdin   bool
		shellTimeout time.Duration
	)
	shellCmd := &cobra.Command{
		Use:     "shell <cmdline>",
		Aliases: []string{"cmd"},
		Short:   "Run a shell command line in the environment",
		Args:    cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			req := env.ShellRequest{Command: strings.Join(args, " "), Timeout: shellTimeout}
			if shellStdin {
				data, err := io.ReadAll(os.Stdin)
				if err != nil {
					return fmt.Errorf("reading stdin: %w", err)
				}
				req.Stdin = data
			}
			res, err := client.Env(atespace, id).Run(cmd.Context(), req)
			if err != nil {
				return err
			}
			if out := strings.Trim(res.Stdout, "\r\n"); out != "" {
				fmt.Println(out)
			}
			if errOut := strings.Trim(res.Stderr, "\r\n"); errOut != "" {
				fmt.Fprintln(os.Stderr, errOut)
			}
			if res.ExitCode != 0 {
				os.Exit(res.ExitCode)
			}
			return nil
		},
	}
	shellCmd.Flags().BoolVarP(&shellStdin, "stdin", "i", false, "feed this process's stdin to the command")
	shellCmd.Flags().DurationVar(&shellTimeout, "timeout", 0, "kill the command after this duration (default: server default)")
	guestCmd.AddCommand(shellCmd)
	guestCmd.AddCommand(newAttachCommand(id, &atespace, func() *env.Client {
		c := client
		client = nil
		return c
	}, sigs))

	return guestCmd
}

func newCreateCommand() *cobra.Command {
	var (
		endpoint               string
		atespace               string
		auth                   authFlags
		createTemplate         string
		createTemplateAtespace string
		rootfsImage            string
		fromSnapshot           string
		workerSelector         []string
	)
	cmd := &cobra.Command{
		Use:   "create <id>",
		Short: "Create and start an environment",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := checkNotSubcommand(cmd, args[0]); err != nil {
				return err
			}
			if cmd.Flags().Changed("from-snapshot") {
				for _, conflict := range []string{"template", "template-atespace", "rootfs-image"} {
					if cmd.Flags().Changed(conflict) {
						return fmt.Errorf("--from-snapshot and --%s cannot be used together", conflict)
					}
				}
				if fromSnapshot == "" {
					return errors.New("--from-snapshot must not be empty")
				}
			}
			selector, err := parseWorkerSelector(workerSelector)
			if err != nil {
				return err
			}
			client, err := auth.newClient(cmd, endpoint)
			if err != nil {
				return err
			}
			defer client.Close()

			req := &ateenvv1alpha.CreateEnvironmentRequest{
				Id:             args[0],
				Atespace:       atespace,
				RootfsImage:    rootfsImage,
				SourceSnapshot: fromSnapshot,
				WorkerSelector: selector,
			}
			if createTemplate != "" || createTemplateAtespace != "" {
				tmplAtespace := createTemplateAtespace
				if tmplAtespace == "" {
					tmplAtespace = atespace
				}
				req.Template = &ateenvv1alpha.Template{
					Name:     createTemplate,
					Atespace: tmplAtespace,
				}
			}
			_, err = client.Create(cmd.Context(), req)
			return err
		},
	}
	cmd.Flags().StringVar(&endpoint, "api", envOr("SUBSTRATE_ENV_API", "127.0.0.1:7777"), "address of the ate-env-api service (e.g. localhost:7777, or https://host:7777 for TLS)")
	cmd.Flags().StringVar(&atespace, "atespace", apiservice.DefaultAtespace, "Substrate atespace")
	auth.register(cmd, false)
	cmd.Flags().StringVar(&createTemplate, "template", "", "ActorTemplate name (defaults to server default)")
	cmd.Flags().StringVar(&createTemplateAtespace, "template-atespace", "", "Substrate atespace of the ActorTemplate (defaults to environment atespace)")
	cmd.Flags().StringVar(&rootfsImage, "rootfs-image", "", "digest-pinned rootfs image to run unmodified (repo@sha256:...); the template becomes the base the guest is taken from")
	cmd.Flags().StringVar(&fromSnapshot, "from-snapshot", "", "snapshot ID in the same atespace to seed the environment from (cannot be used with --template, --template-atespace, or --rootfs-image)")
	cmd.Flags().StringSliceVar(&workerSelector, "worker-selector", nil, "label a worker pool must carry, key=value; repeat the flag or separate with commas. ANDed with the template's own selector, thus it narrows the pools the environment can run on")
	return cmd
}

// parseWorkerSelector turns key=value items into the labels a worker pool
// must carry. A key given twice is an error, whatever the values: a
// selector has one value per key, and a repeat is a typo to surface.
func parseWorkerSelector(items []string) (map[string]string, error) {
	return parseLabelSelector("--worker-selector", items)
}

func parseLabelSelector(flagName string, items []string) (map[string]string, error) {
	if len(items) == 0 {
		return nil, nil
	}
	selector := make(map[string]string, len(items))
	for _, item := range items {
		key, value, ok := strings.Cut(item, "=")
		if !ok || key == "" {
			return nil, fmt.Errorf("%s %q: want key=value", flagName, item)
		}
		if prev, dup := selector[key]; dup {
			return nil, fmt.Errorf("%s %s is given twice (%q and %q)", flagName, key, prev, value)
		}
		selector[key] = value
	}
	return selector, nil
}

func newGetCommand() *cobra.Command {
	var (
		endpoint string
		atespace string
		auth     authFlags
		asJSON   bool
	)
	cmd := &cobra.Command{
		Use:   "get <id>",
		Short: "Show an environment: template, status, crash reason, node and worker selector",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			client, err := auth.newClient(cmd, endpoint)
			if err != nil {
				return err
			}
			defer client.Close()
			e, err := client.Get(cmd.Context(), atespace, args[0])
			if err != nil {
				return err
			}
			out := cmd.OutOrStdout()
			if asJSON {
				b, err := protojson.MarshalOptions{UseProtoNames: true, EmitUnpopulated: true}.Marshal(e)
				if err != nil {
					return err
				}
				_, err = fmt.Fprintf(out, "%s\n", b)
				return err
			}
			fmt.Fprintf(out, "id: %s\natespace: %s\ntemplate: %s/%s\nstatus: %s\n",
				e.GetId(), e.GetAtespace(), e.GetTemplate().GetAtespace(), e.GetTemplate().GetName(),
				strings.ToLower(strings.TrimPrefix(e.GetStatus().String(), "ENVIRONMENT_STATUS_")))
			if e.GetStatus() == ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_CRASHED {
				fmt.Fprintf(out, "crash reason: %s\n", escapeSingleLine(e.GetCrashReason()))
			}
			fmt.Fprintf(out, "node: %s\n", e.GetNode())
			if sel := e.GetWorkerSelector(); len(sel) > 0 {
				keys := slices.Sorted(maps.Keys(sel))
				items := make([]string, 0, len(keys))
				for _, k := range keys {
					items = append(items, k+"="+sel[k])
				}
				fmt.Fprintf(out, "worker selector: %s\n", strings.Join(items, ","))
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&endpoint, "api", envOr("SUBSTRATE_ENV_API", "127.0.0.1:7777"), "address of the ate-env-api service (e.g. localhost:7777, or https://host:7777 for TLS)")
	cmd.Flags().StringVar(&atespace, "atespace", apiservice.DefaultAtespace, "Substrate atespace")
	auth.register(cmd, false)
	cmd.Flags().BoolVar(&asJSON, "json", false, "print the environment as JSON")
	return cmd
}

func newImageStatusCommand() *cobra.Command {
	var (
		endpoint         string
		atespace         string
		auth             authFlags
		template         string
		templateAtespace string
		ensure           bool
		asJSON           bool
	)
	cmd := &cobra.Command{
		Use:   "image-status <rootfs-image>",
		Short: "Show the template derived for a rootfs image and whether its golden snapshot is ready",
		Long: "Show the template derived for a digest-pinned rootfs image and the state of its golden snapshot:\n" +
			"none (no template yet), pending (baking; environments boot from the image), ready, or failed.\n" +
			"With --ensure the template is created when missing, which starts the bake; no environment is created.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			client, err := auth.newClient(cmd, endpoint)
			if err != nil {
				return err
			}
			defer client.Close()
			var tmpl *ateenvv1alpha.Template
			if template != "" || templateAtespace != "" {
				tmpl = &ateenvv1alpha.Template{Name: template, Atespace: templateAtespace}
			}
			var st *ateenvv1alpha.ImageStatus
			if ensure {
				st, err = client.EnsureImageTemplate(cmd.Context(), &ateenvv1alpha.EnsureImageTemplateRequest{RootfsImage: args[0], Template: tmpl, Atespace: atespace})
			} else {
				st, err = client.ImageStatus(cmd.Context(), &ateenvv1alpha.GetImageStatusRequest{RootfsImage: args[0], Template: tmpl, Atespace: atespace})
			}
			if err != nil {
				return err
			}
			out := cmd.OutOrStdout()
			if asJSON {
				b, err := protojson.MarshalOptions{UseProtoNames: true, EmitUnpopulated: true}.Marshal(st)
				if err != nil {
					return err
				}
				_, err = fmt.Fprintf(out, "%s\n", b)
				return err
			}
			fmt.Fprintf(out, "image: %s\ntemplate: %s/%s (%s)\ngolden: %s\n",
				st.GetRootfsImage(), st.GetTemplate().GetAtespace(), st.GetTemplate().GetName(),
				map[bool]string{true: "exists", false: "missing"}[st.GetTemplateExists()],
				strings.ToLower(strings.TrimPrefix(st.GetGolden().String(), "GOLDEN_SNAPSHOT_STATE_")))
			if st.GetGoldenTag() != "" {
				fmt.Fprintf(out, "golden tag: %s\n", st.GetGoldenTag())
			}
			if st.GetGoldenError() != "" {
				fmt.Fprintf(out, "golden error: %s\n", st.GetGoldenError())
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&endpoint, "api", envOr("SUBSTRATE_ENV_API", "127.0.0.1:7777"), "address of the ate-env-api service (e.g. localhost:7777, or https://host:7777 for TLS)")
	cmd.Flags().StringVar(&atespace, "atespace", "", "Substrate atespace of the templates (defaults to --template-atespace, else "+apiservice.DefaultAtespace+")")
	auth.register(cmd, false)
	cmd.Flags().StringVar(&template, "template", "", "base ActorTemplate name (defaults to server default)")
	cmd.Flags().StringVar(&templateAtespace, "template-atespace", "", "Substrate atespace of the base ActorTemplate (defaults to --atespace)")
	cmd.Flags().BoolVar(&ensure, "ensure", false, "create the derived template when missing, which starts its golden snapshot bake")
	cmd.Flags().BoolVar(&asJSON, "json", false, "print the status as JSON")
	return cmd
}

// checkNotSubcommand rejects an environment id that equals an ate-env
// subcommand name (create, delete, help, ...):
// `ate-env <id> read|write|shell|attach` cannot reach such an environment,
// because the subcommand takes the name.
func checkNotSubcommand(cmd *cobra.Command, id string) error {
	for _, c := range cmd.Root().Commands() {
		if c.Name() == id || c.HasAlias(id) {
			return fmt.Errorf("environment id %q is reserved: it is an ate-env subcommand, thus `ate-env %s read|write|shell|attach` cannot reach the environment", id, id)
		}
	}
	return nil
}

func newSuspendCommand() *cobra.Command {
	var (
		endpoint string
		atespace string
		mode     string
		auth     authFlags
	)
	cmd := &cobra.Command{
		Use:   "suspend <id>",
		Short: "Suspend an environment",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if mode != "durable" && mode != "local" {
				return fmt.Errorf("--mode must be durable or local, got %q", mode)
			}
			client, err := auth.newClient(cmd, endpoint)
			if err != nil {
				return err
			}
			defer client.Close()

			if mode == "local" {
				return client.SuspendLocal(cmd.Context(), atespace, args[0])
			}
			return client.Suspend(cmd.Context(), atespace, args[0])
		},
	}
	cmd.Flags().StringVar(&endpoint, "api", envOr("SUBSTRATE_ENV_API", "127.0.0.1:7777"), "address of the ate-env-api service (e.g. localhost:7777, or https://host:7777 for TLS)")
	cmd.Flags().StringVar(&atespace, "atespace", apiservice.DefaultAtespace, "Substrate atespace")
	cmd.Flags().StringVar(&mode, "mode", "durable", "durable: return once the snapshot is in object storage; local: return once it is on the node, with the upload in the background (the environment resumes on that node until it lands and shows PAUSED meanwhile). The mode applies to a running environment; a suspended or paused one is left as it is")
	auth.register(cmd, false)
	return cmd
}

func newForkCommand() *cobra.Command {
	var (
		endpoint     string
		atespace     string
		count        int32
		prefix       string
		fromSnapshot string
		snapshotID   string
		snapshotTTL  time.Duration
		asJSON       bool
		auth         authFlags
	)
	cmd := &cobra.Command{
		Use:   "fork [<id>]",
		Short: "Copy an environment or snapshot, printing one copy id per line",
		Long: "Copy an environment (<id>) or a saved snapshot (--from-snapshot) in the same atespace.\n" +
			"With <id>, the server suspends the source locally, tags it (under --snapshot-id when\n" +
			"set, or an internal fork-* name), and copies the source's egress policy rules. A cut-off\n" +
			"--snapshot-id create returns an error and leaves any stored tag in place. With\n" +
			"--from-snapshot, the server creates copies directly from the ready snapshot without\n" +
			"suspending or tagging any environment, and applies the server default egress policy or\n" +
			"denies all egress. Prints one copy id per line, or one JSON object with ids and\n" +
			"source_tag under --json.",
		Args: cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			fromSnapshotSet := cmd.Flags().Changed("from-snapshot")
			snapshotIDSet := cmd.Flags().Changed("snapshot-id")
			snapshotTTLSet := cmd.Flags().Changed("snapshot-ttl")
			var sourceID string
			if fromSnapshotSet {
				if len(args) > 0 {
					return errors.New("--from-snapshot and <id> cannot be used together")
				}
				if snapshotIDSet {
					return errors.New("--from-snapshot and --snapshot-id cannot be used together")
				}
				if snapshotTTLSet {
					return errors.New("--from-snapshot and --snapshot-ttl cannot be used together")
				}
				if fromSnapshot == "" {
					return errors.New("--from-snapshot must not be empty")
				}
			} else if len(args) == 0 {
				return errors.New("provide either <id> or --from-snapshot")
			} else if args[0] == "" {
				return errors.New("environment id must not be empty")
			} else {
				sourceID = args[0]
			}
			if snapshotIDSet && snapshotID == "" {
				return errors.New("--snapshot-id must not be empty")
			}
			if snapshotTTLSet {
				if !snapshotIDSet {
					return errors.New("--snapshot-ttl requires --snapshot-id")
				}
				if snapshotTTL < 0 {
					return fmt.Errorf("--snapshot-ttl must not be negative, got %s", snapshotTTL)
				}
			}

			client, err := auth.newClient(cmd, endpoint)
			if err != nil {
				return err
			}
			defer client.Close()

			req := &ateenvv1alpha.ForkEnvironmentRequest{
				Id:             sourceID,
				Atespace:       atespace,
				Count:          count,
				IdPrefix:       prefix,
				SourceSnapshot: fromSnapshot,
				SnapshotId:     snapshotID,
			}
			if snapshotTTL > 0 {
				req.SnapshotTimeToLive = durationpb.New(snapshotTTL)
			}
			res, err := client.ForkWithSnapshot(cmd.Context(), req)
			if err != nil {
				return err
			}
			out := cmd.OutOrStdout()
			if asJSON {
				ids := make([]string, 0, len(res.Environments))
				for _, c := range res.Environments {
					ids = append(ids, c.ID())
				}
				b, err := json.Marshal(struct {
					IDs       []string `json:"ids"`
					SourceTag string   `json:"source_tag"`
				}{IDs: ids, SourceTag: res.SourceTag})
				if err != nil {
					return err
				}
				_, err = fmt.Fprintf(out, "%s\n", b)
				return err
			}
			for _, c := range res.Environments {
				if _, err := fmt.Fprintln(out, c.ID()); err != nil {
					return err
				}
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&endpoint, "api", envOr("SUBSTRATE_ENV_API", "127.0.0.1:7777"), "address of the ate-env-api service (e.g. localhost:7777, or https://host:7777 for TLS)")
	cmd.Flags().StringVar(&atespace, "atespace", apiservice.DefaultAtespace, "Substrate atespace")
	cmd.Flags().Int32Var(&count, "count", 1, "number of copies, 1 to 64")
	cmd.Flags().StringVar(&prefix, "prefix", "", "name the copies <prefix>-<i> (defaults to <id>-<6 random hex digits>, or <source-snapshot>-<6 random hex digits> with --from-snapshot; the server cuts the base to 50 characters and trims trailing -)")
	cmd.Flags().StringVar(&fromSnapshot, "from-snapshot", "", "snapshot ID in the same atespace to fork from (cannot be used with <id> or --snapshot-id)")
	cmd.Flags().StringVar(&snapshotID, "snapshot-id", "", "save the tag created from <id> as a named snapshot (cannot be used with --from-snapshot)")
	cmd.Flags().DurationVar(&snapshotTTL, "snapshot-ttl", 0, "lifetime for the snapshot saved by --snapshot-id as a Go duration (requires --snapshot-id; cannot be used with --from-snapshot; 0 sets no deadline; positive values require snapshot_policy)")
	cmd.Flags().BoolVar(&asJSON, "json", false, "print one JSON object with the fields ids and source_tag")
	auth.register(cmd, false)
	return cmd
}

func newDeleteCommand() *cobra.Command {
	var (
		endpoint string
		atespace string
		auth     authFlags
	)
	cmd := &cobra.Command{
		Use:   "delete <id>",
		Short: "Delete an environment",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			client, err := auth.newClient(cmd, endpoint)
			if err != nil {
				return err
			}
			defer client.Close()

			return client.Delete(cmd.Context(), atespace, args[0])
		},
	}
	cmd.Flags().StringVar(&endpoint, "api", envOr("SUBSTRATE_ENV_API", "127.0.0.1:7777"), "address of the ate-env-api service (e.g. localhost:7777, or https://host:7777 for TLS)")
	cmd.Flags().StringVar(&atespace, "atespace", apiservice.DefaultAtespace, "Substrate atespace")
	auth.register(cmd, false)
	return cmd
}

func newServerInfoCommand() *cobra.Command {
	var (
		endpoint string
		auth     authFlags
		asJSON   bool
	)
	cmd := &cobra.Command{
		Use:   "server-info",
		Short: "Show the ate-env-api server's version and features",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			client, err := auth.newClient(cmd, endpoint)
			if err != nil {
				return err
			}
			defer client.Close()

			info, err := client.ServerInfo(cmd.Context())
			if err != nil {
				return err
			}
			out := cmd.OutOrStdout()
			if asJSON {
				b, err := protojson.MarshalOptions{UseProtoNames: true, EmitUnpopulated: true}.Marshal(info)
				if err != nil {
					return err
				}
				_, err = fmt.Fprintf(out, "%s\n", b)
				return err
			}
			fmt.Fprintf(out, "server: %s\n", info.GetServer())
			fmt.Fprintf(out, "version: %s\n", info.GetVersion())
			fmt.Fprintf(out, "substrate_version: %s\n", info.GetSubstrateVersion())
			fmt.Fprintf(out, "features: %s\n", strings.Join(info.GetFeatures(), ", "))
			return nil
		},
	}
	cmd.Flags().StringVar(&endpoint, "api", envOr("SUBSTRATE_ENV_API", "127.0.0.1:7777"), "address of the ate-env-api service (e.g. localhost:7777, or https://host:7777 for TLS)")
	cmd.Flags().BoolVar(&asJSON, "json", false, "print one JSON object with the fields server, version, substrate_version and features")
	auth.register(cmd, false)
	return cmd
}

func newRootCommand(args []string, sigs <-chan os.Signal) *cobra.Command {
	root := &cobra.Command{
		Use:   "ate-env",
		Short: "Manage environments on Agent Substrate",
		Long: `Manage environments on Agent Substrate.

Common environment commands:
  ate-env <id> read <path>       Print an environment file to stdout
  ate-env <id> write <path>      Write stdin to an environment file
  ate-env <id> shell <cmdline>   Run a shell command line in the environment
  ate-env <id> attach            Open an interactive terminal in the environment`,
		SilenceUsage:  true,
		SilenceErrors: true,
		Version:       version,
	}

	root.AddCommand(newManifestCommand())
	root.AddCommand(newCreateCommand())
	root.AddCommand(newGetCommand())
	root.AddCommand(newImageStatusCommand())
	root.AddCommand(newPlacementDomainsCommand())
	root.AddCommand(newWarmImageCommand())
	root.AddCommand(newSuspendCommand())
	root.AddCommand(newForkCommand())
	root.AddCommand(newSnapshotCommand())
	root.AddCommand(newDeleteCommand())
	root.AddCommand(newServerInfoCommand())

	if len(args) > 0 {
		cmdName := args[0]
		if _, _, err := root.Find([]string{cmdName}); err != nil {
			root.AddCommand(newGuestCommand(cmdName, sigs))
		}
	}

	return root
}

func run(args []string, stderr io.Writer) int {
	if args == nil {
		args = []string{}
	}
	sigs := make(chan os.Signal, 1)
	root := newRootCommand(args, sigs)
	root.SetArgs(args)
	root.SetErr(stderr)
	if isAttachCommand(root, args) {
		stop := notifyAttachSignals(sigs)
		defer stop()
	}
	return exitCode(root.Execute(), stderr)
}

func main() {
	os.Exit(run(os.Args[1:], os.Stderr))
}
