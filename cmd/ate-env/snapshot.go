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

package main

import (
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/agent-substrate/env/internal/apiservice"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"github.com/spf13/cobra"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// newSnapshotCommand builds the `ate-env snapshot` command group (SN-17, SN-18).
// Each subcommand validates its own flags and arguments before calling
// auth.newClient, so invalid invocations fail before dialing and every opened
// client closes via defer even when an RPC fails.
func newSnapshotCommand() *cobra.Command {
	var (
		endpoint string
		atespace string
		auth     authFlags
	)
	cmd := &cobra.Command{
		Use:   "snapshot",
		Short: "Create, inspect, list and delete named snapshots",
		// Cobra checks unknown subcommands by default only on the root command
		// and skips Args when a command has no Run/RunE.
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return cmd.Help()
		},
	}
	cmd.PersistentFlags().StringVar(&endpoint, "api", envOr("SUBSTRATE_ENV_API", "127.0.0.1:7777"), "address of the ate-env-api service (e.g. localhost:7777, or https://host:7777 for TLS)")
	cmd.PersistentFlags().StringVar(&atespace, "atespace", apiservice.DefaultAtespace, "Substrate atespace")
	auth.register(cmd, true)

	cmd.AddCommand(newSnapshotCreateCommand(&endpoint, &atespace, &auth))
	cmd.AddCommand(newSnapshotGetCommand(&endpoint, &atespace, &auth))
	cmd.AddCommand(newSnapshotListCommand(&endpoint, &atespace, &auth))
	cmd.AddCommand(newSnapshotDeleteCommand(&endpoint, &atespace, &auth))
	cmd.AddCommand(newSnapshotTTLCommand(&endpoint, &atespace, &auth))
	return cmd
}

func checkSnapshotAtespace(cmd *cobra.Command, atespace string) error {
	if cmd.Flags().Changed("atespace") && atespace == "" {
		return errors.New("--atespace must not be empty; omit it for the default")
	}
	return nil
}

func newSnapshotCreateCommand(endpoint, atespace *string, auth *authFlags) *cobra.Command {
	var (
		from      string
		ttl       time.Duration
		rawLabels []string
		asJSON    bool
	)
	cmd := &cobra.Command{
		Use:   "create <id>",
		Short: "Save an environment as a named snapshot",
		Long: "Save the state of the --from environment as a named snapshot in the same atespace.\n" +
			"The server suspends a running source locally, and the source stays suspended until its\n" +
			"next call. A cut-off create returns an error and leaves any stored tag in place. Inspect\n" +
			"it with ate-env snapshot get or remove it with ate-env snapshot delete. Positive --ttl\n" +
			"and --label require the server's snapshot_policy feature (--environment-store=configmaps).",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if args[0] == "" {
				return errors.New("snapshot id must not be empty")
			}
			if !cmd.Flags().Changed("from") {
				return errors.New("--from is required")
			}
			if from == "" {
				return errors.New("--from must not be empty")
			}
			if ttl < 0 {
				return fmt.Errorf("--ttl must not be negative, got %s", ttl)
			}
			labels, err := parseLabelSelector("--label", rawLabels)
			if err != nil {
				return err
			}
			if err := checkSnapshotAtespace(cmd, *atespace); err != nil {
				return err
			}
			client, err := auth.newClient(cmd, *endpoint)
			if err != nil {
				return err
			}
			defer client.Close()

			req := &ateenvv1alpha.CreateSnapshotRequest{
				Id:                  args[0],
				Atespace:            *atespace,
				SourceEnvironmentId: from,
			}
			if ttl > 0 {
				req.TimeToLive = durationpb.New(ttl)
			}
			if len(labels) > 0 {
				req.Labels = labels
			}
			snap, err := client.CreateSnapshot(cmd.Context(), req)
			if err != nil {
				return err
			}
			return writeSnapshot(cmd.OutOrStdout(), snap, asJSON)
		},
	}
	cmd.Flags().StringVar(&from, "from", "", "source environment ID to snapshot (required)")
	cmd.Flags().DurationVar(&ttl, "ttl", 0, "snapshot lifetime as a Go duration (e.g. 1h, 30m); 0 sets no deadline; positive values require snapshot_policy")
	cmd.Flags().StringArrayVar(&rawLabels, "label", nil, "snapshot label as key=value (repeat for multiple labels; duplicate keys are rejected; requires snapshot_policy)")
	cmd.Flags().BoolVar(&asJSON, "json", false, "print the created snapshot as JSON")
	return cmd
}

func newSnapshotGetCommand(endpoint, atespace *string, auth *authFlags) *cobra.Command {
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "get <id>",
		Short: "Show a snapshot: source, template, status, origin and timestamps",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if args[0] == "" {
				return errors.New("snapshot id must not be empty")
			}
			if err := checkSnapshotAtespace(cmd, *atespace); err != nil {
				return err
			}
			client, err := auth.newClient(cmd, *endpoint)
			if err != nil {
				return err
			}
			defer client.Close()

			snap, err := client.GetSnapshot(cmd.Context(), *atespace, args[0])
			if err != nil {
				return err
			}
			return writeSnapshot(cmd.OutOrStdout(), snap, asJSON)
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, "print the snapshot as JSON")
	return cmd
}

func newSnapshotListCommand(endpoint, atespace *string, auth *authFlags) *cobra.Command {
	var (
		includeInternal bool
		rawSelectors    []string
		pageSize        int32
		pageToken       string
		asJSON          bool
	)
	cmd := &cobra.Command{
		Use:   "list",
		Short: "List snapshots in an atespace",
		Long: fmt.Sprintf("List snapshots in one atespace. Internal fork-* snapshots are hidden unless\n"+
			"--include-internal is set. Substrate golden tags and tags outside TAG_SCOPE_ATESPACE\n"+
			"are always omitted.\n\n"+
			"Without --page-size or --page-token, list follows next_page_token across every page\n"+
			"(%d tags per page), including pages left empty by filtering. With --page-size or\n"+
			"--page-token, list reads one page and prints next page token when more tags remain\n"+
			"(a filtered page can be empty while a token remains).", apiservice.MaxListPageSize),
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if pageSize < 0 {
				return fmt.Errorf("--page-size must not be negative, got %d", pageSize)
			}
			selector, err := parseLabelSelector("--label-selector", rawSelectors)
			if err != nil {
				return err
			}
			if err := checkSnapshotAtespace(cmd, *atespace); err != nil {
				return err
			}
			singlePage := cmd.Flags().Changed("page-size") || cmd.Flags().Changed("page-token")
			client, err := auth.newClient(cmd, *endpoint)
			if err != nil {
				return err
			}
			defer client.Close()

			newReq := func(size int32, token string) *ateenvv1alpha.ListSnapshotsRequest {
				return &ateenvv1alpha.ListSnapshotsRequest{
					Atespace:        *atespace,
					PageSize:        size,
					PageToken:       token,
					IncludeInternal: includeInternal,
					LabelSelector:   selector,
				}
			}

			var resp *ateenvv1alpha.ListSnapshotsResponse
			if singlePage {
				resp, err = client.ListSnapshots(cmd.Context(), newReq(pageSize, pageToken))
				if err != nil {
					return err
				}
			} else {
				resp = &ateenvv1alpha.ListSnapshotsResponse{}
				seen := make(map[string]struct{})
				token := ""
				for {
					page, err := client.ListSnapshots(cmd.Context(), newReq(apiservice.MaxListPageSize, token))
					if err != nil {
						return err
					}
					resp.Snapshots = append(resp.Snapshots, page.GetSnapshots()...)
					next := page.GetNextPageToken()
					if next == "" {
						break
					}
					if _, dup := seen[next]; dup {
						return fmt.Errorf("server repeated page token %q", next)
					}
					seen[next] = struct{}{}
					token = next
				}
			}

			out := cmd.OutOrStdout()
			if asJSON {
				return writeProtoJSON(out, resp)
			}
			tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
			if _, err := fmt.Fprintln(tw, "ID\tSTATUS\tORIGIN\tSOURCE\tTEMPLATE\tCREATED"); err != nil {
				return err
			}
			for _, s := range resp.GetSnapshots() {
				if _, err := fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\n",
					escapeControl(s.GetId()),
					formatSnapshotStatus(s.GetStatus()),
					formatSnapshotOrigin(s.GetOrigin()),
					escapeControl(orDash(s.GetSourceEnvironmentId())),
					escapeControl(formatSnapshotTemplate(s.GetTemplate())),
					formatSnapshotTime(s.GetCreateTime()),
				); err != nil {
					return err
				}
			}
			if err := tw.Flush(); err != nil {
				return err
			}
			if tok := resp.GetNextPageToken(); tok != "" {
				_, err = fmt.Fprintf(out, "next page token: %s\n", escapeControl(tok))
				return err
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&includeInternal, "include-internal", false, "include internal fork-* snapshots created by fork without --snapshot-id")
	cmd.Flags().StringArrayVar(&rawSelectors, "label-selector", nil, "exact-match label filter as key=value (repeat for multiple labels; duplicate keys are rejected; requires snapshot_policy)")
	cmd.Flags().Int32Var(&pageSize, "page-size", 0, fmt.Sprintf("read one page of this many tags from Substrate (0 uses the server default %d; values above %d are capped to %d)", apiservice.DefaultListPageSize, apiservice.MaxListPageSize, apiservice.MaxListPageSize))
	cmd.Flags().StringVar(&pageToken, "page-token", "", "read one page starting at the next_page_token of a previous list call")
	cmd.Flags().BoolVar(&asJSON, "json", false, "print the snapshots and next_page_token as JSON")
	return cmd
}

func newSnapshotDeleteCommand(endpoint, atespace *string, auth *authFlags) *cobra.Command {
	var force bool
	cmd := &cobra.Command{
		Use:   "delete <id>",
		Short: "Delete a snapshot",
		Long: "Delete a snapshot in the atespace. Without --force, a server with the snapshot store\n" +
			"off refuses the delete while any environment in the atespace still borrows the snapshot.\n" +
			"With the snapshot store on (--environment-store=configmaps), the server marks the snapshot\n" +
			"deleting and removes it after a 60 s grace window once no environment borrows it. With\n" +
			"--force, the server skips the borrower check and deletes the tag directly, making any\n" +
			"borrowing environment unrecoverable. Substrate golden tags and tags outside\n" +
			"TAG_SCOPE_ATESPACE stay refused even with --force.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if args[0] == "" {
				return errors.New("snapshot id must not be empty")
			}
			if err := checkSnapshotAtespace(cmd, *atespace); err != nil {
				return err
			}
			client, err := auth.newClient(cmd, *endpoint)
			if err != nil {
				return err
			}
			defer client.Close()

			return client.DeleteSnapshot(cmd.Context(), &ateenvv1alpha.DeleteSnapshotRequest{
				Id:       args[0],
				Atespace: *atespace,
				Force:    force,
			})
		},
	}
	cmd.Flags().BoolVar(&force, "force", false, "skip the borrower check and delete the snapshot directly (any borrowing environment becomes unrecoverable; golden tags and tags outside TAG_SCOPE_ATESPACE stay refused)")
	return cmd
}

func newSnapshotTTLCommand(endpoint, atespace *string, auth *authFlags) *cobra.Command {
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "ttl <id> <duration>",
		Short: "Set or clear a snapshot's time to live",
		Long: "Set a snapshot's deadline to the server's current time plus <duration> (a Go duration\n" +
			"such as 30m or 24h), or pass 0 (or 0s) to clear the deadline. Requires the server's\n" +
			"snapshot_policy feature (--environment-store=configmaps).",
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			if args[0] == "" {
				return errors.New("snapshot id must not be empty")
			}
			ttl, err := time.ParseDuration(args[1])
			if err != nil {
				return fmt.Errorf("invalid duration %q: %w", args[1], err)
			}
			if ttl < 0 {
				return fmt.Errorf("duration must not be negative, got %s", ttl)
			}
			if err := checkSnapshotAtespace(cmd, *atespace); err != nil {
				return err
			}
			client, err := auth.newClient(cmd, *endpoint)
			if err != nil {
				return err
			}
			defer client.Close()

			snap, err := client.SetSnapshotTimeToLive(cmd.Context(), &ateenvv1alpha.SetSnapshotTimeToLiveRequest{
				Id:         args[0],
				Atespace:   *atespace,
				TimeToLive: durationpb.New(ttl),
			})
			if err != nil {
				return err
			}
			return writeSnapshot(cmd.OutOrStdout(), snap, asJSON)
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, "print the updated snapshot as JSON")
	return cmd
}

func writeProtoJSON(out io.Writer, msg proto.Message) error {
	b, err := protojson.MarshalOptions{UseProtoNames: true, EmitUnpopulated: true}.Marshal(msg)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(out, "%s\n", b)
	return err
}

func writeSnapshot(out io.Writer, s *ateenvv1alpha.Snapshot, asJSON bool) error {
	if asJSON {
		return writeProtoJSON(out, s)
	}
	if _, err := fmt.Fprintf(out,
		"id: %s\natespace: %s\nsource environment: %s\ntemplate: %s\ntemplate uid: %s\nstatus: %s\norigin: %s\ncreate time: %s\n",
		escapeControl(s.GetId()),
		escapeControl(s.GetAtespace()),
		escapeControl(orDash(s.GetSourceEnvironmentId())),
		escapeControl(formatSnapshotTemplate(s.GetTemplate())),
		escapeControl(orDash(s.GetTemplateUid())),
		formatSnapshotStatus(s.GetStatus()),
		formatSnapshotOrigin(s.GetOrigin()),
		formatSnapshotTime(s.GetCreateTime()),
	); err != nil {
		return err
	}
	if exp := s.GetExpireTime(); exp != nil {
		if _, err := fmt.Fprintf(out, "expire time: %s\n", formatSnapshotTime(exp)); err != nil {
			return err
		}
	}
	if labels := s.GetLabels(); len(labels) > 0 {
		keys := slices.Sorted(maps.Keys(labels))
		items := make([]string, 0, len(keys))
		for _, k := range keys {
			items = append(items, escapeControl(k)+"="+escapeControl(labels[k]))
		}
		if _, err := fmt.Fprintf(out, "labels: %s\n", strings.Join(items, ",")); err != nil {
			return err
		}
	}
	return nil
}

func formatSnapshotStatus(st ateenvv1alpha.SnapshotStatus) string {
	return strings.ToLower(strings.TrimPrefix(st.String(), "SNAPSHOT_STATUS_"))
}

func formatSnapshotOrigin(orig ateenvv1alpha.SnapshotOrigin) string {
	return strings.ToLower(strings.TrimPrefix(orig.String(), "SNAPSHOT_ORIGIN_"))
}

func formatSnapshotTemplate(t *ateenvv1alpha.Template) string {
	if t == nil || t.GetName() == "" {
		return "-"
	}
	if t.GetAtespace() == "" {
		return t.GetName()
	}
	return t.GetAtespace() + "/" + t.GetName()
}

func formatSnapshotTime(ts *timestamppb.Timestamp) string {
	if !ts.IsValid() {
		return "-"
	}
	return ts.AsTime().UTC().Format(time.RFC3339)
}

func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}
