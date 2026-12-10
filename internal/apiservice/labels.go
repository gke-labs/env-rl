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

package apiservice

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sort"
	"sync"
	"unicode/utf8"

	"github.com/agent-substrate/env/internal/ate"
	"github.com/agent-substrate/env/internal/envstore"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	// MaxLabels is the maximum number of labels on an environment or selector.
	MaxLabels = 32
	// MaxLabelKeyBytes is the maximum byte length of a label key.
	MaxLabelKeyBytes = 63
	// MaxLabelValueBytes is the maximum byte length of a label value.
	MaxLabelValueBytes = 256
	// listByLabelWorkers bounds concurrent Substrate Get calls during label
	// selector paging.
	listByLabelWorkers = 16
)

// truncateForError returns s unchanged when len(s) <= maxBytes, or the
// longest UTF-8 rune-aligned prefix of at most maxBytes bytes followed by "...".
func truncateForError(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	cut := 0
	for cut < len(s) {
		_, size := utf8.DecodeRuneInString(s[cut:])
		if cut+size > maxBytes {
			break
		}
		cut += size
	}
	return s[:cut] + "..."
}

// validateLabels enforces EM-4's label limits (at most 32 entries, 1–63 byte
// printable ASCII 0x20..0x7e keys, <= 256 byte valid UTF-8 values). It checks
// keys in sorted order so errors are deterministic and name the offending
// label with InvalidArgument.
func validateLabels(field string, labels map[string]string) error {
	if len(labels) == 0 {
		return nil
	}
	if len(labels) > MaxLabels {
		return status.Errorf(codes.InvalidArgument, "%s has %d labels; at most %d are allowed", field, len(labels), MaxLabels)
	}
	for _, k := range slices.Sorted(maps.Keys(labels)) {
		if len(k) == 0 {
			return status.Errorf(codes.InvalidArgument, "%s has an empty label key", field)
		}
		if len(k) > MaxLabelKeyBytes {
			return status.Errorf(codes.InvalidArgument, "%s label %q key is %d bytes; at most %d bytes are allowed", field, truncateForError(k, MaxLabelKeyBytes), len(k), MaxLabelKeyBytes)
		}
		for i := 0; i < len(k); i++ {
			b := k[i]
			if b < 0x20 || b > 0x7e {
				return status.Errorf(codes.InvalidArgument, "%s label %q key must be printable ASCII (0x20..0x7e)", field, k)
			}
		}
		v := labels[k]
		if !utf8.ValidString(v) {
			return status.Errorf(codes.InvalidArgument, "%s label %q value is not valid UTF-8", field, k)
		}
		if len(v) > MaxLabelValueBytes {
			return status.Errorf(codes.InvalidArgument, "%s label %q value is %d bytes; at most %d bytes are allowed", field, k, len(v), MaxLabelValueBytes)
		}
	}
	return nil
}

// attachRecord applies the record's deadline and labels to env.
func attachRecord(env *ateenvv1alpha.Environment, r envstore.Record) {
	if !r.ExpireTime.IsZero() {
		env.ExpireTime = timestamppb.New(r.ExpireTime)
	}
	if len(r.Labels) > 0 {
		env.Labels = maps.Clone(r.Labels)
	}
}

// listEnvironmentsByLabels implements EM-G / EM-5 / EM-8: validates pageToken
// as a DNS-1123 label (AE-8: opaque Substrate cursors from unfiltered lists are
// InvalidArgument), takes matching IDs in sorted order from the informer,
// slices up to size strictly after pageToken, and fetches each matched actor via
// GetActor (bounded by listByLabelWorkers). Missing actors (NotFound) and
// UID-mismatched orphans are skipped, next_page_token is the last ID taken
// before status filtering (empty when no matches follow), and statuses filter
// the fetched actors afterwards.
func (s *Server) listEnvironmentsByLabels(
	ctx context.Context,
	atespace string,
	selector map[string]string,
	size int32,
	pageToken string,
	keep map[ateenvv1alpha.EnvironmentStatus]bool,
) (*ateenvv1alpha.ListEnvironmentsResponse, error) {
	if pageToken != "" && (len(pageToken) > maxShortNameLen || !shortName.MatchString(pageToken)) {
		if len(pageToken) > maxShortNameLen {
			return nil, status.Errorf(codes.InvalidArgument, "page_token %q (%d bytes) is not a valid environment id", truncateForError(pageToken, maxShortNameLen), len(pageToken))
		}
		return nil, status.Errorf(codes.InvalidArgument, "page_token %q is not a valid environment id", pageToken)
	}
	matches := s.Store.Match(atespace, selector)
	if pageToken != "" {
		idx := sort.Search(len(matches), func(i int) bool {
			return matches[i].ID > pageToken
		})
		matches = matches[idx:]
	}
	if len(matches) == 0 {
		return &ateenvv1alpha.ListEnvironmentsResponse{}, nil
	}

	limit := min(len(matches), int(size))
	page := matches[:limit]
	var next string
	if len(matches) > limit {
		next = page[len(page)-1].ID
	}

	actors := make([]*ateapipb.Actor, len(page))
	errs := make([]error, len(page))
	fetchCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	sem := make(chan struct{}, min(len(page), listByLabelWorkers))
	var wg sync.WaitGroup
	for i, r := range page {
		wg.Add(1)
		go func(i int, r envstore.Record) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-fetchCtx.Done():
				errs[i] = status.FromContextError(fetchCtx.Err()).Err()
				return
			}
			actor, err := s.client.Get(fetchCtx, atespace, r.ID)
			if err != nil {
				if errors.Is(err, ate.ErrNotFound) {
					return
				}
				errs[i] = err
				cancel()
				return
			}
			if actor.GetMetadata().GetUid() == r.UID {
				actors[i] = actor
			}
		}(i, r)
	}
	wg.Wait()

	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	var firstErr error
	for _, err := range errs {
		if err == nil {
			continue
		}
		// Caller cancellation and deadline expiry already returned above via
		// ctx.Err(), so any Canceled seen here comes from our own cancel()
		// triggered by another goroutine's error (or Substrate answering
		// Canceled); prefer the first non-canceled error.
		if errors.Is(err, context.Canceled) || status.Code(err) == codes.Canceled {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		firstErr = err
		break
	}
	if firstErr != nil {
		return nil, toGRPCError(firstErr)
	}

	resp := &ateenvv1alpha.ListEnvironmentsResponse{NextPageToken: next}
	for i, r := range page {
		actor := actors[i]
		if actor == nil {
			continue
		}
		env := ActorToEnvironment(actor)
		attachRecord(env, r)
		if len(keep) > 0 && !keep[env.GetStatus()] {
			continue
		}
		resp.Environments = append(resp.Environments, env)
	}
	return resp, nil
}
