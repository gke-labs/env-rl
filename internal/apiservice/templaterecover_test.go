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
	"testing"
	"time"

	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// A create that waits for the recreate of its template (the write lock)
// gives up when its context ends, and takes the read lock once the recreate
// is done.
func TestImageTemplateLockReadHonorsContext(t *testing.T) {
	var l imageTemplateLock
	l.mu.Lock()

	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := l.rlock(ctx); status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("rlock while the write lock is held: %v, want DeadlineExceeded", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("rlock took %s, want it to end at the deadline", elapsed)
	}

	l.mu.Unlock()
	if err := l.rlock(t.Context()); err != nil {
		t.Fatalf("rlock after the write lock is released: %v", err)
	}
	l.mu.RUnlock()
}

// AE-5: imageRepository strips @digest and any :tag after the last '/' while
// keeping registry ports intact.
func TestImageRepository(t *testing.T) {
	const digest = "@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	cases := []struct {
		ref  string
		want string
	}{
		{"docker.io/library/python" + digest, "docker.io/library/python"},
		{"docker.io/library/python:3.12" + digest, "docker.io/library/python"},
		{"localhost:5000/swe/task-1" + digest, "localhost:5000/swe/task-1"},
		{"localhost:5000/swe/task-1:v1" + digest, "localhost:5000/swe/task-1"},
		{"[::1]:5000/swe/task-1" + digest, "[::1]:5000/swe/task-1"},
		{"[::1]:5000/swe/task-1:v1" + digest, "[::1]:5000/swe/task-1"},
		{"python" + digest, "python"},
		{"python:3.12" + digest, "python"},
	}
	for _, tc := range cases {
		if got := imageRepository(tc.ref); got != tc.want {
			t.Errorf("imageRepository(%q) = %q, want %q", tc.ref, got, tc.want)
		}
	}
}

// AE-5: a repository recorded as failed cannot trigger an immediate cross-repo
// recreate until failedTemplateRecreateAfter passes, and expired entries are
// pruned on write.
func TestRecreateDueFailedRepoExpiry(t *testing.T) {
	const digest = "@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	repoA := "docker.io/library/python"
	repoB := "mirror.example.com/library/python"
	t0 := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)

	var l imageTemplateLock
	l.mu.Lock()
	defer l.mu.Unlock()

	l.recordFailedRepo(repoA, t0, t0.Add(time.Minute))
	tmplB := &ateapipb.ActorTemplate{
		Metadata:   &ateapipb.ResourceMetadata{Uid: "u2", UpdateTime: timestamppb.New(t0.Add(2 * time.Minute))},
		Containers: []*ateapipb.Container{{Image: repoB + digest}},
		Status:     &ateapipb.ActorTemplateStatus{GoldenSnapshotStatus: &ateapipb.GoldenSnapshotStatus{ErrorMessage: "boom"}},
	}
	if l.recreateDue(tmplB, repoA+digest, t0.Add(failedTemplateRecreateAfter-time.Second)) {
		t.Fatal("recreateDue returned true before failedTemplateRecreateAfter elapsed for repoA")
	}
	if l.recreateDue(tmplB, repoA+":3.12"+digest, t0.Add(failedTemplateRecreateAfter-time.Second)) {
		t.Fatal("recreateDue returned true for tagged repoA before failedTemplateRecreateAfter elapsed")
	}
	if !l.recreateDue(tmplB, repoA+digest, t0.Add(failedTemplateRecreateAfter)) {
		t.Fatal("recreateDue returned false once failedTemplateRecreateAfter elapsed for repoA")
	}

	// Recording repoB after repoA expires drops repoA; when both are expired the map is cleared.
	l.recordFailedRepo(repoB, t0.Add(2*time.Minute), t0.Add(failedTemplateRecreateAfter))
	if _, ok := l.failedRepos[repoA]; ok {
		t.Errorf("expired %q remained in failedRepos", repoA)
	}
	l.recordFailedRepo(repoA, t0, t0.Add(failedTemplateRecreateAfter+2*time.Minute))
	if l.failedRepos != nil {
		t.Errorf("failedRepos = %v, want nil when all entries expired", l.failedRepos)
	}

	// Zero failedAt falls back to now so a template without timestamps still backs off.
	l.recordFailedRepo(repoA, time.Time{}, t0.Add(time.Minute))
	if !l.recentlyFailed(repoA, t0.Add(failedTemplateRecreateAfter)) {
		t.Fatal("zero failedAt did not fall back to now")
	}
}
