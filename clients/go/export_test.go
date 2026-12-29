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

package env

import (
	"context"
	"io"
	"testing"
	"time"

	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/grpc/metadata"
)

// SetPollBoundsForTest sets the first and the largest interval between the
// polls of a ShellRequest.Poll run on c, so a test of many polls runs fast.
func SetPollBoundsForTest(c *Client, minPoll, maxPoll time.Duration) {
	c.pollMin, c.pollMax = minPoll, maxPoll
}

// PollRetries is how many consecutive transient poll errors a
// ShellRequest.Poll run tolerates.
const PollRetries = pollRetries

// OutputAttempts is how many StreamProcessOutput attempts in a row may
// deliver no message before a follow of the output fails.
const OutputAttempts = outputAttempts

// SetOutputWindowForTest sets how long a follow stream of c stays open before
// the client ends it and reopens it, and the age at which a Process.Attach
// input stream rotates before the next read, so a test of the window runs fast.
func SetOutputWindowForTest(c *Client, window time.Duration) {
	c.outputWindow = window
}

// FollowOutputForTest follows p's output from offset 0 into stdout and
// stderr, calling reconnected after each stream reopened following a
// failure delivers its headers or its first message, and returns the exit
// message and the count of reopens after a failure.
func FollowOutputForTest(ctx context.Context, p *Process, stdout, stderr io.Writer, reconnected func()) (*ateenvv1alpha.Process, int, error) {
	out := followedOutput{stdout: stdout, stderr: stderr, reconnected: reconnected}
	err := p.followOutput(ctx, true, 0, &out)
	return out.exit, out.resumes, err
}

// JitteredForTest is the backoff jitter of an output reopen.
func JitteredForTest(d time.Duration) time.Duration { return jittered(d) }

// SetRPCSemconvModeForTest sets the rpc.* convention of rpcAttrs ("new",
// "old" or "dup") for the rest of t, so that a test does not depend on the
// OTEL_SEMCONV_STABILITY_OPT_IN of the process that runs it.
func SetRPCSemconvModeForTest(t testing.TB, mode string) {
	t.Helper()
	prev := rpcSemconvMode
	rpcSemconvMode = mode
	t.Cleanup(func() { rpcSemconvMode = prev })
}

func ImageRefAttrForTest(ref string) string        { return imageRefAttr(ref) }
func ExecutableForTest(line string) string         { return executable(line) }
func ExecutableWordsForTest(words []string) string { return executableWords(words) }
func ParseRPCSemconvModeForTest(val string) string { return parseRPCSemconvMode(val) }
func RPCAttrsForTest(svc, method, target string) []attribute.KeyValue {
	return rpcAttrs(svc, method, target)
}
func FromGRPCErrorForTest(err error) error { return fromGRPCError(err) }
func MarkStartFailureForTest(ctx context.Context, err error, reason string) error {
	md := metadata.Pairs(StartFailureKey, reason)
	return mark(ctx, err, md)
}

var NonEmptyForTest = nonEmpty

// NewProbeEnvForTest builds an Env backed by an in-memory EnvironmentServiceClient
// so property tests can run Env.Probe and Env.IsAlive without a network socket.
func NewProbeEnvForTest(atespace, id string, svc ateenvv1alpha.EnvironmentServiceClient) *Env {
	return &Env{
		id:       id,
		atespace: atespace,
		client:   &Client{},
		conn:     &conn{env: svc},
	}
}

// EnvIdentityForTest returns e's latched (uid, guestBootID) under e.identityMu.
func EnvIdentityForTest(e *Env) (string, string) {
	e.identityMu.Lock()
	defer e.identityMu.Unlock()
	return e.uid, e.guestBootID
}

// SpanOperationsForTest lists the span operations shared with the Python
// client in proto/testdata/client-parity/spans.json. opAttach stays out until
// the Python client adds attach.
var SpanOperationsForTest = []string{
	opCreateEnvironment,
	opGetEnvironment,
	opListEnvironments,
	opSuspendEnvironment,
	opDeleteEnvironment,
	opSetEnvironmentTimeToLive,
	opForkEnvironment,
	opCreateSnapshot,
	opGetSnapshot,
	opListSnapshots,
	opDeleteSnapshot,
	opSetSnapshotTimeToLive,
	opSetEnvironmentEgressPolicy,
	opGetEnvironmentEgressPolicy,
	opCheckEnvironmentEgress,
	opProbeEnvironment,
	opStartProcess,
	opExec,
	opReadFile,
	opWriteFile,
	opGetServerInfo,
	opGetImageStatus,
	opEnsureImageTemplate,
	opListPlacementDomains,
	opWarmImage,
	opCheckImagePull,
	opMintPortCapability,
}
