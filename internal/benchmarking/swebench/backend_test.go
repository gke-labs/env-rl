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

package swebench

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"google.golang.org/protobuf/types/known/durationpb"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	env "github.com/gke-labs/env-rl/clients/go"
	"github.com/gke-labs/env-rl/guest"
	"github.com/gke-labs/env-rl/internal/apiservice"
	"github.com/gke-labs/env-rl/internal/ate"
	"github.com/gke-labs/env-rl/internal/internaltest/fakecontrol"
	"github.com/gke-labs/env-rl/internal/internaltest/fakerouter"
	ateenvv1alpha "github.com/gke-labs/env-rl/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// fakeAPI is an in-process ate-env API: enough of the environment, process
// and file services for the backend's start, poll and read path.
type fakeAPI struct {
	ateenvv1alpha.UnimplementedEnvironmentServiceServer
	ateenvv1alpha.UnimplementedProcessServiceServer
	ateenvv1alpha.UnimplementedFileSystemServiceServer

	mu sync.Mutex
	// pollsUntilExit is how many GetProcess calls a process stays running;
	// unavailableStarts is how many StartProcess calls answer Unavailable
	// first.
	pollsUntilExit    int
	unavailableStarts int
	exitCode          int32
	stdout, stderr    string

	// suspendUnavailable is how many SuspendEnvironment calls answer
	// Unavailable first.
	suspendUnavailable int
	// deleteRateLimited is how many DeleteEnvironment calls answer a 429
	// first; deleteCalls counts every call.
	deleteRateLimited int
	deleteCalls       int

	nextID    int
	polls     map[string]int
	exited    map[string]bool
	killed    []string
	created   []string
	deleted   []string
	commands  []string
	suspended []string
	// suspendModes is the mode of each SuspendEnvironment call, in order.
	suspendModes []ateenvv1alpha.SuspendMode
	// features, when set, is what GetServerInfo reports; nil leaves it
	// Unimplemented, as an ate-env-api that predates the RPC answers.
	features []string

	// Placement, for the pre-flight: the nodes of each domain (the value of
	// the ate-env/domain selector label), handed out round-robin per create,
	// or always the first with sameNode; the node and selector per
	// environment; the derived templates and their golden state, which
	// turns READY after goldenReadyAfter status calls unless goldenFail
	// names the image.
	domainNodes      map[string][]string
	domainCounter    map[string]int
	sameNode         bool
	nodes            map[string]string
	selectors        map[string]map[string]string
	templates        map[string]bool
	statusCalls      map[string]int
	goldenReadyAfter int
	goldenFail       map[string]string
	goldenDisabled   bool
	// createFailAfter makes every CreateEnvironment after that many fail
	// with createFailCode: ResourceExhausted, as a full pool does, when it
	// is unset.
	createFailAfter int
	createFailCode  codes.Code
	// existing names environments another pass or a user holds: a create
	// with one of these ids fails with AlreadyExists and makes nothing.
	existing map[string]bool
	// deleteFail names environments whose delete fails with Internal and
	// leaves them in place, as a CRASHED actor's does today. deleteNotFound
	// names environments whose delete answers NotFound: gone already.
	deleteFail     map[string]bool
	deleteNotFound map[string]bool
	// goldenPendingForever names images whose golden never gets ready.
	goldenPendingForever map[string]bool
	// statusUnavailableFirst is how many GetImageStatus calls per image
	// answer Unavailable before one answers; templateGone names images
	// whose status reports no template (golden none) after the first
	// status call, as a template deleted during a bake does.
	statusUnavailableFirst map[string]int
	templateGone           map[string]bool
	ensured                []string
	// images is the rootfs image per environment.
	images map[string]string
	// inflight and maxInflight count the environments alive per domain.
	inflight, maxInflight map[string]int
	// onCreate, when set, runs after a create is recorded and f.mu is
	// released; it receives the server RPC context and environment ID.
	onCreate func(ctx context.Context, id string)

	// WarmImage: warmHold keeps a round's probes alive that long before the
	// fake deletes them (so concurrent calls overlap); warmUnavailableFirst
	// is how many calls fail with Unavailable before any event; warmFail,
	// when set, fails every call with it; warmCalls counts the calls and
	// warmRequests keeps the ones that ran.
	warmHold             time.Duration
	warmUnavailableFirst int
	warmFail             error
	warmCalls            int
	warmRequests         []*ateenvv1alpha.WarmImageRequest
	// warmCutAfterCreates is how many calls end with Unavailable right after
	// their first round's creates, leaving the probes in place, as an api
	// server restart does.
	warmCutAfterCreates int
	// warmMaxProbesPerNode is the fake's -warm-max-probes-per-node: a
	// request's probes_per_node above it is refused. 0 is the server's
	// default, 2.
	warmMaxProbesPerNode int
}

// fakeWarmRunID is ate-env-api's warmRunIDPattern.
var fakeWarmRunID = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]*[a-z0-9])?$`)

// warmRefusal is what ate-env-api's WarmImage refuses before it creates a
// probe (parseWarmOptions and the checks after it in
// internal/apiservice/placement.go), in the server's order and with its
// messages; nil for a request the server takes. listed is the distinct nodes
// behind the request's selector, 0 when the fake has none for it: the nodes
// are then trusted, as when the server may not list workers.
func (f *fakeAPI) warmRefusal(req *ateenvv1alpha.WarmImageRequest, listed int) error {
	maxPerNode := f.warmMaxProbesPerNode
	if maxPerNode <= 0 {
		maxPerNode = apiservice.DefaultWarmMaxProbesPerNode
	}
	perNode := int(req.GetProbesPerNode())
	switch {
	case req.GetRootfsImage() == "":
		return status.Error(codes.InvalidArgument, "rootfs_image is required")
	case req.GetNodes() < 0:
		return status.Error(codes.InvalidArgument, "nodes must be >= 0")
	case perNode < 0 || perNode > apiservice.MaxWarmProbesPerNode:
		return status.Errorf(codes.InvalidArgument, "probes_per_node must be between 1 and %d", apiservice.MaxWarmProbesPerNode)
	case perNode > maxPerNode:
		return status.Errorf(codes.InvalidArgument, "probes_per_node %d exceeds the %d probes per node this server runs on one worker selector at once (ate-env-api -warm-max-probes-per-node)", perNode, maxPerNode)
	case req.GetMaxRounds() < 0 || req.GetMaxRounds() > apiservice.MaxWarmRounds:
		return status.Errorf(codes.InvalidArgument, "max_rounds must be between 1 and %d", apiservice.MaxWarmRounds)
	case req.GetProbeTimeout() != nil && req.GetProbeTimeout().AsDuration() <= 0:
		return status.Error(codes.InvalidArgument, "probe_timeout must be positive")
	case req.GetRunId() != "" && (len(req.GetRunId()) > 20 || !fakeWarmRunID.MatchString(req.GetRunId())):
		return status.Errorf(codes.InvalidArgument, "run_id must match %s and be at most 20 characters", fakeWarmRunID)
	}
	if perNode == 0 {
		perNode = min(apiservice.DefaultWarmProbesPerNode, maxPerNode)
	}
	wanted := int(req.GetNodes())
	if listed > 0 {
		if wanted > listed {
			return status.Errorf(codes.InvalidArgument, "nodes %d exceeds the %d nodes the selector's workers run on", wanted, listed)
		}
		if wanted == 0 {
			wanted = listed
		}
	}
	if wanted*perNode > apiservice.MaxWarmProbes {
		return status.Errorf(codes.InvalidArgument, "%d nodes x %d probes per node exceed the %d probes a round may start", wanted, perNode, apiservice.MaxWarmProbes)
	}
	return nil
}

// WarmImage mirrors ate-env-api's: a request the server refuses is refused
// (warmRefusal), then rounds of nodes x probes_per_node probes
// named <run>-<round>-<slot>, created through CreateEnvironment (so the
// fake's create knobs apply), held for warmHold, deleted through
// DeleteEnvironment (so deleteFail lists them undeleted); a probe event per
// probe, then the coverage. A name that exists already fails the probe and
// is not deleted. A cancelled call deletes what it created and ends in
// Canceled.
func (f *fakeAPI) WarmImage(req *ateenvv1alpha.WarmImageRequest, stream grpc.ServerStreamingServer[ateenvv1alpha.WarmImageEvent]) error {
	f.mu.Lock()
	f.warmCalls++
	if f.warmFail != nil {
		f.mu.Unlock()
		return f.warmFail
	}
	if f.warmUnavailableFirst > 0 {
		f.warmUnavailableFirst--
		f.mu.Unlock()
		return status.Error(codes.Unavailable, "api server restarting")
	}
	domain := req.GetWorkerSelector()["ate-env/domain"]
	distinct := map[string]bool{}
	for _, n := range f.domainNodes[domain] {
		distinct[n] = true
	}
	if err := f.warmRefusal(req, len(distinct)); err != nil {
		f.mu.Unlock()
		return err
	}
	f.warmRequests = append(f.warmRequests, req)
	wanted := int(req.GetNodes())
	if wanted == 0 {
		wanted = len(distinct)
	}
	maxPerNode := f.warmMaxProbesPerNode
	hold := f.warmHold
	f.mu.Unlock()
	if wanted == 0 {
		return status.Errorf(codes.FailedPrecondition, "no active worker matches the selector %v", req.GetWorkerSelector())
	}
	perNode := int(req.GetProbesPerNode())
	if perNode == 0 {
		perNode = apiservice.DefaultWarmProbesPerNode
		if maxPerNode > 0 {
			perNode = min(perNode, maxPerNode)
		}
	}
	rounds := int(req.GetMaxRounds())
	if rounds == 0 {
		rounds = 3
	}
	runID := req.GetRunId()
	if runID == "" {
		runID = "warm-fake"
	}
	ctx := stream.Context()
	covered := map[string]bool{}
	cov := &ateenvv1alpha.WarmImageCoverage{Wanted: int32(wanted)}
	for round := 1; round <= rounds && len(covered) < wanted && ctx.Err() == nil; round++ {
		cov.Rounds = int32(round)
		var created []string
		started, failed := 0, 0
		for k := 0; k < wanted*perNode && ctx.Err() == nil; k++ {
			id := fmt.Sprintf("%s-%d-%d", runID, round, k)
			started++
			cov.Probes++
			probe := &ateenvv1alpha.WarmProbe{Id: id, Round: int32(round), Duration: durationpb.New(5 * time.Millisecond)}
			_, err := f.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
				Id: id, Atespace: req.GetAtespace(), Template: req.GetTemplate(), RootfsImage: req.GetRootfsImage(), WorkerSelector: req.GetWorkerSelector(),
			})
			if err != nil {
				probe.Error = err.Error()
			} else {
				created = append(created, id)
				f.mu.Lock()
				probe.Node = f.nodes[id]
				f.mu.Unlock()
				if probe.Node == "" {
					probe.Error = "running but the control plane reports no node"
				}
			}
			if probe.Error != "" {
				failed++
				cov.Failed++
				cov.Error = probe.Error
			} else {
				covered[probe.Node] = true
			}
			_ = stream.Send(&ateenvv1alpha.WarmImageEvent{Event: &ateenvv1alpha.WarmImageEvent_Probe{Probe: probe}})
		}
		f.mu.Lock()
		cut := f.warmCutAfterCreates > 0
		if cut {
			f.warmCutAfterCreates--
		}
		f.mu.Unlock()
		if cut {
			return status.Error(codes.Unavailable, "api server restarted; its probes stay")
		}
		if hold > 0 {
			select {
			case <-time.After(hold):
			case <-ctx.Done():
			}
		}
		for _, id := range created {
			// As the server does: a delete that answers NotFound is gone.
			if _, err := f.DeleteEnvironment(context.Background(), &ateenvv1alpha.DeleteEnvironmentRequest{Id: id, Atespace: req.GetAtespace()}); err != nil && status.Code(err) != codes.NotFound {
				cov.UndeletedProbes = append(cov.UndeletedProbes, id)
			}
		}
		if started > 0 && failed == started {
			break
		}
	}
	if ctx.Err() != nil {
		return status.FromContextError(ctx.Err()).Err()
	}
	for n := range covered {
		cov.Nodes = append(cov.Nodes, n)
	}
	sort.Strings(cov.Nodes)
	cov.Complete = len(covered) >= wanted
	return stream.Send(&ateenvv1alpha.WarmImageEvent{Event: &ateenvv1alpha.WarmImageEvent_Coverage{Coverage: cov}})
}

func (f *fakeAPI) GetServerInfo(context.Context, *ateenvv1alpha.GetServerInfoRequest) (*ateenvv1alpha.GetServerInfoResponse, error) {
	if f.features == nil {
		return nil, status.Error(codes.Unimplemented, "unknown method GetServerInfo")
	}
	return &ateenvv1alpha.GetServerInfoResponse{Server: "sandboxenv-rl", Version: "test", Features: f.features}, nil
}

func (f *fakeAPI) CreateEnvironment(ctx context.Context, req *ateenvv1alpha.CreateEnvironmentRequest) (*ateenvv1alpha.CreateEnvironmentResponse, error) {
	resp, cb, err := func() (*ateenvv1alpha.CreateEnvironmentResponse, func(context.Context, string), error) {
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.createFailAfter > 0 && len(f.created) >= f.createFailAfter {
			if f.createFailCode != codes.OK && f.createFailCode != codes.ResourceExhausted {
				return nil, nil, status.Error(f.createFailCode, "the control plane cut the create off")
			}
			return nil, nil, status.Error(codes.ResourceExhausted, "no worker has room for the actor")
		}
		if f.existing[req.GetId()] {
			return nil, nil, status.Errorf(codes.AlreadyExists, "environment %q already exists", req.GetId())
		}
		f.created = append(f.created, req.GetId())
		f.selectors[req.GetId()] = req.GetWorkerSelector()
		f.images[req.GetId()] = req.GetRootfsImage()
		domain := req.GetWorkerSelector()["ate-env/domain"]
		node := "node-any"
		if list := f.domainNodes[domain]; len(list) > 0 {
			idx := 0
			if !f.sameNode {
				key := domain + "\x00" + req.GetRootfsImage()
				idx = f.domainCounter[key] % len(list)
				f.domainCounter[key]++
			}
			node = list[idx]
		}
		f.nodes[req.GetId()] = node
		f.inflight[domain]++
		f.maxInflight[domain] = max(f.maxInflight[domain], f.inflight[domain])
		return &ateenvv1alpha.CreateEnvironmentResponse{
			Environment: &ateenvv1alpha.Environment{
				Id:             req.GetId(),
				Atespace:       req.GetAtespace(),
				WorkerSelector: req.GetWorkerSelector(),
			},
		}, f.onCreate, nil
	}()
	if err != nil {
		return nil, err
	}
	if cb != nil {
		cb(ctx, req.GetId())
	}
	return resp, nil
}

func (f *fakeAPI) GetEnvironment(_ context.Context, req *ateenvv1alpha.GetEnvironmentRequest) (*ateenvv1alpha.GetEnvironmentResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	node, ok := f.nodes[req.GetId()]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "environment %q not found", req.GetId())
	}
	return &ateenvv1alpha.GetEnvironmentResponse{Environment: &ateenvv1alpha.Environment{
		Id: req.GetId(), Atespace: req.GetAtespace(), Node: node, WorkerSelector: f.selectors[req.GetId()],
		Status: ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING,
	}}, nil
}

func (f *fakeAPI) imageStatusLocked(image string) *ateenvv1alpha.ImageStatus {
	digest := image[strings.LastIndex(image, ":")+1:]
	st := &ateenvv1alpha.ImageStatus{
		RootfsImage: image,
		Template:    &ateenvv1alpha.Template{Name: "default-template-" + digest[:12], Atespace: "ate-env"},
		Golden:      ateenvv1alpha.GoldenSnapshotState_GOLDEN_SNAPSHOT_STATE_NONE,
	}
	if !f.templates[image] {
		return st
	}
	st.TemplateExists = true
	f.statusCalls[image]++
	switch {
	case f.goldenDisabled:
	case f.goldenPendingForever[image]:
		st.Golden = ateenvv1alpha.GoldenSnapshotState_GOLDEN_SNAPSHOT_STATE_PENDING
	case f.goldenFail[image] != "":
		st.Golden = ateenvv1alpha.GoldenSnapshotState_GOLDEN_SNAPSHOT_STATE_FAILED
		st.GoldenError = f.goldenFail[image]
	case f.statusCalls[image] > f.goldenReadyAfter:
		st.Golden = ateenvv1alpha.GoldenSnapshotState_GOLDEN_SNAPSHOT_STATE_READY
		st.GoldenTag = "golden-" + digest[:12]
	default:
		st.Golden = ateenvv1alpha.GoldenSnapshotState_GOLDEN_SNAPSHOT_STATE_PENDING
	}
	return st
}

func (f *fakeAPI) GetImageStatus(_ context.Context, req *ateenvv1alpha.GetImageStatusRequest) (*ateenvv1alpha.ImageStatus, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !strings.Contains(req.GetRootfsImage(), "@sha256:") {
		return nil, status.Error(codes.InvalidArgument, "image is not pinned by digest")
	}
	if f.statusUnavailableFirst[req.GetRootfsImage()] > 0 {
		f.statusUnavailableFirst[req.GetRootfsImage()]--
		return nil, status.Error(codes.Unavailable, "api server restarting")
	}
	st := f.imageStatusLocked(req.GetRootfsImage())
	if f.templateGone[req.GetRootfsImage()] && f.statusCalls[req.GetRootfsImage()] > 1 {
		st = &ateenvv1alpha.ImageStatus{Template: st.GetTemplate(), TemplateExists: false, Golden: ateenvv1alpha.GoldenSnapshotState_GOLDEN_SNAPSHOT_STATE_NONE}
	}
	return st, nil
}

func (f *fakeAPI) EnsureImageTemplate(_ context.Context, req *ateenvv1alpha.EnsureImageTemplateRequest) (*ateenvv1alpha.ImageStatus, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !strings.Contains(req.GetRootfsImage(), "@sha256:") {
		return nil, status.Error(codes.InvalidArgument, "image is not pinned by digest")
	}
	f.ensured = append(f.ensured, req.GetRootfsImage())
	f.templates[req.GetRootfsImage()] = true
	return f.imageStatusLocked(req.GetRootfsImage()), nil
}

func (f *fakeAPI) SuspendEnvironment(_ context.Context, req *ateenvv1alpha.SuspendEnvironmentRequest) (*ateenvv1alpha.SuspendEnvironmentResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.suspendModes = append(f.suspendModes, req.GetMode())
	if f.suspendUnavailable > 0 {
		f.suspendUnavailable--
		return nil, status.Error(codes.Unavailable, "while calling atelet Checkpoint: handshake timed out")
	}
	f.suspended = append(f.suspended, req.GetId())
	return &ateenvv1alpha.SuspendEnvironmentResponse{}, nil
}

func (f *fakeAPI) DeleteEnvironment(_ context.Context, req *ateenvv1alpha.DeleteEnvironmentRequest) (*ateenvv1alpha.DeleteEnvironmentResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleteCalls++
	if f.deleteRateLimited > 0 {
		f.deleteRateLimited--
		return nil, status.Error(codes.ResourceExhausted, "deleting snapshot: googleapi: Error 429: rateLimitExceeded")
	}
	if f.deleteFail[req.GetId()] {
		return nil, status.Errorf(codes.Internal, "DeleteVolumes prerequisite not met for %s", req.GetId())
	}
	if f.deleteNotFound[req.GetId()] {
		delete(f.nodes, req.GetId())
		f.inflight[f.selectors[req.GetId()]["ate-env/domain"]]--
		return nil, status.Errorf(codes.NotFound, "environment %q not found", req.GetId())
	}
	f.deleted = append(f.deleted, req.GetId())
	f.inflight[f.selectors[req.GetId()]["ate-env/domain"]]--
	return &ateenvv1alpha.DeleteEnvironmentResponse{}, nil
}

func (f *fakeAPI) StartProcess(_ context.Context, req *ateenvv1alpha.StartProcessRequest) (*ateenvv1alpha.Process, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.unavailableStarts > 0 {
		f.unavailableStarts--
		return nil, status.Error(codes.Unavailable, "router: wake timed out")
	}
	f.nextID++
	id := fmt.Sprintf("p%d", f.nextID)
	f.commands = append(f.commands, strings.Join(req.GetCommand(), " "))
	return &ateenvv1alpha.Process{ProcessId: id, State: ateenvv1alpha.ProcessState_PROCESS_STATE_RUNNING}, nil
}

func (f *fakeAPI) GetProcess(_ context.Context, req *ateenvv1alpha.GetProcessRequest) (*ateenvv1alpha.Process, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.polls[req.GetProcessId()]++
	p := &ateenvv1alpha.Process{ProcessId: req.GetProcessId(), State: ateenvv1alpha.ProcessState_PROCESS_STATE_RUNNING}
	if f.polls[req.GetProcessId()] > f.pollsUntilExit {
		f.exited[req.GetProcessId()] = true
		p.State = ateenvv1alpha.ProcessState_PROCESS_STATE_EXITED
		p.ExitCode = f.exitCode
	}
	return p, nil
}

func (f *fakeAPI) StreamProcessOutput(req *ateenvv1alpha.StreamProcessOutputRequest, stream grpc.ServerStreamingServer[ateenvv1alpha.ProcessOutput]) error {
	f.mu.Lock()
	stdout, stderr, exited, code := f.stdout, f.stderr, f.exited[req.GetProcessId()], f.exitCode
	f.mu.Unlock()
	if stdout != "" {
		if err := stream.Send(&ateenvv1alpha.ProcessOutput{Output: &ateenvv1alpha.ProcessOutput_Stdout{Stdout: []byte(stdout)}}); err != nil {
			return err
		}
	}
	if stderr != "" {
		if err := stream.Send(&ateenvv1alpha.ProcessOutput{Output: &ateenvv1alpha.ProcessOutput_Stderr{Stderr: []byte(stderr)}}); err != nil {
			return err
		}
	}
	if exited {
		return stream.Send(&ateenvv1alpha.ProcessOutput{Output: &ateenvv1alpha.ProcessOutput_Exit{Exit: &ateenvv1alpha.Process{
			ProcessId: req.GetProcessId(), State: ateenvv1alpha.ProcessState_PROCESS_STATE_EXITED, ExitCode: code}}})
	}
	return nil
}

func (f *fakeAPI) SignalProcess(_ context.Context, req *ateenvv1alpha.SignalProcessRequest) (*ateenvv1alpha.Process, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.killed = append(f.killed, req.GetProcessId())
	f.exited[req.GetProcessId()] = true
	return &ateenvv1alpha.Process{ProcessId: req.GetProcessId(), State: ateenvv1alpha.ProcessState_PROCESS_STATE_EXITED, ExitCode: 137}, nil
}

// init makes the maps the handlers write.
func (f *fakeAPI) init() {
	f.polls = map[string]int{}
	f.exited = map[string]bool{}
	f.domainCounter = map[string]int{}
	f.nodes = map[string]string{}
	f.selectors = map[string]map[string]string{}
	f.inflight = map[string]int{}
	f.maxInflight = map[string]int{}
	f.images = map[string]string{}
	f.templates = map[string]bool{}
	f.statusCalls = map[string]int{}
	if f.goldenFail == nil {
		f.goldenFail = map[string]string{}
	}
}

// newFakeBackend serves fakeAPI over an in-memory connection and returns an
// EnvBackend on it, the same path the binary uses with a real address.
func newFakeBackend(t *testing.T, api *fakeAPI) *EnvBackend {
	t.Helper()
	api.init()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	ateenvv1alpha.RegisterEnvironmentServiceServer(srv, api)
	ateenvv1alpha.RegisterProcessServiceServer(srv, api)
	ateenvv1alpha.RegisterFileSystemServiceServer(srv, api)
	go func() { _ = srv.Serve(lis) }()
	conn, err := grpc.NewClient("passthrough:///bufconn",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	c, err := env.NewClient(env.ClientOptions{GRPCConn: conn})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close(); _ = conn.Close(); srv.Stop() })
	b := &EnvBackend{client: c, atespace: "ate-env", baseTemplate: "default-template", deletes: defaultDeleteLimits()}
	return b
}

// Run maps the SDK's polled run to a Result. The polling itself (retries,
// the kill of an abandoned process) is tested in clients/go.
func TestEnvBackendRunCollectsExitAndOutput(t *testing.T) {
	api := &fakeAPI{pollsUntilExit: 1, exitCode: 4, stdout: "out", stderr: "err"}
	b := newFakeBackend(t, api)
	sb, err := b.Create(context.Background(), "e1", "reg/img@"+goodDigest)
	if err != nil {
		t.Fatal(err)
	}
	res, err := sb.Run(context.Background(), "echo hi", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if res.ExitCode != 4 || res.Stdout != "out" || res.Stderr != "err" {
		t.Fatalf("result %+v", res)
	}
	if len(api.killed) != 0 {
		t.Fatalf("a process that exited must not be killed: %v", api.killed)
	}
	if len(api.created) != 1 || api.created[0] != "e1" {
		t.Fatalf("created %v", api.created)
	}
	if !strings.HasSuffix(api.commands[0], "echo hi") {
		t.Fatalf("command %q", api.commands[0])
	}
}

func TestEnvBackendDeleteByName(t *testing.T) {
	api := &fakeAPI{}
	b := newFakeBackend(t, api)
	if err := b.Delete(context.Background(), "gone"); err != nil {
		t.Fatal(err)
	}
	if len(api.deleted) != 1 || api.deleted[0] != "gone" {
		t.Fatalf("deleted %v", api.deleted)
	}
}

// A delete the bucket rate-limits is retried until it lands, on the backend
// and on a sandbox alike.
func TestEnvBackendDeleteRetriesRateLimit(t *testing.T) {
	api := &fakeAPI{deleteRateLimited: 2}
	b := newFakeBackend(t, api)
	b.deletes.minWait, b.deletes.maxWait = time.Millisecond, 2*time.Millisecond
	if err := b.Delete(context.Background(), "busy"); err != nil {
		t.Fatalf("Delete after two 429s: %v", err)
	}
	if api.deleteCalls != 3 || len(api.deleted) != 1 || api.deleted[0] != "busy" {
		t.Fatalf("calls %d deleted %v, want 3 calls and one delete", api.deleteCalls, api.deleted)
	}
	api.deleteRateLimited, api.deleteCalls = 1, 0
	sb, err := b.Create(context.Background(), "env1", "reg/img@sha256:"+strings.Repeat("a", 64))
	if err != nil {
		t.Fatal(err)
	}
	if err := sb.Delete(context.Background()); err != nil {
		t.Fatalf("sandbox Delete after a 429: %v", err)
	}
	if api.deleteCalls != 2 {
		t.Fatalf("sandbox delete made %d calls, want 2", api.deleteCalls)
	}
}

// Retries stop at the budget and surface the last error; other errors are
// not retried at all.
func TestEnvBackendDeleteGivesUpWithinBudget(t *testing.T) {
	api := &fakeAPI{deleteRateLimited: 1000}
	b := newFakeBackend(t, api)
	b.deletes.budget, b.deletes.minWait, b.deletes.maxWait = 100*time.Millisecond, 5*time.Millisecond, 10*time.Millisecond
	err := b.Delete(context.Background(), "busy")
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("Delete past the budget: %v, want the 429 as ResourceExhausted", err)
	}
	if api.deleteCalls < 2 || api.deleteCalls > 12 {
		t.Fatalf("%d calls within a 100 ms budget at 5 to 10 ms backoff, want a few", api.deleteCalls)
	}
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{status.Error(codes.InvalidArgument, "id is required"), false},
		{status.Error(codes.FailedPrecondition, "deleting snapshot: googleapi: Error 429: rateLimitExceeded"), true},
		{status.Error(codes.FailedPrecondition, `actor: deleting "swe-1794290000-x": not running`), false},
		{status.Error(codes.ResourceExhausted, "too many requests"), true},
		// Permanent TLS failures on Unavailable must fail fast:
		{status.Error(codes.Unavailable, "connection error: desc = \"transport: authentication handshake failed: x509: certificate signed by unknown authority\""), false},
		{status.Error(codes.Unavailable, "connection error: desc = \"transport: authentication handshake failed: tls: first record does not look like a TLS handshake\""), false},
		{status.Error(codes.Unavailable, "connection error: desc = \"remote error: tls: certificate required\""), false},
		// Non-Unavailable codes carrying x509 text keep normal retry rules:
		{status.Error(codes.Internal, "x509: upstream store transient"), true},
		{status.Error(codes.ResourceExhausted, "x509: quota"), true},
		// Transient TLS handshake failures on Unavailable must still retry:
		{status.Error(codes.Unavailable, "connection error: desc = \"transport: authentication handshake failed: EOF\""), true},
		{status.Error(codes.Unavailable, "connection error: desc = \"transport: authentication handshake failed: read tcp: connection reset by peer\""), true},
		{status.Error(codes.Unavailable, "connection error: desc = \"transport: authentication handshake failed: context deadline exceeded\""), true},
	} {
		if got := isRetryableDelete(tc.err); got != tc.want {
			t.Errorf("isRetryableDelete(%v) = %v, want %v", tc.err, got, tc.want)
		}
	}
	if zero := (deleteLimits{}); zero.do(context.Background(), func(context.Context) error {
		return status.Error(codes.ResourceExhausted, "busy")
	}) == nil {
		t.Fatal("the zero deleteLimits must not retry")
	}
}

// The cap paces deletes; one that cannot run before the context's deadline
// fails at once instead of waiting.
func TestEnvBackendDeleteRateCap(t *testing.T) {
	api := &fakeAPI{}
	b := newFakeBackend(t, api)
	WithDeleteRate(2)(b)
	ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
	defer cancel()
	for i := range 2 {
		if err := b.Delete(ctx, fmt.Sprintf("e%d", i)); err != nil {
			t.Fatalf("delete %d within the burst: %v", i, err)
		}
	}
	if err := b.Delete(ctx, "e2"); err == nil || !strings.Contains(err.Error(), "delete rate cap") {
		t.Fatalf("third delete at 2/s with 400 ms left: %v, want the cap to refuse it", err)
	}
	if len(api.deleted) != 2 {
		t.Fatalf("deleted %v, want the two the burst allowed", api.deleted)
	}
	WithDeleteRate(0)(b)
	if b.deletes.limiter != nil {
		t.Fatal("WithDeleteRate(0) must remove the cap")
	}
}

// The backend's connections reach the API as that many TCP connections,
// and every call of one sandbox goes on the connection it was created on.
// NewEnvBackend takes 0 for 1.
func TestEnvBackendSpreadsConnections(t *testing.T) {
	for _, tc := range []struct{ connections, want int }{{3, 3}, {0, 1}} {
		t.Run(fmt.Sprint(tc.connections), func(t *testing.T) {
			api := &fakeAPI{pollsUntilExit: 1}
			api.init()
			// peers records the client address, one per TCP connection,
			// of each call per sandbox: from the request on a create, from
			// the x-env-id header on a guest call.
			var (
				mu    sync.Mutex
				peers = map[string]map[string]bool{}
			)
			record := func(ctx context.Context, req any) {
				id := ""
				if r, ok := req.(interface{ GetId() string }); ok {
					id = r.GetId()
				}
				if md, _ := metadata.FromIncomingContext(ctx); len(md.Get("x-env-id")) > 0 {
					id = md.Get("x-env-id")[0]
				}
				p, _ := peer.FromContext(ctx)
				mu.Lock()
				defer mu.Unlock()
				if peers[id] == nil {
					peers[id] = map[string]bool{}
				}
				peers[id][p.Addr.String()] = true
			}
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			srv := grpc.NewServer(
				grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
					record(ctx, req)
					return h(ctx, req)
				}),
				grpc.ChainStreamInterceptor(func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, h grpc.StreamHandler) error {
					record(ss.Context(), nil)
					return h(srv, ss)
				}))
			ateenvv1alpha.RegisterEnvironmentServiceServer(srv, api)
			ateenvv1alpha.RegisterProcessServiceServer(srv, api)
			go func() { _ = srv.Serve(lis) }()
			t.Cleanup(srv.Stop)

			b, err := NewEnvBackend(lis.Addr().String(), "ate-env", "default-template", tc.connections, "")
			if err != nil {
				t.Fatal(err)
			}
			defer b.Close()
			ctx := context.Background()
			for i := range 6 {
				sb, err := b.Create(ctx, fmt.Sprintf("e%d", i), "reg/img@"+goodDigest)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := sb.Run(ctx, "true", time.Minute); err != nil {
					t.Fatal(err)
				}
			}
			mu.Lock()
			defer mu.Unlock()
			all := map[string]bool{}
			for i := range 6 {
				id := fmt.Sprintf("e%d", i)
				if len(peers[id]) != 1 {
					t.Errorf("sandbox %s used %d connections, want 1: %v", id, len(peers[id]), peers[id])
				}
				maps.Copy(all, peers[id])
			}
			if len(all) != tc.want {
				t.Errorf("%d connections used, want %d: %v", len(all), tc.want, all)
			}
		})
	}
}

// authRecorder answers DeleteEnvironment and records the authorization
// metadata of each call.
type authRecorder struct {
	ateenvv1alpha.UnimplementedEnvironmentServiceServer
	mu   sync.Mutex
	seen [][]string
}

func (a *authRecorder) DeleteEnvironment(ctx context.Context, _ *ateenvv1alpha.DeleteEnvironmentRequest) (*ateenvv1alpha.DeleteEnvironmentResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	a.mu.Lock()
	a.seen = append(a.seen, md.Get("authorization"))
	a.mu.Unlock()
	return &ateenvv1alpha.DeleteEnvironmentResponse{}, nil
}

func TestNewEnvBackendSendsTheAuthToken(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	rec := &authRecorder{}
	srv := grpc.NewServer()
	ateenvv1alpha.RegisterEnvironmentServiceServer(srv, rec)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	for _, token := range []string{"s3cret", ""} {
		b, err := NewEnvBackend(lis.Addr().String(), "ate-env", "default-template", 2, token)
		if err != nil {
			t.Fatal(err)
		}
		// Two deletes reach both connections of the pool.
		for i := 0; i < 2; i++ {
			if err := b.Delete(context.Background(), fmt.Sprintf("e%d", i)); err != nil {
				t.Fatal(err)
			}
		}
		_ = b.Close()
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if len(rec.seen) != 4 {
		t.Fatalf("%d calls recorded, want 4", len(rec.seen))
	}
	for i, got := range rec.seen[:2] {
		if len(got) != 1 || got[0] != "Bearer s3cret" {
			t.Errorf("call %d with a token: authorization = %q, want one %q", i, got, "Bearer s3cret")
		}
	}
	for i, got := range rec.seen[2:] {
		if len(got) != 0 {
			t.Errorf("call %d without a token: authorization = %q, want none", i+2, got)
		}
	}
}

// CheckSuspendLocal passes on a server that lists suspend_mode and fails,
// naming the feature, on one that does not or that predates GetServerInfo.
func TestEnvBackendCheckSuspendLocal(t *testing.T) {
	ctx := context.Background()
	if err := newFakeBackend(t, &fakeAPI{features: []string{"rootfs_image", "suspend_mode"}}).CheckSuspendLocal(ctx); err != nil {
		t.Fatalf("server with suspend_mode: %v", err)
	}
	err := newFakeBackend(t, &fakeAPI{features: []string{"rootfs_image"}}).CheckSuspendLocal(ctx)
	if err == nil || !strings.Contains(err.Error(), "suspend_mode") {
		t.Fatalf("server without suspend_mode: %v, want an error naming the feature", err)
	}
	err = newFakeBackend(t, &fakeAPI{}).CheckSuspendLocal(ctx)
	if status.Code(err) != codes.Unimplemented || !strings.Contains(err.Error(), "-park suspend") {
		t.Fatalf("server without GetServerInfo: %v, want Unimplemented and the fallback", err)
	}
}

// A steps run that parks with suspend-async or fork through an ate-env-api
// that does not serve suspend_mode fails before it creates anything.
func TestRunChecksSuspendLocalBeforeStarting(t *testing.T) {
	for _, park := range []Park{ParkSuspendAsync, ParkFork} {
		api := &fakeAPI{features: []string{"rootfs_image"}}
		b := newFakeBackend(t, api)
		var out bytes.Buffer
		cfg := baseConfig(t, b, &out)
		cfg.Mode = ModeSteps
		cfg.Rollouts = 1
		cfg.Steps = 2
		cfg.Park = park
		_, err := Run(context.Background(), cfg)
		if err == nil || !strings.Contains(err.Error(), "suspend_mode") {
			t.Fatalf("%s: Run = %v, want the suspend_mode error", park, err)
		}
		if len(api.created) != 0 {
			t.Fatalf("%s: created %v before the check", park, api.created)
		}
	}
	// One step without -park-each never parks, so the same server serves it.
	api := &fakeAPI{features: []string{"rootfs_image"}}
	var out bytes.Buffer
	cfg := baseConfig(t, newFakeBackend(t, api), &out)
	cfg.Mode = ModeSteps
	cfg.Rollouts = 1
	cfg.Steps = 1
	cfg.Park = ParkSuspendAsync
	if _, err := Run(context.Background(), cfg); err != nil {
		t.Fatalf("one step, no park: Run = %v, want no suspend_mode check", err)
	}
	if len(api.created) == 0 || len(api.suspendModes) != 0 {
		t.Fatalf("one step, no park: created %v, suspend modes %v; want creates and no suspend", api.created, api.suspendModes)
	}
}

func TestEnvBackendSuspendAndPrewarm(t *testing.T) {
	api := &fakeAPI{}
	b := newFakeBackend(t, api)
	ctx := context.Background()

	sb, err := b.Create(ctx, "e1", "reg/img@"+goodDigest)
	if err != nil {
		t.Fatal(err)
	}
	if err := sb.Suspend(ctx); err != nil {
		t.Fatalf("Suspend: %v", err)
	}
	if err := sb.(AsyncSuspender).SuspendAsync(ctx); err != nil {
		t.Fatalf("SuspendAsync: %v", err)
	}
	if err := sb.(ModeSuspender).SuspendWithMode(ctx, false); err != nil {
		t.Fatalf("SuspendWithMode(false): %v", err)
	}
	if err := sb.(ModeSuspender).SuspendWithMode(ctx, true); err != nil {
		t.Fatalf("SuspendWithMode(true): %v", err)
	}
	if err := b.SuspendWithMode(ctx, "e1", true); err != nil {
		t.Fatalf("backend SuspendWithMode(true): %v", err)
	}
	if len(api.suspended) != 5 {
		t.Fatalf("suspended = %v, want 5 calls", api.suspended)
	}
	// Suspend and SuspendWithMode(false) send no mode (durable on any
	// server); SuspendAsync and SuspendWithMode(true) send the local mode.
	want := []ateenvv1alpha.SuspendMode{
		ateenvv1alpha.SuspendMode_SUSPEND_MODE_UNSPECIFIED,
		ateenvv1alpha.SuspendMode_SUSPEND_MODE_LOCAL,
		ateenvv1alpha.SuspendMode_SUSPEND_MODE_UNSPECIFIED,
		ateenvv1alpha.SuspendMode_SUSPEND_MODE_LOCAL,
		ateenvv1alpha.SuspendMode_SUSPEND_MODE_LOCAL,
	}
	if !slices.Equal(api.suspendModes, want) {
		t.Fatalf("suspend modes = %v, want %v", api.suspendModes, want)
	}
	if err := b.Prewarm(ctx, []string{"reg/img@" + goodDigest}); err != nil {
		t.Fatalf("Prewarm: %v", err)
	}
}

func TestDirectSubstrateBackend(t *testing.T) {
	control := fakecontrol.New()
	controlAddr, stopControl, err := control.Serve()
	if err != nil {
		t.Fatalf("control.Serve: %v", err)
	}
	t.Cleanup(stopControl)

	router := fakerouter.New()
	routerAddr, stopRouter := router.Serve()
	t.Cleanup(stopRouter)

	workDir := t.TempDir()
	grpcGuestServer, cleanupGuest, err := guest.NewServer(guest.Config{
		Workspace:        workDir,
		EnableProcess:    true,
		EnableFileSystem: true,
	})
	if err != nil {
		t.Fatalf("guest.NewServer: %v", err)
	}
	t.Cleanup(cleanupGuest)
	router.Register("ds-1", grpcGuestServer)
	router.Register("ds-1-fork", grpcGuestServer)

	control.AddTemplate(&ateapipb.ActorTemplate{
		Metadata: &ateapipb.ResourceMetadata{Atespace: "ate-env", Name: "default-template"},
		Containers: []*ateapipb.Container{{
			Name:    "guest",
			Image:   "example.com/ate-env-guest@" + goodDigest,
			Command: []string{"/ko-app/ate-env-guest"},
		}},
	})

	ctx := context.Background()
	b, err := NewDirectSubstrateBackend(DirectSubstrateOptions{
		ATEOptions: ate.Options{
			ControlAddr: controlAddr,
			RouterAddr:  routerAddr,
			SkipVerify:  true,
		},
		Atespace:     "ate-env",
		BaseTemplate: "default-template",
	})
	if err != nil {
		t.Fatalf("NewDirectSubstrateBackend: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })

	img := "reg/img@" + goodDigest
	if err := b.Prewarm(ctx, []string{img}); err != nil {
		t.Fatalf("Prewarm: %v", err)
	}

	sb, err := b.Create(ctx, "ds-1", img)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	if err := sb.WriteFile(ctx, "greeting.txt", []byte("hello substrate"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	gotBytes, err := os.ReadFile(filepath.Join(workDir, "greeting.txt"))
	if err != nil || string(gotBytes) != "hello substrate" {
		t.Fatalf("ReadFile = %q, %v", gotBytes, err)
	}

	largePayload := strings.Repeat("echo r2e-grade-line\n", 12*1024)
	if err := sb.WriteFile(ctx, "large-grade.sh", []byte(largePayload), 0o755); err != nil {
		t.Fatalf("WriteFile(large): %v", err)
	}
	gotLarge, err := os.ReadFile(filepath.Join(workDir, "large-grade.sh"))
	if err != nil || string(gotLarge) != largePayload {
		t.Fatalf("ReadFile(large) len=%d err=%v, want len=%d", len(gotLarge), err, len(largePayload))
	}

	res, err := sb.Run(ctx, "printf direct-ok", 5*time.Second)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res.ExitCode != 0 || res.Stdout != "direct-ok" {
		t.Fatalf("Run result = %+v", res)
	}

	if err := sb.(AsyncSuspender).SuspendAsync(ctx); err != nil {
		t.Fatalf("SuspendAsync: %v", err)
	}
	if n := len(control.SuspendModes); n == 0 || control.SuspendModes[n-1] != ateapipb.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS {
		t.Fatalf("SuspendModes = %v, want last ASYNCHRONOUS", control.SuspendModes)
	}

	if err := sb.Suspend(ctx); err != nil {
		t.Fatalf("Suspend: %v", err)
	}
	if n := len(control.SuspendModes); n == 0 || control.SuspendModes[n-1] != ateapipb.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS {
		t.Fatalf("SuspendModes = %v, want last SYNCHRONOUS", control.SuspendModes)
	}

	forked, err := sb.(SandboxForker).Fork(ctx, "ds-1-fork")
	if err != nil {
		t.Fatalf("Fork: %v", err)
	}
	if err := forked.Delete(ctx); err != nil {
		t.Fatalf("forked.Delete: %v", err)
	}
	if err := sb.Delete(ctx); err != nil {
		t.Fatalf("sb.Delete: %v", err)
	}
}

// sl17Client wraps a fake control plane's client for the SL-17 tests:
// GetActor of the actor failGet fails Unavailable, and afterCreate, when
// set, runs after each CreateActor with its request.
type sl17Client struct {
	ateapipb.ControlClient
	failGet     string
	afterCreate func(*ateapipb.CreateActorRequest)
}

func (c sl17Client) GetActor(ctx context.Context, in *ateapipb.GetActorRequest, opts ...grpc.CallOption) (*ateapipb.Actor, error) {
	if c.failGet != "" && in.GetActor().GetName() == c.failGet {
		return nil, status.Error(codes.Unavailable, "injected get failure")
	}
	return c.ControlClient.GetActor(ctx, in, opts...)
}

func (c sl17Client) CreateActor(ctx context.Context, in *ateapipb.CreateActorRequest, opts ...grpc.CallOption) (*ateapipb.Actor, error) {
	out, err := c.ControlClient.CreateActor(ctx, in, opts...)
	if c.afterCreate != nil {
		c.afterCreate(in)
	}
	return out, err
}

// newSL17Fork returns a fake control plane that requires source tags, as
// Substrate does, and a DirectSubstrateBackend on it through wrap (applied
// to the fake's client) that has created the actor "src" from an image.
func newSL17Fork(t *testing.T, wrap func(ateapipb.ControlClient) ateapipb.ControlClient) (*fakecontrol.Server, *DirectSubstrateBackend) {
	t.Helper()
	control := fakecontrol.New()
	control.RequireSourceTag = true
	control.AddTemplate(&ateapipb.ActorTemplate{
		Metadata: &ateapipb.ResourceMetadata{Atespace: "ate-env", Name: "default-template"},
		Containers: []*ateapipb.Container{{
			Name:  "guest",
			Image: "example.com/ate-env-guest@" + goodDigest,
		}},
	})
	cc := control.Client()
	if wrap != nil {
		cc = wrap(cc)
	}
	b := NewDirectSubstrateBackendFromClient(ate.NewControlClient(cc), "ate-env", "default-template")
	if _, err := b.Create(context.Background(), "src", "reg/img@"+goodDigest); err != nil {
		t.Fatalf("Create(src): %v", err)
	}
	return control, b
}

// TestSL17DirectForkSeedsFromTag checks SL-17: DirectSubstrateBackend.Fork
// suspends the source locally, tags its snapshot and creates the copy from
// that tag under the source's template and worker selector. The tag stays.
// A create refused outright deletes the tag again.
func TestSL17DirectForkSeedsFromTag(t *testing.T) {
	control, b := newSL17Fork(t, nil)
	ctx := context.Background()
	control.MutateActor("src", func(a *ateapipb.Actor) {
		a.WorkerSelector = &ateapipb.Selector{MatchLabels: map[string]string{"pool": "a"}}
	})

	if _, err := b.Fork(ctx, "src", "src-fork"); err != nil {
		t.Fatalf("Fork: %v", err)
	}
	tags := control.TagNames()
	if len(tags) != 1 {
		t.Fatalf("tags after Fork = %v, want one", tags)
	}
	srcActor, err := b.client.Get(ctx, "ate-env", "src")
	if err != nil {
		t.Fatalf("Get(src): %v", err)
	}
	if st := srcActor.GetStatus().GetState(); st != ateapipb.ActorState_ACTOR_STATE_SUSPENDED {
		t.Errorf("source state = %v, want SUSPENDED", st)
	}
	if n := len(control.SuspendModes); n == 0 || control.SuspendModes[n-1] != ateapipb.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS {
		t.Errorf("SuspendModes = %v, want last ASYNCHRONOUS", control.SuspendModes)
	}
	copyActor, err := b.client.Get(ctx, "ate-env", "src-fork")
	if err != nil {
		t.Fatalf("Get(src-fork): %v", err)
	}
	if got := copyActor.GetSourceTag().GetName(); got != tags[0] {
		t.Errorf("copy source_tag = %q, want %q", got, tags[0])
	}
	srcTmpl := srcActor.GetActorTemplate().GetName()
	if got := copyActor.GetActorTemplate().GetName(); got != srcTmpl || got == "default-template" {
		t.Errorf("copy template = %q, want the source's derived template %q", got, srcTmpl)
	}
	if got := copyActor.GetWorkerSelector().GetMatchLabels(); !maps.Equal(got, map[string]string{"pool": "a"}) {
		t.Errorf("copy worker selector = %v, want pool=a", got)
	}

	// The copy's id is taken, so the create is refused and the new tag goes.
	if _, err := b.Fork(ctx, "src", "src-fork"); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("second Fork = %v, want AlreadyExists", err)
	}
	if got := control.TagNames(); !slices.Equal(got, tags) {
		t.Errorf("tags after failed Fork = %v, want %v", got, tags)
	}
}

// TestSL17DirectForkRejectsEmptyID checks SL-17: a Fork without a new id
// fails before it suspends the source or creates a tag.
func TestSL17DirectForkRejectsEmptyID(t *testing.T) {
	control, b := newSL17Fork(t, nil)
	if _, err := b.Fork(context.Background(), "src", ""); err == nil {
		t.Fatal("Fork with an empty id succeeded")
	}
	if len(control.SuspendModes) != 0 {
		t.Errorf("SuspendModes = %v, want none", control.SuspendModes)
	}
	if got := control.TagNames(); len(got) != 0 {
		t.Errorf("tags = %v, want none", got)
	}
}

// TestSL17DirectForkRefusedCreateDeletesTag checks SL-17: a CreateActor
// refused outright, AlreadyExists or NotFound, deletes the tag without
// reading the copy's id, so a read that would fail does not keep the tag.
func TestSL17DirectForkRefusedCreateDeletesTag(t *testing.T) {
	for _, tc := range []struct {
		name  string
		id    string
		setup func(*testing.T, *fakecontrol.Server, *DirectSubstrateBackend)
		check func(error) bool
	}{
		{
			name: "AlreadyExists",
			id:   "taken",
			setup: func(t *testing.T, _ *fakecontrol.Server, b *DirectSubstrateBackend) {
				if _, err := b.Create(context.Background(), "taken", "reg/img@"+goodDigest); err != nil {
					t.Fatalf("Create(taken): %v", err)
				}
			},
			check: func(err error) bool { return status.Code(err) == codes.AlreadyExists },
		},
		{
			// The ate client wraps NotFound in ate.ErrNotFound without its
			// gRPC status.
			name: "NotFound",
			id:   "refused",
			setup: func(_ *testing.T, control *fakecontrol.Server, _ *DirectSubstrateBackend) {
				control.PlanCreates("refused", fakecontrol.CreateOutcome{Code: codes.NotFound, Msg: "template not found"})
			},
			check: func(err error) bool { return errors.Is(err, ate.ErrNotFound) },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			control, b := newSL17Fork(t, func(cc ateapipb.ControlClient) ateapipb.ControlClient {
				return sl17Client{ControlClient: cc, failGet: tc.id}
			})
			tc.setup(t, control, b)
			if _, err := b.Fork(context.Background(), "src", tc.id); !tc.check(err) {
				t.Fatalf("Fork = %v, want %s", err, tc.name)
			}
			if got := control.TagNames(); len(got) != 0 {
				t.Errorf("tags = %v, want none", got)
			}
		})
	}
}

// TestSL17DirectForkCutOffCreateTag checks SL-17: a CreateTag cut off after
// it stored the tag deletes the tag, and one refused outright
// (FailedPrecondition, or NotFound, which the ate client wraps in
// ate.ErrNotFound) sends no DeleteTag.
func TestSL17DirectForkCutOffCreateTag(t *testing.T) {
	control, b := newSL17Fork(t, nil)
	ctx := context.Background()

	for _, code := range []codes.Code{codes.FailedPrecondition, codes.NotFound} {
		control.FailCreateTags(1, code, false)
		if _, err := b.Fork(ctx, "src", "src-fork"); err == nil {
			t.Fatalf("Fork with a CreateTag refused %v succeeded", code)
		}
		if n := control.TagDeletes(); n != 0 {
			t.Errorf("DeleteTag calls after a CreateTag refused %v = %d, want 0", code, n)
		}
	}

	control.FailCreateTags(1, codes.Unavailable, true)
	if _, err := b.Fork(ctx, "src", "src-fork"); status.Code(err) != codes.Unavailable {
		t.Fatalf("Fork with a cut-off CreateTag = %v, want Unavailable", err)
	}
	if got := control.TagNames(); len(got) != 0 {
		t.Errorf("tags after a cut-off CreateTag = %v, want none", got)
	}
	if slices.Contains(control.ActorNames(), "src-fork") {
		t.Error("src-fork exists after a failed CreateTag")
	}
}

// TestSL17DirectForkCutOffCreateUndoesCopy checks SL-17: a CreateActor cut
// off after it stored the copy deletes the copy, then the tag. An actor that
// held the id before the fork stays, and the tag still goes.
func TestSL17DirectForkCutOffCreateUndoesCopy(t *testing.T) {
	control, b := newSL17Fork(t, nil)
	ctx := context.Background()

	control.PlanCreates("src-fork", fakecontrol.CreateOutcome{Code: codes.Unavailable, Stored: true})
	if _, err := b.Fork(ctx, "src", "src-fork"); status.Code(err) != codes.Unavailable {
		t.Fatalf("Fork = %v, want Unavailable", err)
	}
	if slices.Contains(control.ActorNames(), "src-fork") {
		t.Error("the copy a cut-off CreateActor stored is left")
	}
	if got := control.TagNames(); len(got) != 0 {
		t.Errorf("tags = %v, want none", got)
	}

	taken, err := b.client.Create(ctx, ate.CreateOptions{ID: "taken", Atespace: "ate-env", Template: "default-template"})
	if err != nil {
		t.Fatalf("Create(taken): %v", err)
	}
	control.PlanCreates("taken", fakecontrol.CreateOutcome{Code: codes.Unavailable, Stored: true})
	if _, err := b.Fork(ctx, "src", "taken"); status.Code(err) != codes.Unavailable {
		t.Fatalf("Fork onto taken = %v, want Unavailable", err)
	}
	got, err := b.client.Get(ctx, "ate-env", "taken")
	if err != nil {
		t.Fatalf("the actor that held the id is gone: %v", err)
	}
	if got.GetMetadata().GetUid() != taken.GetMetadata().GetUid() {
		t.Errorf("taken uid = %q, want %q", got.GetMetadata().GetUid(), taken.GetMetadata().GetUid())
	}
	if tags := control.TagNames(); len(tags) != 0 {
		t.Errorf("tags after the fork onto taken = %v, want none", tags)
	}
}

// TestSL17DirectForkCleanupOutlivesCanceledContext checks SL-17: when the
// caller's context ends during CreateActor, the cleanup still deletes the
// copy the call stored and the tag.
func TestSL17DirectForkCleanupOutlivesCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	control, b := newSL17Fork(t, func(cc ateapipb.ControlClient) ateapipb.ControlClient {
		return sl17Client{ControlClient: cc, afterCreate: func(req *ateapipb.CreateActorRequest) {
			if req.GetActor().GetMetadata().GetName() == "src-fork" {
				cancel()
			}
		}}
	})
	control.PlanCreates("src-fork", fakecontrol.CreateOutcome{Code: codes.Canceled, Stored: true})
	if _, err := b.Fork(ctx, "src", "src-fork"); status.Code(err) != codes.Canceled {
		t.Fatalf("Fork = %v, want Canceled", err)
	}
	if ctx.Err() == nil {
		t.Fatal("the caller's context is not canceled")
	}
	if slices.Contains(control.ActorNames(), "src-fork") {
		t.Error("the copy is left after the caller's context ended")
	}
	if got := control.TagNames(); len(got) != 0 {
		t.Errorf("tags = %v, want none", got)
	}
}

func TestAgentSandboxBackend(t *testing.T) {
	type recordedReq struct {
		Method string
		Path   string
		Auth   string
		Body   map[string]any
	}
	var (
		mu   sync.Mutex
		reqs []recordedReq
	)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var body map[string]any
		if len(raw) > 0 {
			_ = json.Unmarshal(raw, &body)
		}
		mu.Lock()
		reqs = append(reqs, recordedReq{
			Method: r.Method,
			Path:   r.URL.RequestURI(),
			Auth:   r.Header.Get("Authorization"),
			Body:   body,
		})
		mu.Unlock()

		if r.Method == http.MethodDelete && strings.Contains(r.URL.Path, "missing") {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/exec") {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"exit_code":0,"stdout":"agent-sandbox-out","stderr":""}`))
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(ts.Close)

	b, err := NewAgentSandboxBackend(AgentSandboxOptions{
		Endpoint:  ts.URL,
		Namespace: "bench-ns",
		WarmPool:  "warm-pool-1",
		AuthToken: "secret-tok",
	})
	if err != nil {
		t.Fatalf("NewAgentSandboxBackend: %v", err)
	}

	ctx := context.Background()
	if err := b.Prewarm(ctx, []string{"img1"}); err != nil {
		t.Fatalf("Prewarm: %v", err)
	}
	sb, err := b.Create(ctx, "as-1", "img1")
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := sb.WriteFile(ctx, "/tmp/a.txt", []byte("data"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	res, err := sb.Run(ctx, "echo hi", 5*time.Second)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res.ExitCode != 0 || res.Stdout != "agent-sandbox-out" {
		t.Fatalf("Run result = %+v", res)
	}
	if err := sb.Suspend(ctx); err != nil {
		t.Fatalf("Suspend: %v", err)
	}
	if err := sb.(AsyncSuspender).SuspendAsync(ctx); err != nil {
		t.Fatalf("SuspendAsync: %v", err)
	}
	forked, err := sb.(SandboxForker).Fork(ctx, "as-1-fork")
	if err != nil {
		t.Fatalf("Fork: %v", err)
	}
	if err := forked.Delete(ctx); err != nil {
		t.Fatalf("forked.Delete: %v", err)
	}
	if err := sb.Delete(ctx); err != nil {
		t.Fatalf("sb.Delete: %v", err)
	}
	if err := b.Delete(ctx, "missing"); err != nil {
		t.Fatalf("Delete(missing) should ignore 404, got: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(reqs) < 8 {
		t.Fatalf("recorded %d requests, want >= 8", len(reqs))
	}
	for i, r := range reqs {
		if r.Auth != "Bearer secret-tok" {
			t.Errorf("req %d (%s %s): auth = %q, want Bearer secret-tok", i, r.Method, r.Path, r.Auth)
		}
	}
}

func TestNewBackendDriver(t *testing.T) {
	control := fakecontrol.New()
	controlAddr, stopControl, err := control.Serve()
	if err != nil {
		t.Fatalf("control.Serve: %v", err)
	}
	t.Cleanup(stopControl)

	router := fakerouter.New()
	routerAddr, stopRouter := router.Serve()
	t.Cleanup(stopRouter)

	// 1. substrate + ate-env-api (default)
	bEnv, closer, err := NewBackendDriver(BackendDriverOptions{
		Backend:     "substrate",
		Access:      "ate-env-api",
		Endpoint:    "127.0.0.1:1",
		Connections: 1,
	})
	if err != nil {
		t.Fatalf("NewBackendDriver(substrate, ate-env-api): %v", err)
	}
	_ = closer.Close()
	if _, ok := bEnv.(*EnvBackend); !ok {
		t.Fatalf("got %T, want *EnvBackend", bEnv)
	}

	// 2. substrate + direct
	bDir, closer, err := NewBackendDriver(BackendDriverOptions{
		Backend:     "substrate",
		Access:      "direct",
		ControlAddr: controlAddr,
		RouterAddr:  routerAddr,
	})
	if err != nil {
		t.Fatalf("NewBackendDriver(substrate, direct): %v", err)
	}
	_ = closer.Close()
	if _, ok := bDir.(*DirectSubstrateBackend); !ok {
		t.Fatalf("got %T, want *DirectSubstrateBackend", bDir)
	}

	// 3. agent-sandbox + sdk
	bAS, closer, err := NewBackendDriver(BackendDriverOptions{
		Backend:  "agent-sandbox",
		Access:   "sdk",
		Endpoint: "http://127.0.0.1:8080",
	})
	if err != nil {
		t.Fatalf("NewBackendDriver(agent-sandbox, sdk): %v", err)
	}
	_ = closer.Close()
	if _, ok := bAS.(*AgentSandboxBackend); !ok {
		t.Fatalf("got %T, want *AgentSandboxBackend", bAS)
	}

	// 4. invalid backend or access
	if _, _, err := NewBackendDriver(BackendDriverOptions{Backend: "bogus"}); err == nil {
		t.Fatal("expected error for unknown backend")
	}
	if _, _, err := NewBackendDriver(BackendDriverOptions{Backend: "substrate", Access: "bogus"}); err == nil {
		t.Fatal("expected error for unknown access")
	}

	// 5. missing base template on DirectSubstrateBackend fails loudly instead of silently ignoring image
	bMissing, err := NewDirectSubstrateBackend(DirectSubstrateOptions{
		ATEOptions: ate.Options{
			ControlAddr: controlAddr,
			RouterAddr:  routerAddr,
			SkipVerify:  true,
		},
		Atespace:     "ate-env",
		BaseTemplate: "nonexistent-base-template",
	})
	if err != nil {
		t.Fatalf("NewDirectSubstrateBackend: %v", err)
	}
	defer bMissing.Close()
	if _, err := bMissing.Create(context.Background(), "sb-missing", "us-docker.pkg.dev/p/r/img@sha256:0000000000000000000000000000000000000000000000000000000000000001"); err == nil {
		t.Fatal("expected Create to fail when base template is missing")
	}
}

func TestEnvBackendCreateFollowsThePlacementPlan(t *testing.T) {
	api := &fakeAPI{domainNodes: map[string][]string{"d0": {"n0"}, "d1": {"n1"}}}
	b := newFakeBackend(t, api)
	WithPlacement(twoDomainPlan())(b)
	ctx := context.Background()
	// b is in d0 and d1: creates alternate; a is in d0 only; an image the plan
	// does not place gets no selector.
	for i, want := range []map[string]string{{"ate-env/domain": "d0"}, {"ate-env/domain": "d1"}, {"ate-env/domain": "d0"}} {
		id := fmt.Sprintf("b-%d", i)
		if _, err := b.Create(ctx, id, pfImgB); err != nil {
			t.Fatal(err)
		}
		if got := api.selectors[id]; !reflect.DeepEqual(got, want) {
			t.Errorf("create %d of b sent selector %v, want %v", i, got, want)
		}
	}
	if _, err := b.Create(ctx, "a-0", pfImgA); err != nil {
		t.Fatal(err)
	}
	if got := api.selectors["a-0"]; !reflect.DeepEqual(got, map[string]string{"ate-env/domain": "d0"}) {
		t.Errorf("a sent selector %v", got)
	}
	other := "registry.example/swebench/z@sha256:" + strings.Repeat("c", 64)
	if _, err := b.Create(ctx, "z-0", other); err != nil {
		t.Fatal(err)
	}
	if got := api.selectors["z-0"]; len(got) != 0 {
		t.Errorf("an unplaced image sent selector %v, want none", got)
	}
}

func TestEnvBackendDomainForAndCreateInDomain(t *testing.T) {
	api := &fakeAPI{}
	b := newFakeBackend(t, api)
	WithPlacement(twoDomainPlan())(b)
	other := "registry.example/swebench/z@sha256:" + strings.Repeat("c", 64)
	// b is in d0 and d1: replay k goes to the k-th, wrapping; a is in d0
	// only; the plan does not place the other image.
	for _, tc := range []struct {
		image string
		k     int
		want  string
	}{{pfImgB, 0, "d0"}, {pfImgB, 1, "d1"}, {pfImgB, 2, "d0"}, {pfImgB, 3, "d1"}, {pfImgA, 1, "d0"}, {other, 0, ""}, {pfImgB, -1, ""}} {
		if got := b.DomainFor(tc.image, tc.k); got != tc.want {
			t.Errorf("DomainFor(%s, %d) = %q, want %q", tc.image, tc.k, got, tc.want)
		}
	}
	if got := newFakeBackend(t, &fakeAPI{}).DomainFor(pfImgB, 0); got != "" {
		t.Errorf("DomainFor without a plan = %q, want none", got)
	}

	ctx := context.Background()
	for _, d := range []string{"d0", "d1"} {
		id := "b-" + d
		if _, err := b.CreateInDomain(ctx, id, pfImgB, d); err != nil {
			t.Fatal(err)
		}
		if got, want := api.selectors[id], map[string]string{"ate-env/domain": d}; !reflect.DeepEqual(got, want) {
			t.Errorf("create of b in %s sent selector %v, want %v", d, got, want)
		}
	}
	for _, tc := range []struct{ image, domain, err string }{
		{pfImgA, "d1", "does not put"}, {other, "d0", "does not put"}, {pfImgB, "d9", "has no domain"}, {pfImgB, "", "has no domain"},
	} {
		if _, err := b.CreateInDomain(ctx, "refused", tc.image, tc.domain); err == nil || !strings.Contains(err.Error(), tc.err) {
			t.Errorf("CreateInDomain(%s, %q): err = %v, want %q", tc.image, tc.domain, err, tc.err)
		}
	}
	if len(api.created) != 2 {
		t.Errorf("created %v, want only the two creates in a planned domain", api.created)
	}
}

func TestNewBackendDriverRefusesPlacementOffTheEnvAPI(t *testing.T) {
	plan := twoDomainPlan()
	for _, opts := range []BackendDriverOptions{
		{Backend: "agent-sandbox", Access: "sdk", Endpoint: "http://127.0.0.1:1", Placement: plan},
		{Backend: "substrate", Access: "direct", Endpoint: "127.0.0.1:1", Placement: plan},
	} {
		if _, _, err := NewBackendDriver(opts); err == nil || !strings.Contains(err.Error(), "placement plan needs the ate-env API backend") {
			t.Errorf("%s/%s with a plan: err = %v", opts.Backend, opts.Access, err)
		}
	}
}

type probeTestAPI struct {
	ateenvv1alpha.UnimplementedEnvironmentServiceServer
	ateenvv1alpha.UnimplementedProcessServiceServer

	mu                    sync.Mutex
	createCalls           int
	getCalls              int
	getProcessCalls       int
	startProcessCalls     int
	deleteCalls           int
	failFirstCreateCutOff bool
	createErrSeq          []error
	onCreate              func(call int)
	lastCreateDeadline    time.Time
	created               map[string]bool
	initialStatus         ateenvv1alpha.EnvironmentStatus
	initialNode           string
	wakeStatus            ateenvv1alpha.EnvironmentStatus
	wakeNode              string
	getErr                error
	getProcessErr         error
	onGet                 func(call int)
	onGetProcess          func(call int)
	wakeUnavailableFirst  int
	woken                 bool
	startProcessErr       error
}

func (p *probeTestAPI) CreateEnvironment(ctx context.Context, req *ateenvv1alpha.CreateEnvironmentRequest) (*ateenvv1alpha.CreateEnvironmentResponse, error) {
	p.mu.Lock()
	p.createCalls++
	call := p.createCalls
	if dl, ok := ctx.Deadline(); ok {
		p.lastCreateDeadline = dl
	}
	onCreate := p.onCreate
	if p.created == nil {
		p.created = map[string]bool{}
	}
	if len(p.createErrSeq) > 0 {
		idx := min(call-1, len(p.createErrSeq)-1)
		err := p.createErrSeq[idx]
		p.mu.Unlock()
		if onCreate != nil {
			onCreate(call)
		}
		if err != nil {
			return nil, err
		}
		p.mu.Lock()
	}
	if p.failFirstCreateCutOff && call == 1 {
		p.created[req.GetId()] = true
		p.mu.Unlock()
		return nil, status.Error(codes.Unavailable, "connection dropped after commit")
	}
	if p.created[req.GetId()] {
		p.mu.Unlock()
		return nil, status.Errorf(codes.AlreadyExists, "environment %q already exists", req.GetId())
	}
	p.created[req.GetId()] = true
	p.mu.Unlock()
	if onCreate != nil && len(p.createErrSeq) == 0 {
		onCreate(call)
	}
	return &ateenvv1alpha.CreateEnvironmentResponse{
		Environment: &ateenvv1alpha.Environment{Id: req.GetId(), Atespace: req.GetAtespace()},
	}, nil
}

func (p *probeTestAPI) DeleteEnvironment(_ context.Context, _ *ateenvv1alpha.DeleteEnvironmentRequest) (*ateenvv1alpha.DeleteEnvironmentResponse, error) {
	p.mu.Lock()
	p.deleteCalls++
	p.mu.Unlock()
	return &ateenvv1alpha.DeleteEnvironmentResponse{}, nil
}

func (p *probeTestAPI) GetEnvironment(_ context.Context, req *ateenvv1alpha.GetEnvironmentRequest) (*ateenvv1alpha.GetEnvironmentResponse, error) {
	p.mu.Lock()
	p.getCalls++
	call := p.getCalls
	onGet := p.onGet
	getErr := p.getErr
	st := p.initialStatus
	node := p.initialNode
	if p.woken {
		st = p.wakeStatus
		if st == ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_UNSPECIFIED {
			st = ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING
		}
		node = p.wakeNode
	}
	p.mu.Unlock()
	if onGet != nil {
		onGet(call)
	}
	if getErr != nil {
		return nil, getErr
	}
	return &ateenvv1alpha.GetEnvironmentResponse{
		Environment: &ateenvv1alpha.Environment{
			Id:       req.GetId(),
			Atespace: req.GetAtespace(),
			Status:   st,
			Node:     node,
		},
	}, nil
}

func (p *probeTestAPI) GetProcess(_ context.Context, req *ateenvv1alpha.GetProcessRequest) (*ateenvv1alpha.Process, error) {
	p.mu.Lock()
	p.getProcessCalls++
	call := p.getProcessCalls
	onGetProcess := p.onGetProcess
	getProcessErr := p.getProcessErr
	wakeUnavail := p.wakeUnavailableFirst > 0
	if wakeUnavail {
		p.wakeUnavailableFirst--
	} else if getProcessErr == nil {
		p.woken = true
	}
	p.mu.Unlock()
	if onGetProcess != nil {
		onGetProcess(call)
	}
	if getProcessErr != nil {
		return nil, getProcessErr
	}
	if wakeUnavail {
		return nil, status.Error(codes.Unavailable, "router: wake timed out")
	}
	// Mimic ate-env-guest answering NotFound for the dummy probe process ID.
	return nil, status.Errorf(codes.NotFound, "process %q not found", req.GetProcessId())
}

func (p *probeTestAPI) StartProcess(context.Context, *ateenvv1alpha.StartProcessRequest) (*ateenvv1alpha.Process, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.startProcessCalls++
	if p.startProcessErr != nil {
		return nil, p.startProcessErr
	}
	return &ateenvv1alpha.Process{ProcessId: "p1", State: ateenvv1alpha.ProcessState_PROCESS_STATE_EXITED}, nil
}

func newProbeTestBackend(t *testing.T, api *probeTestAPI) *EnvBackend {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	ateenvv1alpha.RegisterEnvironmentServiceServer(srv, api)
	ateenvv1alpha.RegisterProcessServiceServer(srv, api)
	go func() { _ = srv.Serve(lis) }()
	conn, err := grpc.NewClient("passthrough:///bufconn",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	c, err := env.NewClient(env.ClientOptions{GRPCConn: conn})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close(); _ = conn.Close(); srv.Stop() })
	return &EnvBackend{
		client:       c,
		atespace:     "ate-env",
		baseTemplate: "default-template",
		deletes:      defaultDeleteLimits(),
		wakeBackoff:  time.Millisecond,
	}
}

// TestPW56EnvBackendCreateProbe verifies CreateProbe requires RUNNING status
// and a non-empty node before skipping wake, wakes via GetProcess without
// invoking sh/StartProcess, retries transient wake and create errors, and
// formats -pin-local server-check errors without the -park suspend hint.
func TestPW56EnvBackendCreateProbe(t *testing.T) {
	ctx := t.Context()

	t.Run("already running with node skips wake", func(t *testing.T) {
		api := &probeTestAPI{
			initialStatus: ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING,
			initialNode:   "node-a",
		}
		b := newProbeTestBackend(t, api)
		node, sb, err := b.CreateProbe(ctx, "p-run", pfImgA, CreateOptions{})
		if err != nil {
			t.Fatalf("CreateProbe: %v", err)
		}
		if node != "node-a" || sb == nil {
			t.Fatalf("got node=%q sb=%v, want node-a and non-nil sb", node, sb)
		}
		if api.getProcessCalls != 0 || api.startProcessCalls != 0 {
			t.Errorf("getProcessCalls=%d startProcessCalls=%d, want 0, 0", api.getProcessCalls, api.startProcessCalls)
		}
	})

	for _, tc := range []struct {
		name   string
		status ateenvv1alpha.EnvironmentStatus
	}{
		{"suspended with node wakes", ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_SUSPENDED},
		{"resuming with node wakes", ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RESUMING},
	} {
		t.Run(tc.name, func(t *testing.T) {
			api := &probeTestAPI{
				initialStatus: tc.status,
				initialNode:   "node-a",
				wakeNode:      "node-a",
			}
			b := newProbeTestBackend(t, api)
			node, sb, err := b.CreateProbe(ctx, "p-wake", pfImgA, CreateOptions{})
			if err != nil {
				t.Fatalf("CreateProbe: %v", err)
			}
			if node != "node-a" || sb == nil {
				t.Fatalf("got node=%q sb=%v, want node-a and non-nil sb", node, sb)
			}
			if api.getProcessCalls != 1 {
				t.Errorf("getProcessCalls = %d, want 1", api.getProcessCalls)
			}
			if api.startProcessCalls != 0 {
				t.Errorf("startProcessCalls = %d, want 0", api.startProcessCalls)
			}
		})
	}

	t.Run("unplaced probe retries transient Unavailable on wake", func(t *testing.T) {
		api := &probeTestAPI{
			initialStatus:        ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_SUSPENDED,
			initialNode:          "",
			wakeNode:             "node-b",
			wakeUnavailableFirst: 2,
		}
		b := newProbeTestBackend(t, api)
		node, _, err := b.CreateProbe(ctx, "p-retry", pfImgA, CreateOptions{})
		if err != nil {
			t.Fatalf("CreateProbe: %v", err)
		}
		if node != "node-b" {
			t.Fatalf("node = %q, want node-b", node)
		}
		if api.getProcessCalls != 3 {
			t.Errorf("getProcessCalls = %d, want 3 (2 Unavailable + 1 ok)", api.getProcessCalls)
		}
	})

	t.Run("missing sh image succeeds without StartProcess", func(t *testing.T) {
		api := &probeTestAPI{
			initialStatus:   ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_SUSPENDED,
			initialNode:     "",
			wakeNode:        "node-c",
			startProcessErr: status.Error(codes.FailedPrecondition, "exec: sh: executable file not found"),
		}
		b := newProbeTestBackend(t, api)
		node, _, err := b.CreateProbe(ctx, "p-nosh", pfImgA, CreateOptions{})
		if err != nil {
			t.Fatalf("CreateProbe: %v", err)
		}
		if node != "node-c" {
			t.Fatalf("node = %q, want node-c", node)
		}
		if api.startProcessCalls != 0 {
			t.Errorf("startProcessCalls = %d, want 0 (CreateProbe must not require sh)", api.startProcessCalls)
		}
	})

	t.Run("transient cut-off create adopts AlreadyExists on retry", func(t *testing.T) {
		api := &probeTestAPI{
			failFirstCreateCutOff: true,
			initialStatus:         ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING,
			initialNode:           "node-a",
		}
		b := newProbeTestBackend(t, api)
		node, sb, err := b.CreateProbe(ctx, "p-cut", pfImgA, CreateOptions{})
		if err != nil {
			t.Fatalf("CreateProbe: %v", err)
		}
		if node != "node-a" || sb == nil {
			t.Fatalf("got node=%q sb=%v, want node-a and non-nil sb", node, sb)
		}
		if api.createCalls != 2 {
			t.Errorf("createCalls = %d, want 2", api.createCalls)
		}
		if !isCutOffOutcome(sb, nil) {
			t.Error("isCutOffOutcome(sb, nil) = false, want true after cut-off create adopts AlreadyExists")
		}
	})

	t.Run("first-attempt AlreadyExists does not adopt", func(t *testing.T) {
		api := &probeTestAPI{
			created: map[string]bool{"p-collide": true},
		}
		b := newProbeTestBackend(t, api)
		_, sb, err := b.CreateProbe(ctx, "p-collide", pfImgA, CreateOptions{})
		if status.Code(err) != codes.AlreadyExists {
			t.Fatalf("err = %v, want AlreadyExists", err)
		}
		if sb != nil {
			t.Fatalf("sb = %v, want nil on first-attempt AlreadyExists (PW-25)", sb)
		}
	})

	t.Run("Unavailable then ResourceExhausted returns sb and marks cut-off", func(t *testing.T) {
		api := &probeTestAPI{
			createErrSeq: []error{
				status.Error(codes.Unavailable, "dropped after commit"),
				status.Error(codes.ResourceExhausted, "quota exceeded"),
			},
		}
		b := newProbeTestBackend(t, api)
		_, sb, err := b.CreateProbe(ctx, "p-cut-re", pfImgA, CreateOptions{})
		if status.Code(err) != codes.ResourceExhausted {
			t.Fatalf("err = %v, want ResourceExhausted", err)
		}
		if sb == nil {
			t.Fatal("sb = nil, want non-nil sb after cut-off attempt")
		}
		if !isCutOffOutcome(sb, err) {
			t.Fatal("isCutOffOutcome = false, want true")
		}
	})

	t.Run("environment NotFound during probeInfo returns error with sb", func(t *testing.T) {
		api := &probeTestAPI{
			getErr: status.Error(codes.NotFound, "environment gone"),
		}
		b := newProbeTestBackend(t, api)
		_, sb, err := b.CreateProbe(ctx, "p-nf", pfImgA, CreateOptions{})
		if status.Code(err) != codes.NotFound || sb == nil {
			t.Fatalf("got (sb=%v, err=%v), want (non-nil, NotFound)", sb, err)
		}
	})

	t.Run("environment NotFound during wakeProbe GetProcess fails instead of treating as woken", func(t *testing.T) {
		api := &probeTestAPI{
			initialStatus: ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_SUSPENDED,
			getProcessErr: status.Error(codes.NotFound, `environment "p-nf-wake" not found`),
		}
		b := newProbeTestBackend(t, api)
		_, sb, err := b.CreateProbe(ctx, "p-nf-wake", pfImgA, CreateOptions{})
		if status.Code(err) != codes.NotFound || sb == nil {
			t.Fatalf("got (sb=%v, err=%v), want (non-nil, NotFound)", sb, err)
		}
		if api.getProcessCalls != 1 {
			t.Errorf("getProcessCalls = %d, want 1", api.getProcessCalls)
		}
	})

	t.Run("probeInfo and wakeProbe preserve last RPC error on backoff cancel", func(t *testing.T) {
		t.Run("probeInfo", func(t *testing.T) {
			rctx, cancel := context.WithCancel(ctx)
			defer cancel()
			api := &probeTestAPI{
				getErr: status.Error(codes.Unavailable, "info transient unavailable"),
				onGet: func(call int) {
					if call == 1 {
						go func() {
							time.Sleep(15 * time.Millisecond)
							cancel()
						}()
					}
				},
			}
			b := newProbeTestBackend(t, api)
			b.wakeBackoff = 500 * time.Millisecond
			_, sb, err := b.CreateProbe(rctx, "p-info-cancel", pfImgA, CreateOptions{})
			if status.Code(err) != codes.Unavailable || sb == nil {
				t.Fatalf("got (sb=%v, err=%v), want (non-nil, Unavailable)", sb, err)
			}
		})
		t.Run("wakeProbe", func(t *testing.T) {
			rctx, cancel := context.WithCancel(ctx)
			defer cancel()
			api := &probeTestAPI{
				initialStatus:        ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_SUSPENDED,
				wakeUnavailableFirst: 5,
				onGetProcess: func(call int) {
					if call == 1 {
						go func() {
							time.Sleep(15 * time.Millisecond)
							cancel()
						}()
					}
				},
			}
			b := newProbeTestBackend(t, api)
			b.wakeBackoff = 500 * time.Millisecond
			_, sb, err := b.CreateProbe(rctx, "p-wake-cancel", pfImgA, CreateOptions{})
			if status.Code(err) != codes.Unavailable || sb == nil {
				t.Fatalf("got (sb=%v, err=%v), want (non-nil, Unavailable)", sb, err)
			}
		})
	})

	t.Run("post-wake SUSPENDED fails with sb", func(t *testing.T) {
		api := &probeTestAPI{
			initialStatus: ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_SUSPENDED,
			wakeStatus:    ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_SUSPENDED,
			wakeNode:      "node-a",
		}
		b := newProbeTestBackend(t, api)
		_, sb, err := b.CreateProbe(ctx, "p-still-susp", pfImgA, CreateOptions{})
		if err == nil || !strings.Contains(err.Error(), "want RUNNING") || sb == nil {
			t.Fatalf("got (sb=%v, err=%v), want (non-nil, want RUNNING error)", sb, err)
		}
	})

	t.Run("post-wake empty node fails with sb", func(t *testing.T) {
		api := &probeTestAPI{
			initialStatus: ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_SUSPENDED,
			wakeStatus:    ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING,
			wakeNode:      "",
		}
		b := newProbeTestBackend(t, api)
		_, sb, err := b.CreateProbe(ctx, "p-nonode", pfImgA, CreateOptions{})
		if err == nil || !strings.Contains(err.Error(), "no node after wake") || sb == nil {
			t.Fatalf("got (sb=%v, err=%v), want (non-nil, no node error)", sb, err)
		}
	})

	t.Run("cancel and timeout during backoff after template-not-found preserve FailedPrecondition", func(t *testing.T) {
		for _, mode := range []string{"cancel", "timeout"} {
			t.Run(mode, func(t *testing.T) {
				var cancel context.CancelFunc
				api := &probeTestAPI{
					createErrSeq: []error{status.Error(codes.FailedPrecondition, "actor template not found")},
					onCreate: func(int) {
						if mode == "cancel" {
							go func() {
								time.Sleep(20 * time.Millisecond)
								cancel()
							}()
						}
					},
				}
				b := newProbeTestBackend(t, api)
				b.wakeBackoff = 500 * time.Millisecond
				var rctx context.Context
				if mode == "cancel" {
					rctx, cancel = context.WithCancel(ctx)
				} else {
					rctx, cancel = context.WithTimeout(ctx, 100*time.Millisecond)
				}
				defer cancel()
				_, sb, err := b.CreateProbe(rctx, "p-refused", pfImgA, CreateOptions{})
				if status.Code(err) != codes.FailedPrecondition {
					t.Fatalf("err = %v, want FailedPrecondition", err)
				}
				if sb != nil {
					t.Fatalf("sb = %v, want nil (refused create must not be deleted)", sb)
				}
				if probeCreateOutcomeUnknown(err) {
					t.Fatalf("probeCreateOutcomeUnknown(%v) = true, want false", err)
				}
				if api.deleteCalls != 0 {
					t.Fatalf("deleteCalls = %d, want 0", api.deleteCalls)
				}
			})
		}
	})

	t.Run("create attempt deadline capped at 30s under 10m ctx", func(t *testing.T) {
		longCtx, cancel := context.WithTimeout(ctx, 10*time.Minute)
		defer cancel()
		api := &probeTestAPI{
			initialStatus: ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING,
			initialNode:   "node-a",
		}
		b := newProbeTestBackend(t, api)
		before := time.Now()
		if _, _, err := b.CreateProbe(longCtx, "p-dl", pfImgA, CreateOptions{}); err != nil {
			t.Fatalf("CreateProbe: %v", err)
		}
		remaining := api.lastCreateDeadline.Sub(before)
		if api.lastCreateDeadline.IsZero() || remaining > probeCreateAttemptTimeout+time.Second {
			t.Fatalf("server saw create deadline +%v, want <= %v", remaining, probeCreateAttemptTimeout)
		}
	})

	t.Run("pin-local server check omits -park suspend hint", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			features []string
		}{
			{"predates GetServerInfo", nil},
			{"missing suspend_mode", []string{"rootfs_image"}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				b := newFakeBackend(t, &fakeAPI{features: tc.features})
				err := checkPinLocalSupport(ctx, b)
				if err == nil {
					t.Fatal("expected error, got nil")
				}
				if strings.Contains(err.Error(), "-park suspend") {
					t.Errorf("err = %q, must not suggest -park suspend", err)
				}
				if !strings.Contains(err.Error(), "omit -pin-local") {
					t.Errorf("err = %q, want omit -pin-local hint", err)
				}
			})
		}
	})
}
