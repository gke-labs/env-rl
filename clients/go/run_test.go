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

package env_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/agent-substrate/env/clients/go"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// fakeProcesses is an in-process ProcessService with scripted polls: the
// cases of the loader's runPolledProcess, which this client's Poll mode
// replaces.
type fakeProcesses struct {
	ateenvv1alpha.UnimplementedProcessServiceServer

	mu sync.Mutex
	// pollsUntilExit is how many GetProcess calls a process stays running;
	// pollErrors is how many GetProcess calls answer pollCode first.
	// pollPlan, when set, scripts the first GetProcess calls before that:
	// codes.OK answers as usual, another code fails the call.
	pollsUntilExit int
	pollErrors     int
	pollCode       codes.Code
	pollPlan       []codes.Code
	// pollEntered, when set, makes each GetProcess signal it, then wait
	// for the call's ctx to end.
	pollEntered chan struct{}
	// startEntered and outputEntered, when set, make StartProcess and
	// StreamProcessOutput signal them, then wait for the call's ctx to end.
	startEntered  chan struct{}
	outputEntered chan struct{}
	// outputDelay delays each StreamProcessOutput; outputCode, when set,
	// fails it with that code.
	outputDelay    time.Duration
	outputCode     codes.Code
	exitCode       int32
	timedOut       *bool // Process.timed_out; nil leaves it absent (an old guest)
	exitAtStart    bool  // the process has exited by the first output read
	stdout, stderr string

	nextID     int
	polls      map[string]int
	exited     map[string]bool
	killed     []string
	startReqs  []*ateenvv1alpha.StartProcessRequest
	outputReqs []*ateenvv1alpha.StreamProcessOutputRequest

	// script, when set, answers each StreamProcessOutput with its next
	// attempt instead of the fields above. A call past its end fails with
	// FailedPrecondition. onHold, when set, runs once an attempt that ends
	// with Cancel or Close has sent its messages, to cancel the caller or
	// close the client.
	script      []outputAttempt
	onHold      func(outputEnd)
	outputTimes []time.Time   // when each StreamProcessOutput arrived
	holds       []attemptHold // one per attempt that ends with Hold

	// exitCh, when set and script is nil, makes StreamProcessOutput send
	// headers at once and wait until exitCh closes to send the exit message,
	// or until the caller ends the stream.
	exitCh <-chan struct{}
	// onOutput, when set, runs with the 1-based call index and request after
	// each StreamProcessOutput is recorded.
	onOutput func(int, *ateenvv1alpha.StreamProcessOutputRequest)

	// acceptInput enables WriteProcessInput and records each stream. When
	// false, WriteProcessInput returns Unimplemented.
	acceptInput  bool
	inputPlan    []inputScript
	inputStreams []*recordedInput
	inputNotify  chan struct{}

	resizes      []*ateenvv1alpha.ResizeProcessRequest
	resizeFn     func(context.Context, *ateenvv1alpha.ResizeProcessRequest) error
	resizeNotify chan struct{}
}

// outputAttempt scripts one StreamProcessOutput call of fakeProcesses: its
// messages, then its end. The vectors of
// proto/testdata/client-parity/output_resume.json have the same shape.
type outputAttempt struct {
	Messages []outputMessage `json:"messages"`
	End      outputEnd       `json:"end"`
	// Repeat plays the attempt this many times in a row; 0 means once.
	Repeat int `json:"repeat"`

	Before <-chan struct{} `json:"-"` // wait before sending headers or messages
	Header bool            `json:"-"` // send response headers before messages
}

// outputMessage is one stdout, stderr or exit message.
type outputMessage struct {
	Stdout   *string         `json:"stdout"`
	Stderr   *string         `json:"stderr"`
	ExitCode *int32          `json:"exit_code"`
	TimedOut *bool           `json:"timed_out"`
	Wait     <-chan struct{} `json:"-"` // wait before sending this message
}

// outputEnd is how an attempt ends after its messages: a status (Code and
// Message, with the start-failure trailer when Trailer is set), EOF when
// Code is OK, or held open until the call ends: Cancel and Close make the
// test cancel the caller or close the client, and Hold waits for the client
// to end it, with the response headers sent first, after HeaderDelay, when
// Header is set. Delay waits that long before a status, with no headers.
type outputEnd struct {
	Code    codes.Code `json:"code"`
	Message string     `json:"message"`
	Trailer string     `json:"trailer"`
	EOF     bool       `json:"eof"`
	Cancel  bool       `json:"cancel"`
	Close   bool       `json:"close"`

	Hold        bool            `json:"-"`
	Header      bool            `json:"-"`
	HeaderDelay time.Duration   `json:"-"`
	Delay       time.Duration   `json:"-"`
	Wait        <-chan struct{} `json:"-"` // wait after headers and messages before ending
}

// attemptHold records a held attempt: when its headers went out and when
// the client ended it, and whether the client ended it before the headers.
type attemptHold struct {
	headerSent, ended time.Time
	endedBeforeHeader bool
}

func str(s string) *string { return &s }
func code(c int32) *int32  { return &c }

// stdoutThen is an attempt that sends stdout and then ends with end.
func stdoutThen(stdout string, end outputEnd) outputAttempt {
	return outputAttempt{Messages: []outputMessage{{Stdout: str(stdout)}}, End: end}
}

// exitWith is an attempt that sends stdout, then the exit message.
func exitWith(stdout string, exitCode int32) outputAttempt {
	var msgs []outputMessage
	if stdout != "" {
		msgs = append(msgs, outputMessage{Stdout: str(stdout)})
	}
	return outputAttempt{Messages: append(msgs, outputMessage{ExitCode: code(exitCode)}), End: outputEnd{EOF: true}}
}

var unavailable = outputEnd{Code: codes.Unavailable, Message: "router: upstream reset"}

// expand plays each attempt Repeat times.
func expand(script []outputAttempt) []outputAttempt {
	var out []outputAttempt
	for _, a := range script {
		for range max(a.Repeat, 1) {
			out = append(out, a)
		}
	}
	return out
}

func (f *fakeProcesses) playScript(req *ateenvv1alpha.StreamProcessOutputRequest, stream grpc.ServerStreamingServer[ateenvv1alpha.ProcessOutput]) error {
	f.mu.Lock()
	if len(f.script) == 0 {
		f.mu.Unlock()
		return status.Error(codes.FailedPrecondition, "fake: output script exhausted")
	}
	a := f.script[0]
	f.script = f.script[1:]
	onHold := f.onHold
	f.mu.Unlock()
	ctx := stream.Context()
	if err := waitCh(ctx, a.Before); err != nil {
		return err
	}
	if a.Header {
		if err := stream.SendHeader(nil); err != nil {
			return err
		}
	}
	for _, m := range a.Messages {
		if err := waitCh(ctx, m.Wait); err != nil {
			return err
		}
		var out ateenvv1alpha.ProcessOutput
		switch {
		case m.Stdout != nil:
			out.Output = &ateenvv1alpha.ProcessOutput_Stdout{Stdout: []byte(*m.Stdout)}
		case m.Stderr != nil:
			out.Output = &ateenvv1alpha.ProcessOutput_Stderr{Stderr: []byte(*m.Stderr)}
		case m.ExitCode != nil:
			out.Output = &ateenvv1alpha.ProcessOutput_Exit{Exit: &ateenvv1alpha.Process{
				ProcessId: req.GetProcessId(), State: ateenvv1alpha.ProcessState_PROCESS_STATE_EXITED, ExitCode: *m.ExitCode, TimedOut: m.TimedOut}}
		}
		if err := stream.Send(&out); err != nil {
			return err
		}
	}
	end := a.End
	switch {
	case end.Cancel || end.Close:
		if onHold != nil {
			onHold(end)
		}
		<-ctx.Done()
		return status.FromContextError(ctx.Err()).Err()
	case end.Hold:
		var h attemptHold
		switch {
		case end.Header && (a.Header || len(a.Messages) > 0):
			h.headerSent = time.Now() // already sent before or with the first message
		case end.Header:
			select {
			case <-ctx.Done():
				h.endedBeforeHeader = true
			case <-time.After(end.HeaderDelay):
				h.headerSent = time.Now()
				if err := stream.SendHeader(nil); err != nil {
					return err
				}
			}
		}
		<-ctx.Done()
		h.ended = time.Now()
		f.mu.Lock()
		f.holds = append(f.holds, h)
		f.mu.Unlock()
		return status.FromContextError(ctx.Err()).Err()
	case end.Code != codes.OK:
		if end.Header && !a.Header && len(a.Messages) == 0 {
			if err := stream.SendHeader(nil); err != nil {
				return err
			}
		}
		if err := waitCh(ctx, end.Wait); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case <-time.After(end.Delay):
		}
		if end.Trailer != "" {
			stream.SetTrailer(metadata.Pairs(env.StartFailureKey, end.Trailer))
		}
		return status.Error(end.Code, end.Message)
	case end.Wait != nil || end.Delay > 0:
		if err := waitCh(ctx, end.Wait); err != nil {
			return err
		}
		if end.Delay > 0 {
			select {
			case <-ctx.Done():
				return status.FromContextError(ctx.Err()).Err()
			case <-time.After(end.Delay):
			}
		}
	}
	return nil
}

func waitCh(ctx context.Context, ch <-chan struct{}) error {
	if ch == nil {
		return nil
	}
	select {
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	case <-ch:
		return nil
	}
}

func (f *fakeProcesses) StartProcess(ctx context.Context, req *ateenvv1alpha.StartProcessRequest) (*ateenvv1alpha.Process, error) {
	if f.startEntered != nil {
		f.startEntered <- struct{}{}
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.startReqs = append(f.startReqs, req)
	f.nextID++
	id := fmt.Sprintf("p%d", f.nextID)
	if f.exitAtStart {
		f.exited[id] = true
	}
	return &ateenvv1alpha.Process{ProcessId: id, State: ateenvv1alpha.ProcessState_PROCESS_STATE_RUNNING}, nil
}

func (f *fakeProcesses) GetProcess(ctx context.Context, req *ateenvv1alpha.GetProcessRequest) (*ateenvv1alpha.Process, error) {
	if f.pollEntered != nil {
		f.pollEntered <- struct{}{}
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.pollPlan) > 0 {
		code := f.pollPlan[0]
		f.pollPlan = f.pollPlan[1:]
		if code != codes.OK {
			return nil, status.Error(code, "router: no healthy upstream")
		}
	} else if f.pollErrors > 0 {
		f.pollErrors--
		return nil, status.Error(f.pollCode, "router: no healthy upstream")
	}
	id := req.GetProcessId()
	f.polls[id]++
	p := &ateenvv1alpha.Process{ProcessId: id, State: ateenvv1alpha.ProcessState_PROCESS_STATE_RUNNING}
	if f.polls[id] > f.pollsUntilExit {
		f.exited[id] = true
	}
	if f.exited[id] {
		p.State = ateenvv1alpha.ProcessState_PROCESS_STATE_EXITED
		p.ExitCode = f.exitCode
		p.TimedOut = f.timedOut
	}
	return p, nil
}

func (f *fakeProcesses) StreamProcessOutput(req *ateenvv1alpha.StreamProcessOutputRequest, stream grpc.ServerStreamingServer[ateenvv1alpha.ProcessOutput]) error {
	if f.outputEntered != nil {
		f.outputEntered <- struct{}{}
		<-stream.Context().Done()
		return status.FromContextError(stream.Context().Err()).Err()
	}
	f.mu.Lock()
	f.outputReqs = append(f.outputReqs, req)
	f.outputTimes = append(f.outputTimes, time.Now())
	n := len(f.outputReqs)
	onOutput := f.onOutput
	hasScript := f.script != nil
	exitCh := f.exitCh
	stdout, stderr, exited, code, delay, tOut := f.stdout, f.stderr, f.exited[req.GetProcessId()], f.exitCode, f.outputDelay, f.timedOut
	outputCode := f.outputCode
	f.mu.Unlock()
	if onOutput != nil {
		onOutput(n, req)
	}
	if hasScript {
		return f.playScript(req, stream)
	}
	if exitCh != nil {
		if err := stream.SendHeader(nil); err != nil {
			return err
		}
		if err := waitCh(stream.Context(), exitCh); err != nil {
			return err
		}
		return stream.Send(&ateenvv1alpha.ProcessOutput{Output: &ateenvv1alpha.ProcessOutput_Exit{Exit: &ateenvv1alpha.Process{
			ProcessId: req.GetProcessId(), State: ateenvv1alpha.ProcessState_PROCESS_STATE_EXITED, ExitCode: code, TimedOut: tOut}}})
	}
	time.Sleep(delay)
	if outputCode != codes.OK {
		return status.Error(outputCode, "router: no healthy upstream")
	}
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
			ProcessId: req.GetProcessId(), State: ateenvv1alpha.ProcessState_PROCESS_STATE_EXITED, ExitCode: code, TimedOut: tOut}}})
	}
	return nil
}

func (f *fakeProcesses) SignalProcess(_ context.Context, req *ateenvv1alpha.SignalProcessRequest) (*ateenvv1alpha.Process, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.killed = append(f.killed, req.GetProcessId())
	f.exited[req.GetProcessId()] = true
	f.exitCode = 137
	return &ateenvv1alpha.Process{ProcessId: req.GetProcessId(), State: ateenvv1alpha.ProcessState_PROCESS_STATE_EXITED, ExitCode: 137}, nil
}

// inputScript controls one WriteProcessInput stream of fakeProcesses.
type inputScript struct {
	cutAfter   int             // fail with cutCode once this many bytes arrive; 0 disables
	cutCh      <-chan struct{} // fail with cutCode when closed
	cutCode    codes.Code      // defaults to codes.Unavailable
	blockClose <-chan struct{} // wait after client EOF before SendAndClose
	closeCode  codes.Code      // fail with closeCode after client EOF instead of SendAndClose
}

// recordedInput captures one WriteProcessInput stream seen by fakeProcesses.
type recordedInput struct {
	processID string
	data      string
	sawClose  bool
	clientEOF bool
	ended     bool
	endErr    error
}

func notify(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (f *fakeProcesses) WriteProcessInput(stream grpc.ClientStreamingServer[ateenvv1alpha.WriteProcessInputRequest, ateenvv1alpha.WriteProcessInputResponse]) (retErr error) {
	f.mu.Lock()
	if !f.acceptInput {
		f.mu.Unlock()
		return f.UnimplementedProcessServiceServer.WriteProcessInput(stream)
	}
	var plan inputScript
	if len(f.inputPlan) > 0 {
		plan = f.inputPlan[0]
		f.inputPlan = f.inputPlan[1:]
	}
	rec := &recordedInput{}
	f.inputStreams = append(f.inputStreams, rec)
	f.mu.Unlock()
	notify(f.inputNotify)
	defer func() {
		f.mu.Lock()
		rec.ended = true
		rec.endErr = retErr
		f.mu.Unlock()
		notify(f.inputNotify)
	}()

	cutCode := plan.cutCode
	if cutCode == codes.OK {
		cutCode = codes.Unavailable
	}

	next := stream.Recv
	if plan.cutCh != nil {
		type recvResult struct {
			req *ateenvv1alpha.WriteProcessInputRequest
			err error
		}
		recvCh := make(chan recvResult, 1)
		done := make(chan struct{})
		defer close(done)
		go func() {
			for {
				req, err := stream.Recv()
				select {
				case recvCh <- recvResult{req, err}:
				case <-done:
					return
				}
				if err != nil {
					return
				}
			}
		}()
		next = func() (*ateenvv1alpha.WriteProcessInputRequest, error) {
			select {
			case <-plan.cutCh:
				return nil, status.Error(cutCode, "fake: input stream cut")
			case r := <-recvCh:
				return r.req, r.err
			}
		}
	}

	var total int
	first := true
	for {
		req, err := next()
		if errors.Is(err, io.EOF) {
			f.mu.Lock()
			rec.clientEOF = true
			f.mu.Unlock()
			notify(f.inputNotify)
			if err := waitCh(stream.Context(), plan.blockClose); err != nil {
				return err
			}
			if plan.closeCode != codes.OK {
				return status.Error(plan.closeCode, "fake: input close failed")
			}
			return stream.SendAndClose(&ateenvv1alpha.WriteProcessInputResponse{BytesWritten: int64(total)})
		}
		if err != nil {
			return err
		}
		if first {
			first = false
			if req.GetProcessId() == "" {
				return status.Error(codes.InvalidArgument, "process_id is required on the first message")
			}
		}
		f.mu.Lock()
		if rec.processID == "" {
			rec.processID = req.GetProcessId()
		}
		rec.data += string(req.GetData())
		total = len(rec.data)
		if req.GetClose() {
			rec.sawClose = true
		}
		f.mu.Unlock()
		notify(f.inputNotify)
		if plan.cutAfter > 0 && total >= plan.cutAfter {
			return status.Error(cutCode, "fake: input stream cut")
		}
	}
}

func (f *fakeProcesses) ResizeProcess(ctx context.Context, req *ateenvv1alpha.ResizeProcessRequest) (*ateenvv1alpha.ResizeProcessResponse, error) {
	f.mu.Lock()
	f.resizes = append(f.resizes, req)
	fn := f.resizeFn
	f.mu.Unlock()
	notify(f.resizeNotify)
	if fn != nil {
		if err := fn(ctx, req); err != nil {
			return nil, err
		}
	}
	return &ateenvv1alpha.ResizeProcessResponse{}, nil
}

func (f *fakeProcesses) inputSnapshot() []recordedInput {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]recordedInput, len(f.inputStreams))
	for i, r := range f.inputStreams {
		out[i] = *r
	}
	return out
}

func (f *fakeProcesses) waitInput(t *testing.T, desc string, ok func([]recordedInput) bool) []recordedInput {
	t.Helper()
	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()
	for {
		if snap := f.inputSnapshot(); ok(snap) {
			return snap
		}
		select {
		case <-f.inputNotify:
		case <-timer.C:
			t.Fatalf("timed out waiting for input (%s); got %+v", desc, f.inputSnapshot())
		}
	}
}

func (f *fakeProcesses) resizeSnapshot() []env.TerminalSize {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]env.TerminalSize, len(f.resizes))
	for i, r := range f.resizes {
		out[i] = env.TerminalSize{Rows: r.GetRows(), Cols: r.GetCols()}
	}
	return out
}

func (f *fakeProcesses) waitResizes(t *testing.T, n int) []env.TerminalSize {
	t.Helper()
	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()
	for {
		if snap := f.resizeSnapshot(); len(snap) >= n {
			return snap
		}
		select {
		case <-f.resizeNotify:
		case <-timer.C:
			t.Fatalf("timed out waiting for %d resizes; got %+v", n, f.resizeSnapshot())
		}
	}
}

// newFakeProcessEnv serves f over an in-memory connection and returns an
// Env on it whose polls and output reopens wait 1 ms at first, backing off
// to 5 ms.
func newFakeProcessEnv(t *testing.T, f *fakeProcesses) *env.Env {
	t.Helper()
	return newFakeProcessClient(t, f, env.ClientOptions{}).Env("ate-env", "e1")
}

// newFakeProcessClient serves f over an in-memory connection and returns a
// Client with opts that dials it on a connection of its own.
func newFakeProcessClient(t *testing.T, f *fakeProcesses, opts env.ClientOptions) *env.Client {
	t.Helper()
	f.polls = map[string]int{}
	f.exited = map[string]bool{}
	f.script = expand(f.script)
	f.inputNotify = make(chan struct{}, 1)
	f.resizeNotify = make(chan struct{}, 1)
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	ateenvv1alpha.RegisterProcessServiceServer(srv, f)
	go func() { _ = srv.Serve(lis) }()
	opts.Endpoint = "passthrough:///bufconn"
	opts.DialOptions = append(opts.DialOptions,
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }))
	c, err := env.NewClient(opts)
	if err != nil {
		t.Fatal(err)
	}
	env.SetPollBoundsForTest(c, time.Millisecond, 5*time.Millisecond)
	t.Cleanup(func() { _ = c.Close(); srv.Stop() })
	return c
}

func (f *fakeProcesses) snapshot() (killed []string, outputReqs []*ateenvv1alpha.StreamProcessOutputRequest) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.killed...), append([]*ateenvv1alpha.StreamProcessOutputRequest(nil), f.outputReqs...)
}

// A polled Run returns the exit code and the output of one non-following
// read after the exit, and kills nothing.
func TestRunPollCollectsExitAndOutput(t *testing.T) {
	f := &fakeProcesses{pollsUntilExit: 3, exitCode: 4, stdout: "out", stderr: "err"}
	e := newFakeProcessEnv(t, f)
	res, err := e.Run(t.Context(), env.ShellRequest{Command: "echo hi", Timeout: time.Minute, Poll: true})
	if err != nil {
		t.Fatal(err)
	}
	if res.ExitCode != 4 || res.Stdout != "out" || res.Stderr != "err" {
		t.Fatalf("result %+v", res)
	}
	if res.Duration <= 0 || res.TimedOut {
		t.Fatalf("Duration %v, TimedOut %v; want > 0 and false", res.Duration, res.TimedOut)
	}
	killed, reqs := f.snapshot()
	if len(killed) != 0 {
		t.Fatalf("a process that exited must not be killed: %v", killed)
	}
	if len(reqs) != 1 || reqs[0].GetFollow() || reqs[0].GetProcessId() != "p1" {
		t.Fatalf("output requests %v, want one non-following read of p1", reqs)
	}
	f.mu.Lock()
	polls := f.polls["p1"]
	f.mu.Unlock()
	if polls != 4 {
		t.Fatalf("%d polls, want 4 (3 running, 1 exited)", polls)
	}
}

// PollRetries consecutive Unavailable or DeadlineExceeded polls are
// tolerated; one more fails the Run with that error and kills the process.
func TestRunPollTransientPollErrors(t *testing.T) {
	for _, code := range []codes.Code{codes.Unavailable, codes.DeadlineExceeded} {
		t.Run(code.String(), func(t *testing.T) {
			f := &fakeProcesses{pollsUntilExit: 1, pollErrors: env.PollRetries, pollCode: code}
			e := newFakeProcessEnv(t, f)
			if _, err := e.Run(t.Context(), env.ShellRequest{Command: "true", Poll: true}); err != nil {
				t.Fatalf("%d transient poll errors must be tolerated: %v", env.PollRetries, err)
			}

			f = &fakeProcesses{pollsUntilExit: 100, pollErrors: env.PollRetries + 1, pollCode: code}
			e = newFakeProcessEnv(t, f)
			_, err := e.Run(t.Context(), env.ShellRequest{Command: "sleep 100", Poll: true})
			if status.Code(err) != code {
				t.Fatalf("expected the poll error after %d transient errors, got %v", env.PollRetries+1, err)
			}
			if killed, _ := f.snapshot(); len(killed) != 1 {
				t.Fatalf("an abandoned process must be killed once, got %v", killed)
			}
		})
	}
}

// A successful poll resets the count of transient errors: two runs of
// PollRetries/2+1 errors, split by one success, do not fail the Run.
func TestRunPollTransientCountResetsOnSuccess(t *testing.T) {
	burst := env.PollRetries/2 + 1
	var plan []codes.Code
	for range burst {
		plan = append(plan, codes.Unavailable)
	}
	plan = append(plan, codes.OK)
	for range burst {
		plan = append(plan, codes.Unavailable)
	}
	f := &fakeProcesses{pollsUntilExit: 1, pollPlan: plan}
	e := newFakeProcessEnv(t, f)
	if _, err := e.Run(t.Context(), env.ShellRequest{Command: "true", Poll: true}); err != nil {
		t.Fatalf("%d transient errors, a success, %d more: %v", burst, burst, err)
	}
	if killed, _ := f.snapshot(); len(killed) != 0 {
		t.Fatalf("a process that exited must not be killed: %v", killed)
	}
}

// A cancel during an in-flight poll returns ctx.Err() and kills the
// process.
func TestRunPollCancelDuringPoll(t *testing.T) {
	f := &fakeProcesses{pollEntered: make(chan struct{}, 1)}
	e := newFakeProcessEnv(t, f)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	errc := make(chan error, 1)
	go func() {
		_, err := e.Run(ctx, env.ShellRequest{Command: "sleep 100", Poll: true})
		errc <- err
	}()
	<-f.pollEntered
	cancel()
	if err := <-errc; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run cancelled during a poll = %v, want context.Canceled", err)
	}
	if killed, _ := f.snapshot(); len(killed) != 1 {
		t.Fatalf("an abandoned process must be killed once, got %v", killed)
	}
}

// A cancel or a deadline that lands while StartProcess is in flight comes
// back from gRPC as a Canceled or DeadlineExceeded status; Run returns
// ctx.Err() for it, in both modes (#333).
func TestRunContextEndsDuringStartProcess(t *testing.T) {
	for _, poll := range []bool{false, true} {
		t.Run(fmt.Sprintf("poll=%v/cancel", poll), func(t *testing.T) {
			f := &fakeProcesses{startEntered: make(chan struct{}, 1)}
			e := newFakeProcessEnv(t, f)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			errc := make(chan error, 1)
			go func() {
				_, err := e.Run(ctx, env.ShellRequest{Command: "sleep 100", Poll: poll})
				errc <- err
			}()
			<-f.startEntered
			cancel()
			if err := <-errc; !errors.Is(err, context.Canceled) {
				t.Fatalf("Run cancelled during StartProcess = %v, want context.Canceled", err)
			}
		})
		t.Run(fmt.Sprintf("poll=%v/deadline", poll), func(t *testing.T) {
			f := &fakeProcesses{startEntered: make(chan struct{}, 1)}
			e := newFakeProcessEnv(t, f)
			ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
			defer cancel()
			_, err := e.Run(ctx, env.ShellRequest{Command: "sleep 100", Poll: poll})
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("Run past its deadline during StartProcess = %v, want context.DeadlineExceeded", err)
			}
		})
	}
}

// A cancel while the streaming Run follows the output returns
// context.Canceled, as the polled Run does (#333).
func TestRunStreamCancelDuringOutput(t *testing.T) {
	f := &fakeProcesses{outputEntered: make(chan struct{}, 1)}
	e := newFakeProcessEnv(t, f)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	errc := make(chan error, 1)
	go func() {
		_, err := e.Run(ctx, env.ShellRequest{Command: "sleep 100"})
		errc <- err
	}()
	<-f.outputEntered
	cancel()
	if err := <-errc; !errors.Is(err, context.Canceled) {
		t.Fatalf("streaming Run cancelled during the output = %v, want context.Canceled", err)
	}
}

// A stdin write that fails fails the Run and kills the process. Without
// acceptInput, the fake's WriteProcessInput answers Unimplemented.
func TestRunPollStdinFailureKills(t *testing.T) {
	f := &fakeProcesses{pollsUntilExit: 100}
	e := newFakeProcessEnv(t, f)
	_, err := e.Run(t.Context(), env.ShellRequest{Command: "cat", Stdin: []byte("in"), Poll: true})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("Run = %v, want the Unimplemented stdin error", err)
	}
	if killed, _ := f.snapshot(); len(killed) != 1 {
		t.Fatalf("an abandoned process must be killed once, got %v", killed)
	}
}

// A polled Run whose output read fails after the exit with Unavailable on
// every attempt exhausts the reopen budget and returns the last failure
// mapped once: one "env:" prefix, the code readable with status.Code,
// retryable.
func TestRunPollOutputReadErrorMappedOnce(t *testing.T) {
	f := &fakeProcesses{pollsUntilExit: 1, outputCode: codes.Unavailable}
	e := newFakeProcessEnv(t, f)
	_, err := e.Run(t.Context(), env.ShellRequest{Command: "true", Poll: true})
	if err == nil {
		t.Fatal("Run succeeded, want the output read's error")
	}
	if n := strings.Count(err.Error(), "env:"); n != 1 {
		t.Fatalf("error %q has %d \"env:\" prefixes, want 1", err, n)
	}
	if status.Code(err) != codes.Unavailable || !env.Retryable(err) {
		t.Fatalf("status.Code = %v, Retryable = %v; want Unavailable and true", status.Code(err), env.Retryable(err))
	}
	if _, reqs := f.snapshot(); len(reqs) != env.OutputAttempts {
		t.Fatalf("%d output reads, want %d", len(reqs), env.OutputAttempts)
	}
}

// Duration ends at the poll that saw the exit, before the output read.
func TestRunPollDurationExcludesOutputRead(t *testing.T) {
	const delay = 300 * time.Millisecond
	f := &fakeProcesses{pollsUntilExit: 1, outputDelay: delay}
	e := newFakeProcessEnv(t, f)
	res, err := e.Run(t.Context(), env.ShellRequest{Command: "true", Poll: true})
	if err != nil {
		t.Fatal(err)
	}
	if res.Duration <= 0 || res.Duration >= delay {
		t.Fatalf("Duration = %v, want > 0 and below the %v output read", res.Duration, delay)
	}
}

// Another poll error fails the Run at once and kills the process.
func TestRunPollOtherPollErrorFails(t *testing.T) {
	f := &fakeProcesses{pollsUntilExit: 100, pollErrors: 1, pollCode: codes.Internal}
	e := newFakeProcessEnv(t, f)
	_, err := e.Run(t.Context(), env.ShellRequest{Command: "sleep 100", Poll: true})
	if status.Code(err) != codes.Internal {
		t.Fatalf("Run = %v, want the Internal poll error", err)
	}
	if killed, _ := f.snapshot(); len(killed) != 1 {
		t.Fatalf("an abandoned process must be killed once, got %v", killed)
	}
}

// Cancelling ctx kills the process; FindProcess then reports it exited.
func TestRunPollKillsOnCancel(t *testing.T) {
	f := &fakeProcesses{pollsUntilExit: 1 << 30}
	e := newFakeProcessEnv(t, f)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	if _, err := e.Run(ctx, env.ShellRequest{Command: "sleep 100", Poll: true}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a cancelled Run = %v, want context.DeadlineExceeded", err)
	}
	if killed, _ := f.snapshot(); len(killed) != 1 || killed[0] != "p1" {
		t.Fatalf("the process must be killed after a cancel, got %v", killed)
	}
	p, err := e.FindProcess(t.Context(), "p1")
	if err != nil || p.GetState() != ateenvv1alpha.ProcessState_PROCESS_STATE_EXITED {
		t.Fatalf("FindProcess after the cancel = %v, %v; want EXITED", p, err)
	}
}

// A polled Run holds no guest stream while the process runs: the router
// sees no StreamProcessOutput until the exit, then one read. The streaming
// Run holds one, which shows the count sees it.
func TestRunPollHoldsNoStreamWhileRunning(t *testing.T) {
	f := newFixture(t)
	sb := f.create(t, "sb-poll-streams")
	const path = ateenvv1alpha.ProcessService_StreamProcessOutput_FullMethodName
	for _, poll := range []bool{true, false} {
		t.Run(fmt.Sprintf("poll=%v", poll), func(t *testing.T) {
			_, before := f.router.GuestRequests(path)
			type result struct {
				res *env.ShellResponse
				err error
			}
			done := make(chan result, 1)
			start := time.Now()
			go func() {
				res, err := sb.Run(t.Context(), env.ShellRequest{Command: "sleep 1; echo done", Poll: poll})
				done <- result{res, err}
			}()
			// Sample while the command sleeps.
			maxOpen := 0
			for time.Since(start) < 700*time.Millisecond {
				open, _ := f.router.GuestRequests(path)
				maxOpen = max(maxOpen, open)
				time.Sleep(5 * time.Millisecond)
			}
			r := <-done
			if r.err != nil {
				t.Fatal(r.err)
			}
			if r.res.Stdout != "done\n" || r.res.ExitCode != 0 {
				t.Fatalf("result %+v", r.res)
			}
			if r.res.Duration < time.Second {
				t.Errorf("Duration = %v, want at least the 1 s the command sleeps", r.res.Duration)
			}
			_, after := f.router.GuestRequests(path)
			if poll {
				if maxOpen != 0 || after-before != 1 {
					t.Errorf("polled Run: %d streams open while the process ran, %d in all; want 0 and 1", maxOpen, after-before)
				}
			} else if maxOpen != 1 {
				t.Errorf("streaming Run: %d streams open while the process ran, want 1", maxOpen)
			}
		})
	}
}

// TimedOut is exit 137 at or past Timeout, in both modes: a command the
// guest's timer kills, and not one that SIGKILLs itself early.
func TestRunTimedOutAndDuration(t *testing.T) {
	f := newFixture(t)
	sb := f.create(t, "sb-timed-out")
	for _, poll := range []bool{false, true} {
		t.Run(fmt.Sprintf("poll=%v", poll), func(t *testing.T) {
			res, err := sb.Run(t.Context(), env.ShellRequest{Command: "sleep 10", Timeout: time.Second, Poll: poll})
			if err != nil {
				t.Fatal(err)
			}
			if res.ExitCode != 137 || !res.TimedOut || res.Duration < time.Second {
				t.Errorf("sleep 10 with a 1 s timeout = %+v, want exit 137, TimedOut, Duration >= 1s", res)
			}

			res, err = sb.Run(t.Context(), env.ShellRequest{Command: "kill -9 $$", Timeout: time.Minute, Poll: poll})
			if err != nil {
				t.Fatal(err)
			}
			if res.ExitCode != 137 || res.TimedOut || res.Duration <= 0 {
				t.Errorf("kill -9 $$ = %+v, want exit 137, not TimedOut, Duration > 0", res)
			}

			res, err = sb.Run(t.Context(), env.ShellRequest{Command: "true", Poll: poll})
			if err != nil {
				t.Fatal(err)
			}
			if res.ExitCode != 0 || res.TimedOut || res.Duration <= 0 {
				t.Errorf("true = %+v, want exit 0, not TimedOut, Duration > 0", res)
			}
		})
	}
}

// Cancelling the ctx of a polled Run kills the guest process before Run
// returns.
func TestRunPollCancelKillsGuestProcess(t *testing.T) {
	f := newFixture(t)
	sb := f.create(t, "sb-poll-cancel")
	pidFile := filepath.Join(t.TempDir(), "pid")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	errc := make(chan error, 1)
	go func() {
		_, err := sb.Run(ctx, env.ShellRequest{Command: "echo $$ > " + pidFile + "; exec sleep 30", Poll: true})
		errc <- err
	}()
	var pid int
	for deadline := time.Now().Add(10 * time.Second); ; {
		if b, err := os.ReadFile(pidFile); err == nil && strings.HasSuffix(string(b), "\n") {
			pid, _ = strconv.Atoi(strings.TrimSpace(string(b)))
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the command did not start")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := syscall.Kill(pid, 0); err != nil {
		t.Fatalf("process %d is not running before the cancel: %v", pid, err)
	}
	// The command can write its pid before StartProcess returns. Cancel
	// only once Run polls, so it has the process ID it needs for the kill
	// (#333; a cancel during StartProcess is TestRunContextEndsDuringStartProcess).
	f.calls.waitFor(t, "/ateenv.v1alpha.ProcessService/GetProcess")
	cancel()
	if err := <-errc; !errors.Is(err, context.Canceled) {
		t.Fatalf("a cancelled Run = %v, want context.Canceled", err)
	}
	if err := syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("process %d after the cancel: kill -0 = %v, want ESRCH", pid, err)
	}
}

// Run reports the guest's Process.timed_out when the guest sends it, in
// both modes, and uses the exit-code heuristic only when the field is
// absent (a guest that predates it).
func TestRunTimedOutGuestField(t *testing.T) {
	yes, no := true, false
	cases := []struct {
		name    string
		guest   *bool
		timeout time.Duration
		want    bool
	}{
		{"guest true, no Timeout (default timeout)", &yes, 0, true},
		{"guest false, no Timeout", &no, 0, false},
		{"guest false beats the heuristic (OOM kill)", &no, time.Nanosecond, false},
		{"absent, heuristic fires", nil, time.Nanosecond, true},
		{"absent, no Timeout", nil, 0, false},
	}
	for _, poll := range []bool{false, true} {
		for _, tc := range cases {
			t.Run(fmt.Sprintf("poll=%v/%s", poll, tc.name), func(t *testing.T) {
				f := &fakeProcesses{pollsUntilExit: 1, exitAtStart: !poll, exitCode: 137, timedOut: tc.guest}
				e := newFakeProcessEnv(t, f)
				res, err := e.Run(t.Context(), env.ShellRequest{Command: "sleep 10", Timeout: tc.timeout, Poll: poll})
				if err != nil {
					t.Fatal(err)
				}
				if res.ExitCode != 137 || res.TimedOut != tc.want {
					t.Errorf("Run = exit %d, TimedOut %v; want exit 137, TimedOut %v", res.ExitCode, res.TimedOut, tc.want)
				}
			})
		}
	}
}

// TestWF28RunWaitForOutputEOF checks WF-28: ShellRequest.WaitForOutputEOF is
// forwarded to StartProcessRequest.WaitForOutputEof in both streamed and polled
// Run modes.
func TestWF28RunWaitForOutputEOF(t *testing.T) {
	for _, poll := range []bool{false, true} {
		for _, want := range []bool{false, true} {
			t.Run(fmt.Sprintf("poll=%v/wait=%v", poll, want), func(t *testing.T) {
				f := &fakeProcesses{pollsUntilExit: 1, exitAtStart: !poll}
				e := newFakeProcessEnv(t, f)
				if _, err := e.Run(t.Context(), env.ShellRequest{
					Command:          "echo ok",
					Poll:             poll,
					WaitForOutputEOF: want,
				}); err != nil {
					t.Fatal(err)
				}
				f.mu.Lock()
				defer f.mu.Unlock()
				if len(f.startReqs) != 1 {
					t.Fatalf("startReqs = %d, want 1", len(f.startReqs))
				}
				if got := f.startReqs[0].GetWaitForOutputEof(); got != want {
					t.Errorf("StartProcessRequest.WaitForOutputEof = %v, want %v", got, want)
				}
			})
		}
	}
}
