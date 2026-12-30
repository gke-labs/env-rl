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
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
)

// Sidecars are extra runtimes started next to the guest, from the same
// container: typically a second data-plane daemon that was mounted into the
// actor as an image volume (see docs/rootfs-images/RUNTIMES.md). The guest is
// the container's only process by contract, so it is the one that starts
// them, restarts them if they exit, and folds their readiness into /readyz.

// multiFlag collects the values of a repeatable flag.
type multiFlag []string

func (m *multiFlag) String() string { return strings.Join(*m, "; ") }

func (m *multiFlag) Set(v string) error {
	if strings.TrimSpace(v) == "" {
		return errors.New("value must not be empty")
	}
	*m = append(*m, v)
	return nil
}

// parseSidecar turns a -sidecar value into argv. Values are split on
// whitespace and no quoting is interpreted: sidecars run without a shell, so
// a runtime that needs one ships a wrapper script in its layer. The binary
// must be an absolute path, which is what a mounted layer provides and what
// keeps the guest independent of the rootfs image's PATH.
func parseSidecar(v string) ([]string, error) {
	argv := strings.Fields(v)
	if len(argv) == 0 {
		return nil, errors.New("sidecar command is empty")
	}
	if !filepath.IsAbs(argv[0]) {
		return nil, fmt.Errorf("sidecar %q: the binary must be an absolute path (sidecars run without a shell or PATH lookup)", argv[0])
	}
	return argv, nil
}

const (
	sidecarMinBackoff = time.Second
	sidecarMaxBackoff = 30 * time.Second
	// sidecarStopGrace is how long a stopped sidecar's process group gets to exit
	// and release the output pipes after SIGTERM before it is SIGKILLed.
	sidecarStopGrace = 5 * time.Second
	// sidecarStableAfter is how long a sidecar must have run for its next
	// restart to start from the minimum backoff again.
	sidecarStableAfter = time.Minute
)

// runSidecar runs argv until ctx is done, restarting it whenever it exits.
// The sidecar gets the guest's environment plus env, the sidecar-only
// variables (NAME=VALUE) that main took out of the guest's environment.
// The backoff doubles from one second to thirty while the sidecar keeps
// failing quickly and resets once it has run for a while. Output goes to
// logf, one line at a time, prefixed with the binary's name.
func runSidecar(ctx context.Context, argv, env []string, logf func(string, ...any)) {
	name := filepath.Base(argv[0])
	backoff := sidecarMinBackoff
	for {
		cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
		cmd.Env = append(os.Environ(), env...)
		out := &lineLogger{prefix: name, logf: logf}
		cmd.Stdout = out
		cmd.Stderr = out
		// The sidecar runs in its own process group so that stopping it also
		// stops what it spawned. On shutdown the group gets SIGTERM, then
		// sidecarStopGrace to exit and release the output pipes, then SIGKILL.
		// Killing only the direct child is not enough: a wrapper script (the
		// documented way to pass quoted arguments) would die alone while its
		// child kept the pipes open, and Wait would block until that child
		// exited. On Linux `sh -c` forks its command; bash on macOS execs it,
		// which is why the test passed on one and hung on the other.
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		cmd.Cancel = func() error {
			logf("sidecar %s: context done, SIGTERM to process group %d", name, cmd.Process.Pid)
			return signalGroup(cmd.Process.Pid, syscall.SIGTERM)
		}
		cmd.WaitDelay = sidecarStopGrace
		start := time.Now()
		err := cmd.Run()
		out.flush()
		// One stop sequence for every path. On shutdown it finishes what
		// Cancel started; before a restart it clears what a crashed sidecar
		// left behind, so the new one does not compete with its own orphans
		// for ports, pipes or lock files.
		if cmd.Process != nil {
			stopGroup(name, cmd.Process.Pid, sidecarStopGrace, logf)
		}
		if ctx.Err() != nil {
			logf("sidecar %s stopped", name)
			return
		}
		ran := time.Since(start)
		logf("sidecar %s exited after %s: %v; restarting in %s", name, ran.Round(time.Millisecond), err, backoff)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		if ran >= sidecarStableAfter {
			backoff = sidecarMinBackoff
		} else {
			backoff = min(backoff*2, sidecarMaxBackoff)
		}
	}
}

// stopGroup is the one way a sidecar's process group is taken down: SIGTERM,
// up to grace for the group to disappear, then SIGKILL for what is left. Each
// step is logged so a shutdown or a restart can be followed in the guest log.
// A group that is already gone (ESRCH) or that holds only zombies is success.
func stopGroup(name string, pid int, grace time.Duration, logf func(string, ...any)) {
	stopGroupWith(name, pid, grace, groupAlive, logf)
}

func stopGroupWith(name string, pid int, grace time.Duration, checkAlive func(int) (bool, error), logf func(string, ...any)) {
	// A failed member scan is logged once. The check runs each 20 ms.
	scanFailed := false
	alive := func() bool {
		ok, err := checkAlive(pid)
		if err != nil && !scanFailed {
			scanFailed = true
			logf("sidecar %s: cannot read the members of process group %d, treating it as alive while signal 0 reaches it: %v", name, pid, err)
		}
		return ok
	}
	if !alive() {
		logf("sidecar %s: process group %d already exited", name, pid)
		return
	}
	logf("sidecar %s: SIGTERM to process group %d, waiting up to %s", name, pid, grace)
	_ = signalGroup(pid, syscall.SIGTERM)
	deadline := time.Now().Add(grace)
	for alive() {
		if time.Now().After(deadline) {
			logf("sidecar %s: process group %d still alive after %s, SIGKILL", name, pid, grace)
			_ = signalGroup(pid, syscall.SIGKILL)
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	logf("sidecar %s: process group %d exited after SIGTERM", name, pid)
}

// groupAlive reports whether a process that can still run remains in the
// group led by pid. Signal 0 performs the permission and existence checks
// without delivering anything; ESRCH means the group is gone. Signal 0 also
// reaches a group that holds only zombies, so groupHasLiveMember looks at the
// members where the platform allows it. With a non-nil error the result is
// the answer of signal 0 alone.
func groupAlive(pid int) (bool, error) {
	if errors.Is(syscall.Kill(-pid, 0), syscall.ESRCH) {
		return false, nil
	}
	return groupHasLiveMember(pid)
}

// signalGroup sends sig to the process group led by pid. A group that no
// longer exists is not an error: everything in it has already exited. The
// calls after Wait name a reaped pid; a reused pid leading another group is
// possible in theory, but the window is microseconds in a sandbox whose pid
// space is nearly empty.
func signalGroup(pid int, sig syscall.Signal) error {
	if err := syscall.Kill(-pid, sig); err != nil && !errors.Is(err, syscall.ESRCH) {
		return err
	}
	return nil
}

// lineLogger writes complete lines to logf with a prefix; a partial trailing
// line is kept until the next write or flush.
type lineLogger struct {
	prefix string
	logf   func(string, ...any)
	mu     sync.Mutex
	buf    bytes.Buffer
}

func (l *lineLogger) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.buf.Write(p)
	for {
		line, err := l.buf.ReadString('\n')
		if err != nil {
			// No newline yet: put the partial line back.
			l.buf.Reset()
			l.buf.WriteString(line)
			break
		}
		l.logf("[%s] %s", l.prefix, strings.TrimRight(line, "\r\n"))
	}
	return len(p), nil
}

func (l *lineLogger) flush() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.buf.Len() > 0 {
		l.logf("[%s] %s", l.prefix, l.buf.String())
		l.buf.Reset()
	}
}

// readyGate makes /readyz wait for the sidecars' own readiness endpoints.
// Each URL is polled until it answers 2xx once; after that it is not asked
// again. Readiness is a start-up gate, so Substrate's wakeup probe admits
// traffic only when every runtime in the actor is serving, not a liveness
// check on the sidecars.
//
// The sidecar check does not run on the probe request. Substrate drops each
// probe request after 250 ms and polls every 1 ms, so a check bound to the
// request would be cancelled with it, and a sidecar that takes longer than
// 250 ms to answer would never count as ready. Each pending URL has at most
// one check in flight, with its own checkTimeout, and checks of one URL
// start at least minInterval apart. Ready starts the checks of all pending
// URLs together and waits up to readyWait in total for them, thus fast
// sidecars' answers, 2xx or not, are returned at once, and slow ones are
// recorded for a later probe.
type readyGate struct {
	urls         []string
	client       *http.Client
	checkTimeout time.Duration
	readyWait    time.Duration
	minInterval  time.Duration

	mu        sync.Mutex
	seen      map[string]bool
	inflight  map[string]*readyCheck
	last      map[string]string
	lastStart map[string]time.Time
}

// readyCheck is one request to a sidecar readiness URL. ok and why are set
// before done is closed.
type readyCheck struct {
	done chan struct{}
	ok   bool
	why  string
}

const (
	// sidecarCheckTimeout bounds one request to a sidecar readiness URL.
	sidecarCheckTimeout = 2 * time.Second
	// sidecarReadyWait bounds how long one /readyz call waits for the checks
	// in flight, all URLs together; it stays well inside the wakeup probe's
	// 250 ms request limit.
	sidecarReadyWait = 100 * time.Millisecond
	// sidecarCheckInterval is the shortest gap between two check starts for
	// one URL. The probe polls each 1 ms, and a sidecar that refuses
	// connections at once would otherwise get about 1000 requests a second
	// while it boots.
	sidecarCheckInterval = 50 * time.Millisecond
)

func newReadyGate(urls []string) *readyGate {
	return &readyGate{
		urls:         urls,
		client:       &http.Client{},
		checkTimeout: sidecarCheckTimeout,
		readyWait:    sidecarReadyWait,
		minInterval:  sidecarCheckInterval,
		seen:         make(map[string]bool, len(urls)),
		inflight:     make(map[string]*readyCheck, len(urls)),
		last:         make(map[string]string, len(urls)),
		lastStart:    make(map[string]time.Time, len(urls)),
	}
}

// Ready reports whether every URL has answered 2xx, and if not, which one is
// still pending and why: the first in flag order. ctx only bounds the wait;
// the checks themselves go on.
func (g *readyGate) Ready(ctx context.Context) (bool, string) {
	type pending struct {
		url, last string
		check     *readyCheck
	}
	var todo []pending
	g.mu.Lock()
	for _, u := range g.urls {
		if !g.seen[u] {
			todo = append(todo, pending{u, g.last[u], g.startCheckLocked(u)})
		}
	}
	g.mu.Unlock()
	if len(todo) == 0 {
		return true, ""
	}

	timer := time.NewTimer(g.readyWait)
	defer timer.Stop()
	for _, p := range todo {
		select {
		case <-p.check.done:
			if !p.check.ok {
				return false, p.check.why
			}
		case <-timer.C:
			return false, pendingReason(p.url, p.last)
		case <-ctx.Done():
			return false, pendingReason(p.url, p.last)
		}
	}
	return true, ""
}

func pendingReason(u, last string) string {
	if last != "" {
		return fmt.Sprintf("sidecar readiness %s: check in flight; last: %s", u, last)
	}
	return fmt.Sprintf("sidecar readiness %s: check in flight", u)
}

// startCheckLocked returns the check in flight for u, or starts one, no
// sooner than minInterval after the previous start. g.mu must be held.
func (g *readyGate) startCheckLocked(u string) *readyCheck {
	if c := g.inflight[u]; c != nil {
		return c
	}
	now := time.Now()
	delay := time.Duration(0)
	if prev, ok := g.lastStart[u]; ok {
		delay = max(prev.Add(g.minInterval).Sub(now), 0)
	}
	g.lastStart[u] = now.Add(delay)
	c := &readyCheck{done: make(chan struct{})}
	g.inflight[u] = c
	go func() {
		if delay > 0 {
			time.Sleep(delay)
		}
		ctx, cancel := context.WithTimeout(context.Background(), g.checkTimeout)
		defer cancel()
		ok, why := g.check(ctx, u)
		g.mu.Lock()
		if ok {
			g.seen[u] = true
		} else {
			g.last[u] = why
		}
		delete(g.inflight, u)
		c.ok, c.why = ok, why
		g.mu.Unlock()
		close(c.done)
	}()
	return c
}

// check sends one GET to u and reports whether it answered 2xx.
func (g *readyGate) check(ctx context.Context, u string) (bool, string) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return false, fmt.Sprintf("sidecar readiness %s: %v", u, err)
	}
	resp, err := g.client.Do(req)
	if err != nil {
		return false, fmt.Sprintf("sidecar readiness %s: %v", u, err)
	}
	resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return false, fmt.Sprintf("sidecar readiness %s: HTTP %d", u, resp.StatusCode)
	}
	return true, ""
}
