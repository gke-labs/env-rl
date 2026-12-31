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

package process

import (
	"errors"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// outputExitGrace is how long reap waits, after a process exited, for its
// output pipes to reach end of file, unless TrackerConfig.OutputExitGrace
// sets another time. Without a descendant that holds them that is at once.
// The grace is for a short-lived child that carries output of the process,
// such as the reader of a process substitution; a descendant that outlives
// it does not delay the exit further. It stays well under reapWaitTimeout,
// so SignalProcess and WriteProcessInput on a process that is gone still
// see the exit recorded within their wait.
const outputExitGrace = 250 * time.Millisecond

// outputDrainLimit bounds how many bytes a copier reads for one drain. A
// drain has to bring in what the pipe held when it started, which is at
// most the pipe's capacity: 64 KiB by default on Linux, and 1 MiB
// (fs.pipe-max-size) at most for a process without CAP_SYS_RESOURCE. The
// limit keeps a descendant that writes without pause from holding the drain
// open. A process that made its pipe larger than the limit can have output
// left in it when the drain ends: that output is dropped.
const outputDrainLimit = 1 << 20

// Why the tracker stopped the copy of an output stream that had not reached
// end of file, as passed to TrackerConfig.OnOutputDetached. A bounded
// vocabulary, fit for a metric label.
const (
	// OutputDetachGrace: the stream was still open at the end of the output
	// grace.
	OutputDetachGrace = "grace"
	// OutputDetachTimeout: the stream was still open when the command timeout
	// expired while waiting for output EOF (StartOptions.WaitForOutputEOF,
	// after at least OutputExitGrace).
	OutputDetachTimeout = "timeout"
	// OutputDetachDrainLimit: the drain copied outputDrainLimit bytes and
	// stopped. The pipe can hold more output, which the copier drops. The
	// drain does not look, so the pipe can also be empty.
	OutputDetachDrainLimit = "drain_limit"
)

// outputDrainFallback bounds a drain on a pipe that takes no read deadline,
// where the copier cannot be asked to report an empty pipe. It is the bound
// reap uses for a PTY.
const outputDrainFallback = 100 * time.Millisecond

// outputCopier copies one output pipe of a process into its spool. It owns
// the read end, so the process can exit, and reap can record that exit,
// while a descendant still holds the write end: os/exec's own copier would
// keep cmd.Wait from returning until the descendant closed it (#43).
//
// The copier runs until every holder of the write end closed it. Before
// that, drain tells when the output the process itself wrote is in the
// spool, and detach makes the copier drop what comes later.
type outputCopier struct {
	r   *os.File
	dst io.Writer

	// drained is closed once a drain has emptied the pipe or read
	// outputDrainLimit bytes, or at the end of the copy. done is closed at
	// the end of the copy, before drained: a drain that returns because the
	// copy ended finds done closed, so detach gives no reason for it.
	drained   chan struct{}
	done      chan struct{}
	drainOnce sync.Once

	// limited is set when a drain stopped at outputDrainLimit.
	limited atomic.Bool

	// discard is set by detach: the copier then reads and drops the output.
	// writeMu guards discard, dst and every write to dst, so no write is in
	// flight once detach has returned. detach also sets dst to nil.
	writeMu sync.Mutex
	discard bool
}

func newOutputCopier(r *os.File, dst io.Writer) *outputCopier {
	return &outputCopier{r: r, dst: dst, drained: make(chan struct{}), done: make(chan struct{})}
}

func (c *outputCopier) markDrained() { c.drainOnce.Do(func() { close(c.drained) }) }

// write copies p to the destination, unless the copier is detached.
func (c *outputCopier) write(p []byte) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if !c.discard {
		_, _ = c.dst.Write(p)
	}
}

// detach makes the copier drop the output from now on: when it returns, the
// copier writes nothing more to the destination, and the owner can close
// it. The copier keeps reading until the last holder closes the pipe, so
// that holder never blocks on a full pipe or gets SIGPIPE.
//
// detach returns "" when the copy had ended, which is at the end of file
// unless a read failed: the copier then wrote all that it read. Else the
// pipe can still give output, which the copier drops, and detach returns
// why the copy stopped before the end of file: OutputDetachDrainLimit after
// a drain that stopped at its limit, else OutputDetachGrace. The copy can
// end right after that with no output dropped, when the last holder closes
// the pipe and leaves nothing in it, or closed it before a drain that
// stopped at its limit with the pipe just empty.
//
// detach also sets the destination to nil, so the garbage collector can
// free it while a descendant keeps the pipe open.
func (c *outputCopier) detach() (reason string) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	c.discard = true
	c.dst = nil
	// done is read under writeMu: the copier takes writeMu for each write,
	// so a write that comes after this one finds discard set, and a copy
	// that has ended writes nothing more.
	select {
	case <-c.done:
		return ""
	default:
	}
	if c.limited.Load() {
		return OutputDetachDrainLimit
	}
	return OutputDetachGrace
}

// run copies until EOF or a read error, then closes the read end.
func (c *outputCopier) run() {
	defer c.markDrained()
	defer close(c.done) // before drained: see the fields
	defer c.r.Close()
	buf := make([]byte, 32*1024)
	for {
		n, err := c.r.Read(buf)
		if n > 0 {
			c.write(buf[:n])
		}
		switch {
		case err == nil:
		case errors.Is(err, os.ErrDeadlineExceeded):
			// drain interrupted the read. A read past its deadline returns
			// without looking at the pipe, so read what the pipe holds now
			// before reporting it empty.
			_ = c.r.SetReadDeadline(time.Time{})
			if c.readAvailable(buf) {
				return
			}
			c.markDrained()
		default:
			return
		}
	}
}

// readAvailable copies what the pipe holds without waiting. It stops once it
// has copied outputDrainLimit bytes, so at most one buffer more than that,
// and then sets limited. It reports whether it reached EOF.
func (c *outputCopier) readAvailable(buf []byte) (eof bool) {
	rc, err := c.r.SyscallConn()
	if err != nil {
		return false
	}
	for left := outputDrainLimit; left > 0; {
		var n int
		var rerr error
		if err := rc.Read(func(fd uintptr) bool {
			n, rerr = syscall.Read(int(fd), buf)
			return true // never wait: an empty pipe ends the drain
		}); err != nil {
			return false
		}
		switch {
		case n > 0:
			c.write(buf[:n])
			left -= n
		case rerr == nil:
			return true
		case rerr == syscall.EINTR:
		default:
			// EAGAIN: the pipe is empty. The read loop reports any other
			// error.
			return false
		}
	}
	c.limited.Store(true)
	return false
}

// drain returns once the output written to the pipe before the call is in
// the spool, up to outputDrainLimit bytes. Call it after the process
// exited: its own output is then complete, and only a descendant can add
// more. A descendant that keeps writing does not hold drain open.
func (c *outputCopier) drain() {
	if err := c.r.SetReadDeadline(time.Now()); err != nil {
		select {
		case <-c.done:
			return
		default:
		}
		// The pipe takes no deadline, so the copier cannot be interrupted.
		// Give it a bounded time, as reap gives a PTY.
		timer := time.NewTimer(outputDrainFallback)
		defer timer.Stop()
		select {
		case <-c.drained:
		case <-timer.C:
		}
		return
	}
	<-c.drained
}
