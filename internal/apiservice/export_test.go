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
	"testing"
	"time"

	"google.golang.org/grpc"
)

// SetWarmTimings shortens the backoff between the attempts of a WarmImage
// probe's create, resume and delete, and the budget of its delete, for the
// duration of t.
func SetWarmTimings(t *testing.T, retryInitial, retryMax, deleteTimeout time.Duration) {
	oldInitial, oldMax, oldDelete := warmRetryInitial.Load(), warmRetryMax.Load(), warmDeleteTimeout.Load()
	warmRetryInitial.Store(retryInitial)
	warmRetryMax.Store(retryMax)
	warmDeleteTimeout.Store(deleteTimeout)
	t.Cleanup(func() {
		warmRetryInitial.Store(oldInitial)
		warmRetryMax.Store(oldMax)
		warmDeleteTimeout.Store(oldDelete)
	})
}

// SetTemplateRecreateTimeout sets the bound of the recreate loop and
// waitForTemplateDelete for the duration of t.
func SetTemplateRecreateTimeout(t *testing.T, d time.Duration) {
	old := templateRecreateTimeout
	templateRecreateTimeout = d
	t.Cleanup(func() { templateRecreateTimeout = old })
}

// WarmProbesInFlight reports the probe slots WarmImage calls hold on this
// server, over every selector, for tests that wait for a cancelled call's
// cleanup to end.
func (s *Server) WarmProbesInFlight() int {
	s.warmSlots.mu.Lock()
	defer s.warmSlots.mu.Unlock()
	total := 0
	for _, w := range s.warmSlots.m {
		w.mu.Lock()
		total += w.inflight
		w.mu.Unlock()
	}
	return total
}

// WarmSlotRegistryLen reports how many selector keys warmSlots holds.
func (s *Server) WarmSlotRegistryLen() int {
	s.warmSlots.mu.Lock()
	defer s.warmSlots.mu.Unlock()
	return len(s.warmSlots.m)
}

// SetWarmLateCreateSettle sets how long WarmImage watches for the late create
// of a probe whose create was never confirmed, for the duration of t.
func SetWarmLateCreateSettle(t *testing.T, d time.Duration) {
	old := warmLateCreateSettle.Load()
	warmLateCreateSettle.Store(d)
	t.Cleanup(func() { warmLateCreateSettle.Store(old) })
}

// RouterConns returns a slice copy of the active pooled router connections.
func (s *Server) RouterConns() []*grpc.ClientConn {
	s.routerPoolMu.Lock()
	defer s.routerPoolMu.Unlock()
	out := make([]*grpc.ClientConn, len(s.routerConns))
	copy(out, s.routerConns)
	return out
}

// RouterAddr returns the address that guest calls dial.
func (s *Server) RouterAddr() string { return s.routerAddr }

// SetRouterAddr changes the address that guest calls dial. Call it before the
// first guest call.
func (s *Server) SetRouterAddr(addr string) { s.routerAddr = addr }

// PickPooledRouterConn returns the pooled connection the next guest call gets.
func (s *Server) PickPooledRouterConn() (*grpc.ClientConn, error) { return s.pickPooledRouterConn() }

// IsAwakeCached reports whether targetActor is currently recorded as awake in the awake cache.
func (s *Server) IsAwakeCached(targetActor string) bool {
	if s.awakeEnvs == nil {
		return false
	}
	return s.awakeEnvs.Contains(targetActor)
}

// AwakeCacheLen reports the total number of entries held in boundedAwakeCache.
func (s *Server) AwakeCacheLen() int {
	if s.awakeEnvs == nil {
		return 0
	}
	s.awakeEnvs.mu.Lock()
	defer s.awakeEnvs.mu.Unlock()
	return len(s.awakeEnvs.entries)
}

// DeadlineDeleteTries and DeadlineTryInterval are the limits of the deadline
// sweep, for its tests.
const (
	DeadlineDeleteTries = deadlineDeleteTries
	DeadlineTryInterval = deadlineTryInterval
)

// ForkPrepWaiters reports how many callers are currently awaiting an in-flight
// ForkEnvironment suspend/tag preparation for (atespace, id).
func (s *Server) ForkPrepWaiters(atespace, id string) int {
	s.forkOps.mu.Lock()
	defer s.forkOps.mu.Unlock()
	prep, ok := s.forkOps.inFlight[forkSourceKey{atespace: atespace, id: id}]
	if !ok {
		return 0
	}
	prep.mu.Lock()
	defer prep.mu.Unlock()
	return prep.prepWaiters
}
