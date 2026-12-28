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
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/agent-substrate/env/internal/apiservice"
	"github.com/agent-substrate/env/internal/ate"
	"github.com/agent-substrate/env/internal/envstore"
	"github.com/agent-substrate/env/internal/internaltest/fakecontrol"
	"github.com/agent-substrate/env/internal/snapstore"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
)

// TestCheckEnvironmentStoreFlags: a wrong value of a store flag is an error
// of the start, before the server waits for the control plane.
func TestCheckEnvironmentStoreFlags(t *testing.T) {
	for _, tc := range []struct {
		store string
		qps   float64
		burst int
		ok    bool
	}{
		{"", defaultEnvironmentStoreQPS, defaultEnvironmentStoreBurst, true},
		{"configmaps", defaultEnvironmentStoreQPS, defaultEnvironmentStoreBurst, true},
		{"configmaps", -1, 0, true},
		{"bogus", defaultEnvironmentStoreQPS, defaultEnvironmentStoreBurst, false},
		{"ConfigMaps", defaultEnvironmentStoreQPS, defaultEnvironmentStoreBurst, false},
		// client-go reads zero as its own default, 5 and 10.
		{"configmaps", 0, 100, false},
		{"configmaps", 50, 0, false},
		// With the store off the limits are not used.
		{"", 0, 0, true},
	} {
		err := checkEnvironmentStoreFlags(tc.store, tc.qps, tc.burst)
		if (err == nil) != tc.ok {
			t.Errorf("checkEnvironmentStoreFlags(%q, %v, %d) = %v, want ok = %v", tc.store, tc.qps, tc.burst, err, tc.ok)
		}
	}
}

func TestEnvironmentStoreClientConfig(t *testing.T) {
	in := &rest.Config{Host: "https://kubernetes.default.svc"}
	got := environmentStoreClientConfig(in, defaultEnvironmentStoreQPS, defaultEnvironmentStoreBurst)
	if got.QPS != 50 || got.Burst != 100 || got.Host != in.Host {
		t.Errorf("config = QPS %v, burst %d, host %q, want 50, 100 and the host of the input", got.QPS, got.Burst, got.Host)
	}
	if in.QPS != 0 || in.Burst != 0 {
		t.Errorf("the input config changed: QPS %v, burst %d", in.QPS, in.Burst)
	}
	// client-go reads a negative QPS as no limit in the client.
	if got := environmentStoreClientConfig(in, -1, 100); got.QPS >= 0 {
		t.Errorf("with a negative value: QPS %v, want a negative QPS", got.QPS)
	}
	if got := environmentStoreClientConfig(in, 7.5, 3); got.QPS != 7.5 || got.Burst != 3 {
		t.Errorf("config = QPS %v, burst %d, want the given 7.5 and 3", got.QPS, got.Burst)
	}
}

// TestEnvironmentStoreDeletesAreNotHeldByClientGoDefaultLimit: with
// client-go's default limit, 5 requests per second after a burst of 10, the
// 40 object deletes below take 6 s. DeleteEnvironment deletes one object
// inside the RPC, thus a fleet teardown would wait on the client, not on
// Kubernetes. The store's client has a limit of its own.
func TestEnvironmentStoreDeletesAreNotHeldByClientGoDefaultLimit(t *testing.T) {
	var served atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete {
			t.Errorf("request %s %s, want only deletes", r.Method, r.URL.Path)
		}
		served.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Success"}`))
	}))
	defer srv.Close()
	config := environmentStoreClientConfig(&rest.Config{Host: srv.URL}, defaultEnvironmentStoreQPS, defaultEnvironmentStoreBurst)
	client, err := corev1client.NewForConfig(config)
	if err != nil {
		t.Fatal(err)
	}
	store := envstore.New(client.ConfigMaps("ate-env"), "ate-env")

	const deletes = 40
	var wg sync.WaitGroup
	var failed atomic.Int64
	start := time.Now()
	for range deletes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			if err := store.Delete(ctx, envstore.Record{Atespace: "team", ID: "env-1"}); err != nil {
				failed.Add(1)
			}
		}()
	}
	wg.Wait()
	if took := time.Since(start); took > 3*time.Second || failed.Load() != 0 || served.Load() != deletes {
		t.Errorf("%d deletes took %s, %d failed, %d reached the server; want all served in less than the 6 s of client-go's default limit", deletes, took.Round(time.Millisecond), failed.Load(), served.Load())
	}
}

// TestTG36SweepNeedsStore checks TG-36: ate-env-api refuses to start with
// --template-gc-idle and no --environment-store=configmaps, before dialing the
// control plane.
func TestTG36SweepNeedsStore(t *testing.T) {
	if runAsMain() {
		return
	}
	if err := checkTemplateGCFlags("", 0, apiservice.DefaultTemplateGCFailedIdle); err != nil {
		t.Errorf("idle=0 without store = %v, want nil", err)
	}
	if err := checkTemplateGCFlags("configmaps", time.Hour, apiservice.DefaultTemplateGCFailedIdle); err != nil {
		t.Errorf("idle=1h with configmaps = %v, want nil", err)
	}
	for _, store := range []string{"", "bogus"} {
		err := checkTemplateGCFlags(store, time.Hour, apiservice.DefaultTemplateGCFailedIdle)
		if err == nil || !strings.Contains(err.Error(), "--environment-store=configmaps") {
			t.Errorf("checkTemplateGCFlags(%q, 1h, 1h) = %v, want error naming --environment-store=configmaps", store, err)
		}
	}
	out := exitMain(t, "-listen=127.0.0.1:0", "--template-gc-idle=1h")
	if !strings.Contains(out, "--template-gc-idle") || !strings.Contains(out, "--environment-store=configmaps") {
		t.Fatalf("exitMain output = %q, want --template-gc-idle and --environment-store=configmaps", out)
	}
}

// TestTG37SweepIdleMinimum checks TG-37: ate-env-api refuses to start with a
// non-zero --template-gc-idle under 1h (including negative values), before
// dialing the control plane.
func TestTG37SweepIdleMinimum(t *testing.T) {
	if runAsMain() {
		return
	}
	for _, okIdle := range []time.Duration{0, time.Hour, 24 * time.Hour} {
		if err := checkTemplateGCFlags("configmaps", okIdle, apiservice.DefaultTemplateGCFailedIdle); err != nil {
			t.Errorf("checkTemplateGCFlags(idle=%s) = %v, want nil", okIdle, err)
		}
	}
	for _, bad := range []string{"-1h", "1ns", "30m", "59m59s"} {
		d, err := time.ParseDuration(bad)
		if err != nil {
			t.Fatal(err)
		}
		if err := checkTemplateGCFlags("configmaps", d, apiservice.DefaultTemplateGCFailedIdle); err == nil || !strings.Contains(err.Error(), "--template-gc-idle") {
			t.Errorf("checkTemplateGCFlags(idle=%s) = %v, want error naming --template-gc-idle", bad, err)
		}
		out := exitMain(t, "-listen=127.0.0.1:0", "--environment-store=configmaps", "--template-gc-idle="+bad)
		if !strings.Contains(out, "--template-gc-idle") || !strings.Contains(out, "1h0m0s") {
			t.Errorf("exitMain(--template-gc-idle=%s) = %q, want --template-gc-idle and 1h0m0s", bad, out)
		}
	}
}

// TestTG43FailedIdleMinimum checks TG-43: with --template-gc-idle set,
// ate-env-api refuses --template-gc-failed-idle under 20m (including 0 and
// negative values) before dialing the control plane, and ignores it when
// --template-gc-idle is 0.
func TestTG43FailedIdleMinimum(t *testing.T) {
	if runAsMain() {
		return
	}
	for _, okFailed := range []time.Duration{20 * time.Minute, time.Hour, 24 * time.Hour} {
		if err := checkTemplateGCFlags("configmaps", time.Hour, okFailed); err != nil {
			t.Errorf("checkTemplateGCFlags(failed=%s) = %v, want nil", okFailed, err)
		}
	}
	for _, bad := range []string{"-1m", "0s", "19m59s"} {
		d, err := time.ParseDuration(bad)
		if err != nil {
			t.Fatal(err)
		}
		if err := checkTemplateGCFlags("", 0, d); err != nil {
			t.Errorf("checkTemplateGCFlags(idle=0, failed=%s) = %v, want nil (ignored when off)", bad, err)
		}
		if err := checkTemplateGCFlags("configmaps", time.Hour, d); err == nil || !strings.Contains(err.Error(), "--template-gc-failed-idle") {
			t.Errorf("checkTemplateGCFlags(idle=1h, failed=%s) = %v, want error naming --template-gc-failed-idle", bad, err)
		}
		out := exitMain(t, "-listen=127.0.0.1:0", "--environment-store=configmaps", "--template-gc-idle=1h", "--template-gc-failed-idle="+bad)
		if !strings.Contains(out, "--template-gc-failed-idle") || !strings.Contains(out, "20m0s") {
			t.Errorf("exitMain(--template-gc-failed-idle=%s) = %q, want --template-gc-failed-idle and 20m0s", bad, out)
		}
	}
}

func selectsOnlyLabel(sel labels.Selector, key string) bool {
	return sel != nil && !sel.Empty() && sel.Matches(labels.Set{key: "ate-env"})
}

// stallListMaps blocks List calls whose non-empty label selector matches
// matchLabel until ctx ends, then returns an empty list so client-go's
// reflector exits cleanly inside synctest without triggering its global
// wall-clock-seeded error backoff.
type stallListMaps struct {
	corev1client.ConfigMapInterface
	matchLabel string
}

func (m stallListMaps) List(ctx context.Context, opts metav1.ListOptions) (*corev1.ConfigMapList, error) {
	if sel, err := labels.Parse(opts.LabelSelector); err == nil && selectsOnlyLabel(sel, m.matchLabel) {
		<-ctx.Done()
		return &corev1.ConfigMapList{}, nil
	}
	return m.ConfigMapInterface.List(ctx, opts)
}

func TestStartEnvironmentStores(t *testing.T) {
	t.Run("idle_zero_starts_no_template_informer", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			ctx, cancel := context.WithCancel(bt.Context())
			defer cancel()
			k8s := fake.NewSimpleClientset()
			ctrl := fakecontrol.New()
			svc := apiservice.New(ate.NewControlClient(ctrl.Client()), "127.0.0.1:1", "")
			if err := startEnvironmentStores(ctx, k8s.CoreV1().ConfigMaps("ate-env"), "ate-env", svc, 0, time.Minute, true); err != nil {
				bt.Fatal(err)
			}
			synctest.Wait()
			if svc.Store == nil || svc.SnapshotStore == nil || !svc.SnapshotStore.HasSynced() ||
				svc.TemplateStore != nil || svc.TemplateGCIdle != 0 || svc.TemplateGCDryRun {
				bt.Fatalf("unexpected server state: store=%v sstore=%v tstore=%v idle=%s dry=%v",
					svc.Store, svc.SnapshotStore, svc.TemplateStore, svc.TemplateGCIdle, svc.TemplateGCDryRun)
			}
			var sawSnap bool
			for _, a := range k8s.Actions() {
				if la, ok := a.(k8stesting.ListActionImpl); ok {
					r := la.GetListRestrictions()
					if selectsOnlyLabel(r.Labels, snapstore.LabelAtespace) {
						sawSnap = true
					}
					if selectsOnlyLabel(r.Labels, envstore.LabelTemplateAtespace) || strings.Contains(r.Fields.String(), envstore.TemplateEpochName) {
						bt.Fatalf("unexpected template list with idle=0: %+v", r)
					}
				}
			}
			if !sawSnap {
				bt.Fatal("expected snapshot store informer list on shared client")
			}
			cancel()
		})
	})

	t.Run("idle_positive_shares_client_and_starts_sweep", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			ctx, cancel := context.WithCancel(bt.Context())
			defer cancel()
			k8s := fake.NewSimpleClientset()
			ctrl := fakecontrol.New()
			svc := apiservice.New(ate.NewControlClient(ctrl.Client()), "127.0.0.1:1", "")
			if err := startEnvironmentStores(ctx, k8s.CoreV1().ConfigMaps("ate-env"), "ate-env", svc, 2*time.Hour, 30*time.Minute, true); err != nil {
				bt.Fatal(err)
			}
			synctest.Wait()
			if svc.Store == nil || svc.SnapshotStore == nil || !svc.SnapshotStore.HasSynced() ||
				svc.TemplateStore == nil || !svc.TemplateStore.HasSynced() {
				bt.Fatalf("stores not ready: store=%v sstore=%v tstore=%v", svc.Store, svc.SnapshotStore, svc.TemplateStore)
			}
			if svc.TemplateGCIdle != 2*time.Hour || svc.TemplateGCFailedIdle != 30*time.Minute || !svc.TemplateGCDryRun {
				bt.Fatalf("flags = (%s, %s, %v), want (2h, 30m, true)",
					svc.TemplateGCIdle, svc.TemplateGCFailedIdle, svc.TemplateGCDryRun)
			}
			// The first sweep runs immediately on the shared ConfigMapInterface and creates the epoch.
			if _, err := k8s.CoreV1().ConfigMaps("ate-env").Get(ctx, envstore.TemplateEpochName, metav1.GetOptions{}); err != nil {
				bt.Fatalf("expected epoch created by initial sweep: %v", err)
			}
			var sawEnv, sawSnap, sawTmpl bool
			for _, a := range k8s.Actions() {
				if la, ok := a.(k8stesting.ListActionImpl); ok {
					sel := la.GetListRestrictions().Labels
					switch {
					case selectsOnlyLabel(sel, envstore.LabelTemplateAtespace):
						sawTmpl = true
					case selectsOnlyLabel(sel, snapstore.LabelAtespace):
						sawSnap = true
					case selectsOnlyLabel(sel, envstore.LabelAtespace):
						sawEnv = true
					}
				}
			}
			if !sawEnv || !sawSnap || !sawTmpl {
				bt.Fatalf("shared client selectors: sawEnv=%v sawSnap=%v sawTmpl=%v, want all true", sawEnv, sawSnap, sawTmpl)
			}
			cancel()
			synctest.Wait()
		})
	})

	// SN-8: a failed snapshot store sync leaves all stores unset and skips
	// starting the template store.
	t.Run("snapshot_store_run_failure_leaves_server_unset", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			ctx, cancel := context.WithCancel(bt.Context())
			defer cancel()
			k8s := fake.NewSimpleClientset()
			maps := stallListMaps{
				ConfigMapInterface: k8s.CoreV1().ConfigMaps("ate-env"),
				matchLabel:         snapstore.LabelAtespace,
			}
			ctrl := fakecontrol.New()
			svc := apiservice.New(ate.NewControlClient(ctrl.Client()), "127.0.0.1:1", "")
			err := startEnvironmentStores(ctx, maps, "ate-env", svc, time.Hour, time.Hour, false)
			if err == nil || !strings.Contains(err.Error(), "--environment-store") || !strings.Contains(err.Error(), "snapstore:") {
				bt.Fatalf("err = %v, want error naming --environment-store and snapstore", err)
			}
			if svc.Store != nil || svc.SnapshotStore != nil || svc.TemplateStore != nil {
				bt.Fatalf("expected stores unset on failure, got store=%v sstore=%v tstore=%v",
					svc.Store, svc.SnapshotStore, svc.TemplateStore)
			}
			for _, a := range k8s.Actions() {
				if la, ok := a.(k8stesting.ListActionImpl); ok && selectsOnlyLabel(la.GetListRestrictions().Labels, envstore.LabelTemplateAtespace) {
					bt.Fatal("template store started after snapshot store failed")
				}
			}
			cancel()
			synctest.Wait()
		})
	})

	t.Run("template_store_run_failure_leaves_server_unset", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			ctx, cancel := context.WithCancel(bt.Context())
			defer cancel()
			k8s := fake.NewSimpleClientset()
			k8s.PrependReactor("list", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
				la := a.(k8stesting.ListActionImpl)
				if la.GetListRestrictions().Fields.String() == "metadata.name="+envstore.TemplateEpochName {
					return true, nil, errors.New("epoch read failed")
				}
				return false, nil, nil
			})
			ctrl := fakecontrol.New()
			svc := apiservice.New(ate.NewControlClient(ctrl.Client()), "127.0.0.1:1", "")
			err := startEnvironmentStores(ctx, k8s.CoreV1().ConfigMaps("ate-env"), "ate-env", svc, time.Hour, time.Hour, false)
			if err == nil || !strings.Contains(err.Error(), "--template-gc-idle") {
				bt.Fatalf("err = %v, want error naming --template-gc-idle", err)
			}
			if svc.Store != nil || svc.SnapshotStore != nil || svc.TemplateStore != nil {
				bt.Fatalf("expected stores unset on failure, got store=%v sstore=%v tstore=%v",
					svc.Store, svc.SnapshotStore, svc.TemplateStore)
			}
			cancel()
		})
	})
}
