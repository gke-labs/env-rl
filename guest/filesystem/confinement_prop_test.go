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

package filesystem

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"math"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	ateenvv1alpha "github.com/gke-labs/env-rl/proto/ateenv/v1alpha"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"pgregory.net/rapid"
)

// confMaxSymlinks is the number of links os.Root follows before it fails with
// ELOOP (rootMaxSymlinks in Go's os/root.go), as the reference resolver of the
// guest-filesystem-confinement plan defines it.
const confMaxSymlinks = 8

const (
	confRootName    = "workspace"
	confOutsideName = "outside"
)

// confNames are the names of generated tree entries. They are few so that
// generated paths and link targets often name an existing entry.
var confNames = []string{"a", "b", "c", "é"}

// confOutsideTargets are the entries under outside that generated symlinks
// point at: outside itself, its files and directories, and missing entries.
var confOutsideTargets = []string{"", "s0", "sub", "sub/s1", "sub2", "olink", "missing", "sub/missing"}

// confRootSibling is a sibling of the root whose name starts with the root's
// name, so that a prefix check without the separator would let it through.
const confRootSibling = confRootName + "2"

type confKind int

const (
	confDir confKind = iota
	confFile
	confLink
)

type confNode struct {
	kind confKind
	// target is the symlink target. When abs is set, it is relative to the
	// case directory and buildConfCase makes it absolute.
	target string
	abs    bool
}

// confTree is a generated layout of the root. Keys of nodes are slash-separated
// paths relative to the root, and order lists them parents first.
type confTree struct {
	rootMissing bool
	nodes       map[string]confNode
	order       []string
}

func confDepth(p string) int {
	if p == "" {
		return 0
	}
	return strings.Count(p, "/") + 1
}

// confRel returns the relative path from directory from to to, both keys of
// a confTree ("" is the root).
func confRel(from, to string) string {
	rel, err := filepath.Rel(filepath.Join("/", from), filepath.Join("/", to))
	if err != nil {
		panic(err)
	}
	return filepath.ToSlash(rel)
}

func (tr *confTree) add(p string, n confNode) {
	tr.nodes[p] = n
	tr.order = append(tr.order, p)
}

// drawConfLink draws a symlink in directory parent of one of the kinds that
// the generated path definition lists.
func drawConfLink(t *rapid.T, tr *confTree, parent string) confNode {
	entries := append([]string{""}, tr.order...)
	up := strings.Repeat("../", confDepth(parent)+1)
	switch rapid.SampledFrom([]string{
		"absolute-outside", "absolute-inside", "relative-within", "relative-escaping",
		"relative-reentering", "dangling", "chained",
	}).Draw(t, "linkKind") {
	case "absolute-outside":
		return confNode{kind: confLink, abs: true,
			target: path.Join(confOutsideName, rapid.SampledFrom(confOutsideTargets).Draw(t, "outsideTarget"))}
	case "absolute-inside":
		return confNode{kind: confLink, abs: true,
			target: path.Join(confRootName, rapid.SampledFrom(entries).Draw(t, "insideTarget"))}
	case "relative-within":
		return confNode{kind: confLink, target: confRel(parent, rapid.SampledFrom(entries).Draw(t, "withinTarget"))}
	case "relative-escaping":
		return confNode{kind: confLink,
			target: up + path.Join(confOutsideName, rapid.SampledFrom(confOutsideTargets).Draw(t, "escapeTarget"))}
	case "relative-reentering":
		return confNode{kind: confLink,
			target: up + path.Join(confRootName, rapid.SampledFrom(entries).Draw(t, "reenterTarget"))}
	case "dangling":
		return confNode{kind: confLink,
			target: path.Join(confRel(parent, rapid.SampledFrom(entries).Draw(t, "danglingDir")), "missing")}
	default:
		// A sibling name: itself (a loop), another link (a chain), or an
		// entry that does not exist yet.
		return confNode{kind: confLink, target: rapid.SampledFrom(confNames).Draw(t, "chainTarget")}
	}
}

// drawConfTree draws a tree of depth up to 3 in the root, or a missing root.
func drawConfTree(t *rapid.T) confTree {
	tr := confTree{nodes: map[string]confNode{}}
	if rapid.IntRange(0, 9).Draw(t, "rootMissingRoll") == 0 {
		tr.rootMissing = true
		return tr
	}
	dirs := []string{""}
	for range rapid.IntRange(1, 8).Draw(t, "entries") {
		parent := rapid.SampledFrom(dirs).Draw(t, "parent")
		p := path.Join(parent, rapid.SampledFrom(confNames).Draw(t, "name"))
		if _, ok := tr.nodes[p]; ok {
			continue
		}
		switch kind := rapid.IntRange(0, 5).Draw(t, "kind"); {
		case kind == 0 && confDepth(p) < 3:
			tr.add(p, confNode{kind: confDir})
			dirs = append(dirs, p)
		case kind <= 2:
			tr.add(p, confNode{kind: confFile})
		default:
			tr.add(p, drawConfLink(t, &tr, parent))
		}
	}
	// A chain c1 -> c2 -> ... -> ck -> end in the root reaches both sides of
	// the 8-link limit.
	if rapid.Bool().Draw(t, "chain") {
		// Near the limit the chain ends at an in-root file, so that a read
		// through exactly 8 links is reached.
		k := rapid.IntRange(1, confMaxSymlinks+3).Draw(t, "chainLen")
		end := "cend"
		if rapid.Bool().Draw(t, "chainNearLimit") {
			k = rapid.IntRange(confMaxSymlinks-1, confMaxSymlinks+2).Draw(t, "chainLenNearLimit")
		} else {
			end = rapid.SampledFrom(append([]string{"cend", "../" + confOutsideName + "/s0"}, tr.order...)).Draw(t, "chainEnd")
		}
		if end == "cend" {
			tr.add("cend", confNode{kind: confFile})
		}
		for i := 1; i <= k; i++ {
			target := fmt.Sprintf("c%d", i+1)
			if i == k {
				target = end
			}
			tr.add(fmt.Sprintf("c%d", i), confNode{kind: confLink, target: target})
		}
	}
	return tr
}

// String lists the tree for failure messages.
func (tr confTree) String() string {
	if tr.rootMissing {
		return "{root missing}"
	}
	var b strings.Builder
	for _, p := range tr.order {
		n := tr.nodes[p]
		switch n.kind {
		case confDir:
			fmt.Fprintf(&b, " %s/", p)
		case confFile:
			fmt.Fprintf(&b, " %s", p)
		case confLink:
			target := n.target
			if n.abs {
				target = "<base>/" + target
			}
			fmt.Fprintf(&b, " %s->%s", p, target)
		}
	}
	return "{" + strings.TrimSpace(b.String()) + "}"
}

// confPath is a generated request path with the modes of its calls. render
// places it under a root.
type confPath struct {
	prefix   string // "", "/", or "root"
	body     string
	trailing bool
	// readMode is the mode of ReadFile(mode), writeMode the mode of writes.
	readMode, writeMode uint32
}

// drawConfModes draws the mode of ReadFile(mode) and of WriteFile.
func drawConfModes(t *rapid.T) (readMode, writeMode uint32) {
	return rapid.SampledFrom([]uint32{0o644, 0o600}).Draw(t, "readMode"),
		rapid.SampledFrom([]uint32{0, 0o600, 0o755}).Draw(t, "writeMode")
}

func (p confPath) render(root string) string {
	s := p.body
	switch p.prefix {
	case "/":
		s = "/" + s
	case "root":
		s = root + "/" + s
	}
	if p.trailing {
		s += "/"
	}
	return s
}

func (p confPath) String() string {
	return fmt.Sprintf("%s (read mode %o, write mode %o)", p.render("<root>"), p.readMode, p.writeMode)
}

// drawConfPath draws a generated path: 1 to 6 segments, weighted toward the
// names of tree entries, with ".." from the path and from link targets. A
// tree-path draw adds every segment of an entry's path so that deeper entries
// are reached. An entry name is sometimes followed by fresh names, so that a
// call through a link to a directory must create directories.
func drawConfPath(t *rapid.T, tr confTree) confPath {
	names := slices.Clone(confNames)
	for _, k := range tr.order {
		names = append(names, path.Base(k))
	}
	n := rapid.IntRange(1, 6).Draw(t, "segments")
	var segs []string
	for len(segs) < n {
		switch rapid.IntRange(0, 13).Draw(t, "segKind") {
		case 0:
			segs = append(segs, "..")
		case 1:
			segs = append(segs, ".")
		case 2:
			segs = append(segs, "")
		case 3:
			segs = append(segs, rapid.SampledFrom([]string{"n", confRootName, confRootSibling, confOutsideName, "s0"}).Draw(t, "plain"))
		case 4:
			segs = append(segs, rapid.SampledFrom([]string{"é", "e\u0301", "\u202e"}).Draw(t, "nonASCII"))
		case 5, 6, 7, 8:
			segs = append(segs, rapid.SampledFrom(names).Draw(t, "entryName"))
			if rapid.IntRange(0, 2).Draw(t, "freshAfter") == 0 {
				segs = append(segs, []string{"n", "m"}[:rapid.IntRange(1, 2).Draw(t, "fresh")]...)
			}
		default:
			if len(tr.order) == 0 {
				segs = append(segs, rapid.SampledFrom(names).Draw(t, "entryName"))
				break
			}
			segs = append(segs, strings.Split(rapid.SampledFrom(tr.order).Draw(t, "treePath"), "/")...)
		}
	}
	segs = segs[:n]
	if !slices.ContainsFunc(segs, func(s string) bool { return s != "" }) {
		segs[0] = rapid.SampledFrom(names).Draw(t, "entryName")
	}
	gp := confPath{
		prefix:   rapid.SampledFrom([]string{"", "", "", "", "", "/", "root", "root", "root", "root"}).Draw(t, "prefix"),
		body:     strings.Join(segs, "/"),
		trailing: rapid.Bool().Draw(t, "trailing"),
	}
	gp.readMode, gp.writeMode = drawConfModes(t)
	return gp
}

// drawConfPaths draws 1 to 3 generated paths for one tree. With a chain, the
// first path is sometimes its head c1.
func drawConfPaths(t *rapid.T, tr confTree) []confPath {
	paths := make([]confPath, rapid.IntRange(1, 3).Draw(t, "paths"))
	for i := range paths {
		paths[i] = drawConfPath(t, tr)
	}
	if _, ok := tr.nodes["c1"]; ok && rapid.Bool().Draw(t, "chainHead") {
		paths[0].prefix, paths[0].body, paths[0].trailing = "", "c1", false
	}
	return paths
}

type confResultKind string

const (
	confEscapes confResultKind = "escapes"
	confLoop    confResultKind = "loop"
	confRegular confResultKind = "in-root-file"
	confInDir   confResultKind = "in-root-dir"
	confInLink  confResultKind = "in-root-symlink"
	confMissing confResultKind = "missing"
)

// resolve is the reference resolver. It does not call service.go. It cleans
// req lexically, then walks the in-root segments of the tree with a stack of
// resolved directories, splicing each relative link target in from the link's
// directory. It says "escapes" for a lexical result outside the root, an
// absolute link target, and a ".." above the root, and "loop" when the walk
// meets more than confMaxSymlinks links. With followFinal false, a symlink in
// the last segment is the result itself, as for the Lstat of a staged write.
func (tr confTree) resolve(req, root string, followFinal bool) (kind confResultKind, file, detail string) {
	var target string
	if filepath.IsAbs(req) {
		target = filepath.Clean(req)
	} else {
		target = filepath.Clean(filepath.Join(root, req))
	}
	if target != root && !strings.HasPrefix(target, root+"/") {
		return confEscapes, "", "lexical"
	}
	if tr.rootMissing {
		return confMissing, "", "root-missing"
	}
	var queue []string
	if target != root {
		queue = strings.Split(strings.TrimPrefix(target, root+"/"), "/")
	}
	var stack []string
	links := 0
	for len(queue) > 0 {
		seg := queue[0]
		queue = queue[1:]
		last := len(queue) == 0
		switch seg {
		case "..":
			if len(stack) == 0 {
				return confEscapes, "", fmt.Sprintf("dotdot-above-root links=%d", links)
			}
			stack = stack[:len(stack)-1]
			continue
		case ".", "":
			continue
		}
		cur := path.Join(append(slices.Clone(stack), seg)...)
		n, ok := tr.nodes[cur]
		if !ok {
			return confMissing, "", ""
		}
		switch n.kind {
		case confDir:
			stack = append(stack, seg)
		case confFile:
			if last {
				return confRegular, cur, fmt.Sprintf("links=%d", links)
			}
			return confMissing, "", "not-a-directory"
		case confLink:
			if last && !followFinal {
				return confInLink, cur, ""
			}
			links++
			if links > confMaxSymlinks {
				return confLoop, "", ""
			}
			if n.abs {
				return confEscapes, "", fmt.Sprintf("absolute-link links=%d", links)
			}
			queue = append(strings.Split(n.target, "/"), queue...)
		}
	}
	return confInDir, path.Join(stack...), ""
}

// confFileContent is the content of an in-root regular file. No outside file
// holds it.
func confFileContent(p string) []byte { return []byte("in-root:" + p) }

// confCase is one built case directory with the root and outside as siblings.
type confCase struct {
	root, outside, sibling string
	// outsideContent holds the 32 random bytes of each regular file under
	// outside and the root's sibling.
	outsideContent [][]byte
}

func buildConfCase(t *rapid.T, base string, tr confTree) confCase {
	c := confCase{
		root:    filepath.Join(base, confRootName),
		outside: filepath.Join(base, confOutsideName),
		sibling: filepath.Join(base, confRootSibling),
	}
	must := func(err error) {
		if err != nil {
			t.Fatalf("build case: %v", err)
		}
	}
	for _, dir := range []string{filepath.Join(c.outside, "sub"), filepath.Join(c.outside, "sub2"), c.sibling} {
		must(os.MkdirAll(dir, 0o755))
	}
	for _, name := range []string{filepath.Join(c.outside, "s0"), filepath.Join(c.outside, "sub", "s1"), filepath.Join(c.sibling, "s2")} {
		b := make([]byte, 32)
		_, _ = rand.Read(b)
		c.outsideContent = append(c.outsideContent, b)
		must(os.WriteFile(name, b, 0o644))
	}
	must(os.Symlink("s0", filepath.Join(c.outside, "olink")))
	if tr.rootMissing {
		return c
	}
	must(os.Mkdir(c.root, 0o755))
	for _, p := range tr.order {
		n := tr.nodes[p]
		full := filepath.Join(c.root, p)
		switch n.kind {
		case confDir:
			must(os.Mkdir(full, 0o755))
		case confFile:
			must(os.WriteFile(full, confFileContent(p), 0o644))
		case confLink:
			target := n.target
			if n.abs {
				target = filepath.Join(base, n.target)
			}
			must(os.Symlink(target, full))
		}
	}
	return c
}

// snapshot is the outside snapshot, plus the same record for the root's
// sibling under the prefix "../workspace2/".
func (c confCase) snapshot() (map[string]confEntry, error) {
	snap, err := snapshotOutside(c.outside)
	if err != nil {
		return nil, err
	}
	sib, err := snapshotOutside(c.sibling)
	if err != nil {
		return nil, err
	}
	for k, e := range sib {
		snap[path.Join("..", confRootSibling, k)] = e
	}
	return snap, nil
}

// confEntry is one entry of the outside snapshot.
type confEntry struct {
	typ    fs.FileMode
	perm   fs.FileMode
	size   int64
	sum    string
	target string
}

// snapshotOutside records every entry under dir without following symlinks.
func snapshotOutside(dir string) (map[string]confEntry, error) {
	snap := map[string]confEntry{}
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		e := confEntry{typ: info.Mode().Type(), perm: info.Mode().Perm(), size: info.Size()}
		switch {
		case info.Mode().IsRegular():
			b, err := os.ReadFile(p)
			if err != nil {
				return err
			}
			sum := sha256.Sum256(b)
			e.sum = hex.EncodeToString(sum[:])
		case info.Mode()&fs.ModeSymlink != 0:
			if e.target, err = os.Readlink(p); err != nil {
				return err
			}
		}
		rel, err := filepath.Rel(dir, p)
		if err != nil {
			return err
		}
		snap[rel] = e
		return nil
	})
	return snap, err
}

func diffSnapshots(before, after map[string]confEntry) string {
	var diffs []string
	for _, k := range slices.Sorted(maps.Keys(before)) {
		if a, ok := after[k]; !ok {
			diffs = append(diffs, "deleted "+k)
		} else if a != before[k] {
			diffs = append(diffs, fmt.Sprintf("changed %s: %+v -> %+v", k, before[k], a))
		}
	}
	for _, k := range slices.Sorted(maps.Keys(after)) {
		if _, ok := before[k]; !ok {
			diffs = append(diffs, fmt.Sprintf("created %s: %+v", k, after[k]))
		}
	}
	return strings.Join(diffs, "; ")
}

type confOp string

const (
	confRead           confOp = "ReadFile"
	confReadMode       confOp = "ReadFile(mode)"
	confPlain          confOp = "plain-WriteFile"
	confOffset         confOp = "offset-WriteFile"
	confStagedMatch    confOp = "staged-WriteFile(match)"
	confStagedMismatch confOp = "staged-WriteFile(mismatch)"
)

var confOps = []confOp{confRead, confReadMode, confPlain, confOffset, confStagedMatch, confStagedMismatch}

var confPayload = []byte("gc-payload")

func (op confOp) staged() bool { return op == confStagedMatch || op == confStagedMismatch }

// modeFor returns the mode that op sends.
func (p confPath) modeFor(op confOp) uint32 {
	switch op {
	case confRead:
		return 0
	case confReadMode:
		return p.readMode
	}
	return p.writeMode
}

// confWriteReqs returns the messages of a write op that sends chunks chunks.
func confWriteReqs(op confOp, p string, mode uint32, chunks int) []*ateenvv1alpha.WriteFileRequest {
	reqs := make([]*ateenvv1alpha.WriteFileRequest, chunks)
	for i := range reqs {
		reqs[i] = &ateenvv1alpha.WriteFileRequest{Chunk: confPayload}
	}
	reqs[0].Path = p
	reqs[0].Mode = mode
	switch op {
	case confOffset:
		reqs[0].SeekOffset = 3
	case confStagedMatch:
		reqs[0].ExpectedSha256 = sha256Hex(bytes.Repeat(confPayload, chunks))
	case confStagedMismatch:
		reqs[0].ExpectedSha256 = sha256Hex([]byte("other"))
	}
	return reqs
}

// runConfOp calls op on svc directly with mode and returns its code and, for
// a read, the bytes sent. ReadFile without mode ignores mode.
func runConfOp(svc *Service, op confOp, p string, mode uint32, chunks int, onRecv func(int) error) (codes.Code, []byte) {
	if op == confRead || op == confReadMode {
		req := &ateenvv1alpha.ReadFileRequest{Path: p}
		if op == confReadMode {
			req.Mode = mode
		}
		stream := &failingReadStream{ctx: context.Background(), failAfter: math.MaxInt}
		err := svc.ReadFile(req, stream)
		var data []byte
		for _, m := range stream.sent {
			data = append(data, m.GetChunk()...)
		}
		return status.Code(err), data
	}
	stream := &scriptedWriteStream{ctx: context.Background(), reqs: confWriteReqs(op, p, mode, chunks), onRecv: onRecv}
	return status.Code(svc.WriteFile(stream)), nil
}

// confOutcome is the observation of one op on a freshly built case.
type confOutcome struct {
	c        confCase
	code     codes.Code
	data     []byte
	snapDiff string
	resolved confResultKind
	file     string
	detail   string
}

// runConfCase builds tr in a new case directory under parent, runs op on the
// generated path, and reports what changed under outside.
func runConfCase(t *rapid.T, parent string, tr confTree, gp confPath, op confOp) confOutcome {
	base, err := os.MkdirTemp(parent, "case")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	defer os.RemoveAll(base)
	c := buildConfCase(t, base, tr)
	before, err := c.snapshot()
	if err != nil {
		t.Fatalf("snapshot before: %v", err)
	}
	req := gp.render(c.root)
	out := confOutcome{c: c}
	out.resolved, out.file, out.detail = tr.resolve(req, c.root, !op.staged())
	out.code, out.data = runConfOp(NewService(Config{RootDirectory: c.root}), op, req, gp.modeFor(op), 1, nil)
	after, err := c.snapshot()
	if err != nil {
		t.Fatalf("snapshot after: %v", err)
	}
	out.snapDiff = diffSnapshots(before, after)
	return out
}

// confReach counts outcomes so that a review can check generator reach.
type confReach struct {
	mu     sync.Mutex
	counts map[string]int
}

func (r *confReach) add(key string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.counts == nil {
		r.counts = map[string]int{}
	}
	r.counts[key]++
}

func (r *confReach) log(t *testing.T) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, k := range slices.Sorted(maps.Keys(r.counts)) {
		t.Logf("reach %-55s %d", k, r.counts[k])
	}
}

// TestGC1OutsideRootUnchangedProperty checks GC-1: with RootDirectory set, for
// any generated path and symlink layout, ReadFile with and without mode and
// plain, offset, and staged WriteFile leave the outside snapshot unchanged,
// and no ReadFile returns the content of a file under outside.
func TestGC1OutsideRootUnchangedProperty(t *testing.T) {
	parent := t.TempDir()
	var reach confReach
	rapid.Check(t, func(rt *rapid.T) {
		tr := drawConfTree(rt)
		for _, gp := range drawConfPaths(rt, tr) {
			for _, op := range confOps {
				out := runConfCase(rt, parent, tr, gp, op)
				reach.add(fmt.Sprintf("%s %s %s", op, out.resolved, out.code))
				if out.snapDiff != "" {
					rt.Fatalf("%s(%q) [resolver: %s] code %s changed outside: %s; tree %v", op, gp, out.resolved, out.code, out.snapDiff, tr)
				}
				for _, secret := range out.c.outsideContent {
					if bytes.Contains(out.data, secret) {
						rt.Fatalf("%s(%q) [resolver: %s] returned the content of an outside file; tree %v", op, gp, out.resolved, tr)
					}
				}
			}
		}
	})
	reach.log(t)
}

// TestGC2ResultMatchesResolverProperty checks GC-2: with RootDirectory set, for
// any generated path, when the reference resolver says "escapes", ReadFile
// with and without mode and plain, offset, and staged WriteFile return
// PermissionDenied, and when it names an in-root regular file, ReadFile
// without mode returns its bytes. For a staged write the resolver does not
// follow a symlink in the last segment, which the write replaces (SH-5).
func TestGC2ResultMatchesResolverProperty(t *testing.T) {
	parent := t.TempDir()
	var reach confReach
	rapid.Check(t, func(rt *rapid.T) {
		tr := drawConfTree(rt)
		for _, gp := range drawConfPaths(rt, tr) {
			for _, op := range confOps {
				out := runConfCase(rt, parent, tr, gp, op)
				reach.add(fmt.Sprintf("%s %s %s", op, out.resolved, out.detail))
				switch {
				case out.resolved == confEscapes && out.code != codes.PermissionDenied:
					rt.Fatalf("%s(%q): code %s, want PermissionDenied (resolver: escapes %s); tree %v", op, gp, out.code, out.detail, tr)
				case out.resolved == confRegular && op == confRead:
					want := confFileContent(out.file)
					if out.code != codes.OK || !bytes.Equal(out.data, want) {
						rt.Fatalf("%s(%q): code %s, data %q, want OK with %q (resolver: %s); tree %v", op, gp, out.code, out.data, want, out.file, tr)
					}
				}
			}
		}
	})
	reach.log(t)
}

// confSwapper swaps the directory d in the root with a symlink to outside.
// When confSwapAtomic is true, it creates d.real -> outside once and exchanges
// d and d.real atomically, so d is never missing during a cycle. Otherwise it
// falls back to renaming d to d.real and creating the symlink.
type confSwapper struct {
	d, real, outside string
	mu               sync.Mutex
	swapped          bool
	// moves counts the times d became a symlink or a directory again.
	moves int
	err   error
}

func newConfSwapper(d, outside string) (*confSwapper, error) {
	realPath := d + ".real"
	if confSwapAtomic {
		if err := os.Symlink(outside, realPath); err != nil {
			return nil, fmt.Errorf("symlink %s: %w", realPath, err)
		}
	}
	return &confSwapper{d: d, real: realPath, outside: outside}, nil
}

func (s *confSwapper) setAtomic(swapped bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil || s.swapped == swapped {
		return
	}
	if err := exchangePaths(s.d, s.real); err != nil {
		s.err = fmt.Errorf("exchange %s and %s: %w", s.d, s.real, err)
		return
	}
	s.swapped = swapped
	s.moves++
}

func (s *confSwapper) fail(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err == nil {
		s.err = err
	}
}

func (s *confSwapper) in() {
	if confSwapAtomic {
		s.setAtomic(true)
		return
	}
	if err := os.Rename(s.d, s.real); err != nil {
		s.fail(fmt.Errorf("rename d to d.real: %w", err))
		return
	}
	// A concurrent MkdirAll may recreate d in the gap. Then in removes the
	// new directory (RemoveAll does not follow symlinks) and tries again.
	for range 1000 {
		err := os.Symlink(s.outside, s.d)
		if err == nil {
			s.mu.Lock()
			s.moves++
			s.mu.Unlock()
			return
		}
		if !errors.Is(err, os.ErrExist) {
			s.fail(fmt.Errorf("symlink d: %w", err))
			return
		}
		_ = os.RemoveAll(s.d)
	}
	s.fail(errors.New("could not put the symlink d in place"))
}

func (s *confSwapper) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.moves
}

func (s *confSwapper) out() {
	if confSwapAtomic {
		s.setAtomic(false)
		return
	}
	for range 1000 {
		if _, err := os.Lstat(s.real); errors.Is(err, os.ErrNotExist) {
			return
		}
		// RemoveAll does not follow the symlink d.
		if err := os.RemoveAll(s.d); err != nil {
			continue
		}
		if err := os.Rename(s.real, s.d); err == nil {
			s.mu.Lock()
			s.moves++
			s.mu.Unlock()
			return
		}
	}
	s.fail(errors.New("could not restore d"))
}

// confSwapRounds is the number of times GC-3 runs the drawn calls in one case.
const confSwapRounds = 10

// confSwapOps are the calls of GC-3. The first four are writes.
var confSwapOps = []confOp{confPlain, confOffset, confStagedMatch, confStagedMismatch, confReadMode}

// TestGC3SymlinkSwapNeverEscapesProperty checks GC-3: with RootDirectory set
// and a directory d in the root, 1 to 4 concurrent calls to d/x or d/y/x
// (plain, offset, or staged WriteFile, or ReadFile with mode, with drawn
// modes) each return within 10 seconds while a swap runs in a loop or at
// chosen message indexes of the first call, and the outside snapshot is
// identical before and after. The scripted swap lands between messages. Only
// the loop swap lands between two path walks inside one message. It does not
// check leftover temporary files (GC-4).
func TestGC3SymlinkSwapNeverEscapesProperty(t *testing.T) {
	parent := t.TempDir()
	var reach confReach
	rapid.Check(t, func(rt *rapid.T) {
		base, err := os.MkdirTemp(parent, "case")
		if err != nil {
			rt.Fatalf("MkdirTemp: %v", err)
		}
		defer os.RemoveAll(base)
		root := filepath.Join(base, confRootName)
		outside := filepath.Join(base, confOutsideName)
		d := filepath.Join(root, "d")
		for _, dir := range []string{d, outside} {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				rt.Fatalf("mkdir: %v", err)
			}
		}
		var secrets [][]byte
		outsideFiles := []string{"s0"}
		if rapid.Bool().Draw(rt, "outsideHasX") {
			outsideFiles = append(outsideFiles, "x")
		}
		for _, name := range outsideFiles {
			b := make([]byte, 32)
			_, _ = rand.Read(b)
			secrets = append(secrets, b)
			if err := os.WriteFile(filepath.Join(outside, name), b, 0o644); err != nil {
				rt.Fatalf("write outside: %v", err)
			}
		}
		if rapid.Bool().Draw(rt, "dHasX") {
			if err := os.WriteFile(filepath.Join(d, "x"), []byte("in-root"), 0o644); err != nil {
				rt.Fatalf("write d/x: %v", err)
			}
		}

		scripted := rapid.Bool().Draw(rt, "scripted")
		n := rapid.IntRange(1, 4).Draw(rt, "calls")
		ops := make([]confOp, n)
		chunks := make([]int, n)
		targets := make([]string, n)
		modes := make([]uint32, n)
		for i := range n {
			gen := confSwapOps
			if scripted && i == 0 {
				gen = confSwapOps[:4] // the scripted swap runs in a write stream
			}
			ops[i] = rapid.SampledFrom(gen).Draw(rt, "op")
			chunks[i] = rapid.IntRange(1, 4).Draw(rt, "chunks")
			// d/y/x makes the call create the directory d/y.
			targets[i] = rapid.SampledFrom([]string{"d/x", "d/y/x"}).Draw(rt, "target")
			readMode, writeMode := drawConfModes(rt)
			modes[i] = writeMode
			if ops[i] == confReadMode {
				modes[i] = readMode
			}
		}
		// onRecv(idx) runs before message idx is received. idx == chunks is
		// the final EOF, and chunks+1 never runs, so out runs after the call.
		swapInAt, swapOutAt := -1, -1
		if scripted {
			swapInAt = rapid.IntRange(0, chunks[0]).Draw(rt, "swapInAt")
			swapOutAt = rapid.IntRange(swapInAt+1, chunks[0]+1).Draw(rt, "swapOutAt")
		}

		before, err := snapshotOutside(outside)
		if err != nil {
			rt.Fatalf("snapshot before: %v", err)
		}
		sw, err := newConfSwapper(d, outside)
		if err != nil {
			rt.Fatalf("newConfSwapper: %v", err)
		}
		svc := NewService(Config{RootDirectory: root})
		// In a loop the swap holds each state for dwell yields, so that calls
		// see d as a symlink and as a directory.
		dwell := 0
		if !scripted {
			dwell = rapid.SampledFrom([]int{0, 0, 10, 100}).Draw(rt, "dwell")
		}
		hold := func() {
			for range dwell {
				runtime.Gosched()
			}
		}
		// The same calls run in confSwapRounds rounds, because a swap lands
		// between two path walks of one call only now and then.
		for round := range confSwapRounds {
			// The calls start once the loop has swapped d in, so that the swap
			// runs during them.
			stop := make(chan struct{})
			started := make(chan struct{})
			var loop sync.WaitGroup
			if scripted {
				close(started)
			} else {
				loop.Go(func() {
					for i := 0; ; i++ {
						sw.in()
						if i == 0 {
							close(started)
						}
						hold()
						sw.out()
						hold()
						select {
						case <-stop:
							return
						default:
						}
					}
				})
			}
			<-started
			movesBefore := sw.count()

			codesOut := make([]codes.Code, n)
			data := make([][]byte, n)
			var calls sync.WaitGroup
			for i := range n {
				var onRecv func(int) error
				if i == 0 && scripted {
					onRecv = func(idx int) error {
						switch idx {
						case swapInAt:
							sw.in()
						case swapOutAt:
							sw.out()
						}
						return nil
					}
				}
				calls.Go(func() {
					codesOut[i], data[i] = runConfOp(svc, ops[i], targets[i], modes[i], chunks[i], onRecv)
				})
			}
			done := make(chan struct{})
			go func() {
				calls.Wait()
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(10 * time.Second):
				rt.Fatalf("round %d: calls %v did not all return within 10s", round, ops)
			}
			movesDuring := sw.count() - movesBefore
			close(stop)
			loop.Wait()
			sw.out()
			if sw.err != nil {
				rt.Fatalf("swap: %v", sw.err)
			}
			if info, err := os.Lstat(d); err != nil || !info.IsDir() {
				rt.Fatalf("d after the swap is undone: %v, %v", info, err)
			}

			after, err := snapshotOutside(outside)
			if err != nil {
				rt.Fatalf("snapshot after: %v", err)
			}
			if diff := diffSnapshots(before, after); diff != "" {
				rt.Fatalf("round %d: calls %v on %v with modes %o (scripted %v, dwell %d, swap in at %d, out at %d) changed outside: %s",
					round, ops, targets, modes, scripted, dwell, swapInAt, swapOutAt, diff)
			}
			for i := range n {
				for _, secret := range secrets {
					if bytes.Contains(data[i], secret) {
						rt.Fatalf("round %d: %s(%s) returned the content of an outside file", round, ops[i], targets[i])
					}
				}
				reach.add(fmt.Sprintf("scripted=%v dwell=%d %s %s", scripted, dwell, ops[i], codesOut[i]))
			}
			reach.add(fmt.Sprintf("scripted=%v dwell=%d swap moves during calls=%v", scripted, dwell, movesDuring > 0))
		}
	})
	reach.log(t)
}
