//go:build leandiff

package engine

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync/atomic"
	"testing"

	"github.com/anaregdesign/tarp/internal/storage"
)

type leanCall struct {
	Op   string
	Keys []int
	Puts []bool
}

type leanReply struct {
	Kind, Predecessor string
	Uncertain         bool
}

var leanKeys = [][]byte{[]byte("gate"), []byte("a"), []byte("b"), []byte("absent"), []byte("c")}

func (c leanCall) invoke(db *DB) error {
	keys := make([][]byte, len(c.Keys))
	for i, k := range c.Keys {
		keys[i] = leanKeys[k]
	}
	v := []byte{1}
	switch c.Op {
	case "put":
		if len(keys) == 1 {
			return db.Put(keys[0], v)
		}
		batch := make([]Entry, len(keys))
		for i, k := range keys {
			batch[i] = Entry{Key: k, Value: v}
		}
		return db.BatchPut(batch)
	case "strict":
		if len(keys) == 1 {
			return db.Delete(keys[0])
		}
		return db.BatchDelete(keys)
	case "mixed":
		return db.ApplyMixed(len(keys), func(i int) MixedOp {
			if c.Puts[i] {
				return MixedOp{Key: keys[i], Value: v}
			}
			return MixedOp{Key: keys[i], Delete: true}
		})
	}
	return fmt.Errorf("unexpected operation %q", c.Op)
}

func observeCaller(t *testing.T, err, injected error) leanReply {
	t.Helper()
	if err == nil {
		return leanReply{Kind: "success"}
	}
	var op *OpError
	var bad *BatchKeyError
	reply := leanReply{Uncertain: errors.Is(err, ErrCommitUncertain)}
	switch {
	case errors.As(err, &op):
		if !errors.Is(err, injected) {
			t.Fatalf("lost injected cause: %v", err)
		}
		reply.Kind = string(op.Outcome)
		if op.Phase == "group-predecessor" {
			var predecessor *OpError
			if !errors.As(op.Err, &predecessor) {
				t.Fatalf("lost predecessor: %v", err)
			}
			reply.Predecessor = string(predecessor.Outcome)
		}
	case errors.Is(err, ErrNotFound):
		reply.Kind = "missing-0"
		if errors.As(err, &bad) {
			reply.Kind = fmt.Sprintf("missing-%d", bad.Index)
		}
	default:
		t.Fatalf("unexpected call error: %v", err)
	}
	return reply
}

func TestLeanGroupCommit(t *testing.T) {
	var cases []struct {
		Hook     string
		Requests []leanCall
		Replies  []leanReply
		Healthy  bool
		Live     []bool
	}
	raw, err := os.ReadFile(os.Getenv("TARP_LEAN_CASES"))
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases) != 33 {
		t.Fatalf("incomplete corpus: %d cases", len(cases))
	}
	for i, tc := range cases {
		t.Run(fmt.Sprintf("%d-%s", i, tc.Hook), func(t *testing.T) {
			if len(tc.Requests) != len(tc.Replies) || len(tc.Requests) < 5 || len(tc.Live) != len(leanKeys) {
				t.Fatal("incomplete history")
			}
			// Use the first writer as a gate and cut only the queued group.
			var writes atomic.Int32
			var hit atomic.Bool
			gate, release := make(chan struct{}), make(chan struct{})
			injected := errors.New("group I/O fault")
			db := newTestDBWithHooks(t, Options{}, &storage.IO{Hook: func(point string) error {
				if point == "data.write:before" {
					writes.Add(1)
				}
				if point == "data.sync:before" && writes.Load() == 1 {
					close(gate)
					<-release
				}
				if writes.Load() == 2 && point == tc.Hook && hit.CompareAndSwap(false, true) {
					return injected
				}
				return nil
			}}, parkedMaintenance())
			calls := make([]func() error, len(tc.Requests))
			for j, call := range tc.Requests {
				calls[j] = func() error { return call.invoke(db) }
			}
			got := queuedCommits(t, db, gate, release, calls...)
			if hit.Load() != (tc.Hook != "success") {
				t.Fatal("fault hook not exercised")
			}
			for j, err := range got {
				if actual := observeCaller(t, err, injected); actual != tc.Replies[j] {
					t.Errorf("caller %d %+v: Go %+v (%v), Lean %+v", j, tc.Requests[j], actual, err, tc.Replies[j])
				}
			}
			_, err := db.Get(leanKeys[3])
			if tc.Healthy {
				if !errors.Is(err, ErrNotFound) {
					t.Fatalf("healthy lookup: %v", err)
				}
			} else if !errors.Is(err, ErrUnhealthy) || !errors.Is(db.Put(leanKeys[3], []byte{1}), ErrUnhealthy) {
				t.Fatalf("expected stopped handle, lookup: %v", err)
			}
			dir := db.store.Dir
			if err := db.Close(); err != nil && !errors.Is(err, injected) {
				t.Fatal(err)
			}
			next, err := Open(dir, Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if e := next.Close(); e != nil {
					t.Error(e)
				}
			}()
			for j, want := range tc.Live {
				v, e := next.Get(leanKeys[j])
				expected := []byte{1}
				if j == 0 {
					expected = make([]byte, 128)
				}
				if (want && (e != nil || !bytes.Equal(v, expected))) || (!want && !errors.Is(e, ErrNotFound)) {
					t.Errorf("reopened key %q: Go %x %v, Lean live=%t", leanKeys[j], v, e, want)
				}
			}
		})
	}
}
