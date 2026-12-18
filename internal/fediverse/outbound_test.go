// Copyright 2025 Vadim Filin
// SPDX-License-Identifier: AGPL-3.0-or-later

package fediverse

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/Warp-net/bridge-gateway/internal/fediverse/fediversetest"
	"github.com/Warp-net/bridge-gateway/internal/warp"
)

func TestDeliverFollow(t *testing.T) {
	g := testGateway(t)
	f := attachFake(fediversetest.NewInstance(t), g)
	actorURL := f.Actor("bob", nil)

	g.sendFollow("alice", actorURL)
	got := f.Delivered()
	if len(got) != 1 {
		t.Fatalf("deliveries = %d", len(got))
	}
	if got[0].Doc["type"] != TypeFollow || got[0].Doc["actor"] != g.ActorID("alice") {
		t.Fatalf("activity = %+v", got[0].Doc)
	}
	if got[0].Doc["object"] != actorURL {
		t.Fatalf("object = %v", got[0].Doc["object"])
	}
	if got[0].Sig == "" {
		t.Fatal("the Follow must be signed")
	}

	t.Run("an unfollow is delivered as Undo(Follow)", func(t *testing.T) {
		g.sendUndoFollow("alice", actorURL)
		got := f.Delivered()
		last := got[len(got)-1].Doc
		if last["type"] != TypeUndo {
			t.Fatalf("activity = %+v", last)
		}
		inner, _ := last["object"].(map[string]any)
		if inner == nil || inner["type"] != TypeFollow || inner["object"] != actorURL {
			t.Fatalf("undo object = %+v, want the Follow nested", last["object"])
		}
	})

	t.Run("an unresolvable inbox delivers nothing", func(t *testing.T) {
		before := len(f.Delivered())
		g.sendFollow("alice", f.URL("/users/ghost"))
		if got := len(f.Delivered()); got != before {
			t.Fatalf("deliveries = %d, want none", got-before)
		}
	})

	t.Run("a rejected delivery is logged, not fatal", func(t *testing.T) {
		f.Actor("grumpy", nil)
		f.On("/users/grumpy"+pathInbox, func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "blocked", http.StatusForbidden)
		})
		g.sendFollow("alice", f.URL("/users/grumpy")) // must not panic
	})
}

// scanFeeder names the member nodes' owners and serves a follower list per
// user. It counts user listings: the scan must never send one.
type scanFeeder struct {
	mu        sync.Mutex
	owners    []string
	listings  int
	followers map[string][]byte
	failing   map[string]bool
	fallback  []byte
}

func (s *scanFeeder) MemberOwners() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.owners
}

func (s *scanFeeder) setOwners(owners ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.owners = owners
}

func (s *scanFeeder) Request(route string, payload any) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch route {
	case warp.RouteGetUsers:
		s.listings++
		return []byte(`{"users":[]}`), nil
	case warp.RouteGetFollowers:
		if ev, ok := payload.(warp.GetFollowersEvent); ok {
			if s.failing[string(ev.UserId)] {
				return nil, errors.New("owner node down")
			}
			if bt, has := s.followers[string(ev.UserId)]; has {
				return bt, nil
			}
		}
		return s.fallback, nil
	}
	return []byte(`["accepted"]`), nil
}

func (s *scanFeeder) RequestUser(_, route string, payload any) ([]byte, error) {
	return s.Request(route, payload)
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	bt, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return bt
}

func newScanFeeder(t *testing.T, owners ...string) *scanFeeder {
	return &scanFeeder{
		owners:    owners,
		followers: map[string][]byte{},
		failing:   map[string]bool{},
		fallback:  mustJSON(t, warp.FollowersResponse{}),
	}
}

func withFediverseFollower(t *testing.T) []byte {
	return mustJSON(t, warp.FollowersResponse{Followers: []string{"bob@mastodon.social"}})
}

func TestScanFederatesOwnersWithAFediverseFollower(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	feeder := newScanFeeder(t, "alice", "carol", "dave", "erin")
	feeder.followers["alice"] = withFediverseFollower(t)
	feeder.followers["carol"] = withFediverseFollower(t)
	feeder.followers["erin"] = mustJSON(t, warp.FollowersResponse{Followers: []string{"01KZS1PJ7ZCYGZ1AGARA8B2G9N"}})

	g := testGateway(t)
	g.actorIDs = nil // force the resolver down the decode/webfinger path only
	o := NewOutboundFederation(ctx, feeder, g)
	o.scan()

	if !o.federating("alice") || !o.federating("carol") {
		t.Fatal("every owner with a Fediverse follower must be federated")
	}
	if o.federating("dave") {
		t.Fatal("an owner without followers has nobody to federate to")
	}
	if o.federating("erin") {
		t.Fatal("a Warpnet follower is not a Fediverse one")
	}
}

// TestScanDoesNotListUsers guards the self-loop: a /public/get/users listing
// under the gateway's own handle made the node page the gateway's who-to-follow
// back into its user store, so its native users drowned under thousands of
// Mastodon accounts and the scan never reached them.
func TestScanDoesNotListUsers(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	feeder := newScanFeeder(t, "alice")
	feeder.followers["alice"] = withFediverseFollower(t)
	o := NewOutboundFederation(ctx, feeder, testGateway(t))
	o.scan()
	o.scan()

	if feeder.listings != 0 {
		t.Fatalf("user listings = %d, want the users read from the member nodes' owners only", feeder.listings)
	}
	if !o.federating("alice") {
		t.Fatal("the owner must still be federated")
	}
}

// An owner whose node is offline is simply not named; that is not an unfollow.
func TestScanKeepsFederatingAnOfflineOwner(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	feeder := newScanFeeder(t, "alice")
	feeder.followers["alice"] = withFediverseFollower(t)
	o := NewOutboundFederation(ctx, feeder, testGateway(t))
	o.scan()

	feeder.setOwners("carol")
	for range emptyScansToStop + 1 {
		o.scan()
	}
	if !o.federating("alice") {
		t.Fatal("an owner missing from the scan must keep federating")
	}

	feeder.setOwners()
	o.scan()
	if !o.federating("alice") {
		t.Fatal("a scan that reached no member node must change nothing")
	}
}

func TestScanSurvivesBadResponses(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	t.Run("a requester that cannot name owners scans nobody", func(t *testing.T) {
		o := NewOutboundFederation(ctx, errRequester{err: context.DeadlineExceeded}, testGateway(t))
		o.scan() // must not panic
		if o.federating("alice") {
			t.Fatal("nothing should have started")
		}
	})

	t.Run("an unreadable follower list leaves the owner untouched", func(t *testing.T) {
		feeder := newScanFeeder(t, "alice", "carol")
		feeder.followers["alice"] = withFediverseFollower(t)
		feeder.followers["carol"] = withFediverseFollower(t)
		o := NewOutboundFederation(ctx, feeder, testGateway(t))
		o.scan()

		feeder.failing["alice"] = true
		feeder.followers["carol"] = []byte("not json")
		for range emptyScansToStop + 1 {
			o.scan()
		}
		if !o.federating("alice") || !o.federating("carol") {
			t.Fatal("a failed follower read must never stop federation")
		}
	})

	t.Run("a node error envelope leaves the owner untouched", func(t *testing.T) {
		feeder := newScanFeeder(t, "alice")
		feeder.followers["alice"] = withFediverseFollower(t)
		o := NewOutboundFederation(ctx, feeder, testGateway(t))
		o.scan()

		feeder.followers["alice"] = []byte(`{"code":5001,"message":"middleware: too many requests for this route"}`)
		for range emptyScansToStop + 1 {
			o.scan()
		}
		if !o.federating("alice") {
			t.Fatal("a rate-limited read is not an unfollow")
		}
	})
}

// RunScanner must scan immediately (so federation resumes on startup) and return
// when the app context is cancelled.
func TestRunScannerScansThenStops(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	feeder := newScanFeeder(t, "alice")
	feeder.followers["alice"] = withFediverseFollower(t)
	o := NewOutboundFederation(ctx, feeder, testGateway(t))

	done := make(chan struct{})
	go func() { defer close(done); o.RunScanner() }()

	waitFor(t, "the first scan to federate alice", func() bool { return o.federating("alice") })
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("runScanner did not return after its context was cancelled")
	}
}

func TestOutboundStartStopIsIdempotent(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	g := testGateway(t)
	fr := &fakeTweetsRequester{}
	o := NewOutboundFederation(ctx, fr, g)

	if o.federating("alice") {
		t.Fatal("nothing federates before start")
	}
	o.Start("")
	if o.federating("") {
		t.Fatal("an empty user must be ignored")
	}

	o.Start("alice")
	o.Start("alice") // repeated follows must not spawn duplicate pollers
	if !o.federating("alice") {
		t.Fatal("alice should be federating")
	}

	o.stop("alice")
	if o.federating("alice") {
		t.Fatal("alice should have stopped")
	}
	o.stop("alice") // stopping twice is a no-op
}
