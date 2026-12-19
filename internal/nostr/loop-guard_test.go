// Copyright 2025 Vadim Filin
// SPDX-License-Identifier: AGPL-3.0-or-later

package nostr

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/Warp-net/bridge-gateway/internal/nostr/nostrtest"
	"github.com/Warp-net/bridge-gateway/internal/warp"
)

// restarted is the same gateway after a restart on the same relays: the same
// node keys, but no key of a Warpnet user known yet.
func restarted(t *testing.T, fx *publishFixture) *Publisher {
	t.Helper()
	keys := testKeys(t)
	b := testNostrBridge(t, fx.relay)
	b.keys, b.links, b.home, b.network = keys, testLinks{}, fx.home, warp.DefaultNetwork
	pub := newPublisher(keys, b, fx.home, warp.DefaultNetwork, testLinks{})
	b.pub = pub
	return pub
}

// publishEverything has the gateway publish every kind of event it writes for
// alice: a post, an edit, a reply and a quote of a Nostr note, her profile
// and her follow list.
func publishEverything(t *testing.T, fx *publishFixture) {
	t.Helper()
	now := time.Now()
	noteID := fx.note.ID.Hex()
	fx.home.follows[aliceULID] = []string{bobULID, Handle(fx.other.PK)}
	fx.pub.PublishProfile(aliceULID, "")
	fx.pub.PublishPost(aliceULID, post("01POST", "a post", now.Add(-time.Minute)))
	edited := now
	fx.pub.PublishPost(aliceULID, warp.Tweet{Id: "01POST", RootId: "01POST", UserId: aliceULID, Text: "a post, edited", CreatedAt: now.Add(-time.Minute), UpdatedAt: &edited})
	fx.pub.Reply(warp.Tweet{Id: "01REPLY", UserId: aliceULID, ParentId: &noteID, RootId: noteID, Text: "a reply"})
	fx.pub.Quote(warp.Tweet{Id: "01QUOTE", UserId: aliceULID, QuotedTweetId: &noteID, Text: "a quote"})
	fx.pub.Follow(aliceULID, Handle(fx.other.PK), false)
}

// Every note and profile the gateway publishes for a Warpnet user carries a
// proxy tag naming the gateway, so reading it back from a relay drops it,
// with or without the user's key at hand.
func TestEverythingTheGatewayPublishesComesBackAsItsOwn(t *testing.T) {
	fx := newPublishFixture(t)
	publishEverything(t, fx)
	alice := fx.pk(t, aliceULID)

	notes := fx.relay.Published(alice, KindNote)
	if len(notes) != 4 {
		t.Fatalf("published %d notes, want a post, its edit, a reply and a quote", len(notes))
	}
	profiles := fx.relay.Published(alice, KindProfile)
	if len(profiles) != 1 {
		t.Fatalf("published %d profiles", len(profiles))
	}
	for _, ev := range append(notes, profiles...) {
		if !droppedNostrEvent(fromLibEvent(ev), "gw.example") {
			t.Errorf("kind %d %q comes back as a Nostr event", ev.Kind, ev.Content)
		}
		if !droppedNostrEvent(fromLibEvent(ev), "GW.EXAMPLE") {
			t.Errorf("kind %d %q: the host is matched case-sensitively", ev.Kind, ev.Content)
		}
		if droppedNostrEvent(fromLibEvent(ev), "other-gw.example") {
			t.Errorf("kind %d %q is dropped by another gateway too", ev.Kind, ev.Content)
		}
	}

	for name, b := range map[string]*Bridge{"running": fx.pub.bridge, "restarted": restarted(t, fx).bridge} {
		t.Run(name+": alice's npub is no Nostr feed", func(t *testing.T) {
			resp, err := b.GetTweets(testCtx(t), Handle(alice), nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			if len(resp.Tweets) != 0 {
				t.Fatalf("feed = %+v, alice's own posts came back as Nostr posts", resp.Tweets)
			}
		})
		t.Run(name+": alice's npub opens her Warpnet account", func(t *testing.T) {
			u, err := b.GetUser(testCtx(t), Handle(alice))
			if err != nil || u.Id != aliceULID || u.Network == warp.NostrNetwork {
				t.Fatalf("user = %+v, %v, want alice's native account", u, err)
			}
		})
	}
}

// After a restart the gateway reads the follow list it published for alice
// before. Taking it as a Nostr account's list would send bob's node a follow
// from a Nostr copy of alice, every time the list is read.
func TestRestartedGatewayIgnoresTheFollowListsItPublished(t *testing.T) {
	fx := newPublishFixture(t)
	publishEverything(t, fx)
	alice, bob := fx.pk(t, aliceULID), fx.pk(t, bobULID)
	lists := fx.relay.Published(alice, kindFollowList)
	if len(lists) != 1 || !tagged(lists[0], "p", bob) {
		t.Fatalf("lists = %v, want alice's list to name bob", lists)
	}

	nodes := &inboundNodes{}
	in := newInbound(nodes, restarted(t, fx))
	in.add(bobULID)
	in.onEvent(fromLibEvent(lists[0]))
	if calls := nodes.take(); len(calls) != 0 {
		t.Fatalf("calls = %+v, want none", calls)
	}
	if _, followers := in.keys(); len(followers) != 0 {
		t.Fatalf("followers watched = %v", followers)
	}

	t.Run("the same list from a Nostr account is a follow", func(t *testing.T) {
		fan := nostrtest.NewKey()
		ev := fan.Sign(t, kindFollowList, "", time.Now().Unix(), []string{"p", bob})
		in.onEvent(fromLibEvent(ev))
		if calls := nodes.take(); len(calls) != 1 || calls[0].ev.FollowerId != Handle(fan.PK) || calls[0].ev.FollowingId != bobULID {
			t.Fatalf("calls = %+v", calls)
		}
	})
}

type pushLog struct {
	mu     sync.Mutex
	tweets []warp.Tweet
}

func (l *pushLog) push(_ string, t warp.Tweet) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.tweets = append(l.tweets, t)
	return nil
}

func (l *pushLog) texts() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]string, 0, len(l.tweets))
	for _, t := range l.tweets {
		out = append(out, t.Text)
	}
	return out
}

// A Warpnet user who follows another Warpnet user's npub, or a Mostr copy of
// a Fediverse account, gets nothing from the live stream: those posts reach
// Warpnet natively, and pushing them would show each one twice. Alice's post
// goes the whole way, from her poller through the relay to the subscription.
func TestLiveNeverPushesBridgedPostsBack(t *testing.T) {
	fx := newPublishFixture(t)
	alice := fx.pk(t, aliceULID)
	carol, mostr := nostrtest.NewKey(), nostrtest.NewKey()
	pushed := &pushLog{}
	live := newLive(fx.pub.bridge, pushed.push)
	for _, pk := range []string{alice, carol.PK, mostr.PK} {
		live.SetFollow(bobULID, Handle(pk), false)
	}
	seen := post("01SEEN", "seen", time.Now().Add(-time.Hour))
	feed := &fakeFeed{}
	feed.set(seen)
	poller := newNostrPostPoller(feed, fx.pub, aliceULID)
	poller.seed()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go live.Run(ctx)
	nostrtest.WaitFor(t, "the live subscription", func() bool {
		return fx.relay.LiveFor(alice) && fx.relay.LiveFor(carol.PK) && fx.relay.LiveFor(mostr.PK)
	})

	now := time.Now().Unix()
	feed.set(post("01LIVE", "alice on warpnet", time.Now()), seen)
	poller.poll()
	if notes := fx.relay.Published(alice, KindNote); len(notes) != 1 {
		t.Fatalf("alice's post reached the relay %d times", len(notes))
	}
	fx.relay.Add(
		mostr.Sign(t, KindNote, "a mostr copy", now, []string{"proxy", "https://mastodon.social/users/m/statuses/1", "activitypub"}),
		carol.Sign(t, KindNote, "carol on nostr", now),
	)
	nostrtest.WaitFor(t, "carol's note", func() bool { return len(pushed.texts()) > 0 })
	time.Sleep(100 * time.Millisecond)
	if got := pushed.texts(); len(got) != 1 || got[0] != "carol on nostr" {
		t.Fatalf("pushed %q, want carol's note alone", got)
	}
}
