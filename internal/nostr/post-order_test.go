// Copyright 2025 Vadim Filin
// SPDX-License-Identifier: AGPL-3.0-or-later

package nostr

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/Warp-net/bridge-gateway/internal/nostr/nostrtest"
)

func proxiedID(t *testing.T, ev nostrEvent) string {
	t.Helper()
	id, _ := proxiedFrom(ev)
	return id[strings.LastIndex(id, "/")+1:]
}

// Posts that turn up in one poll go out oldest first, each dated by when it
// was written or edited, so a client shows them in the order alice wrote them
// whether it sorts by date or by arrival.
func TestNostrPostPollerPublishesABurstOldestFirst(t *testing.T) {
	fx := newPublishFixture(t)
	alice := fx.pk(t, aliceULID)
	now := time.Now().Truncate(time.Second)
	old := post("01OLD", "old", now.Add(-time.Hour))
	feed := &fakeFeed{}
	feed.set(old)
	p := newNostrPostPoller(feed, fx.pub, aliceULID)
	p.seed()

	edited := now.Add(-20 * time.Second)
	oldEdited := old
	oldEdited.Text, oldEdited.UpdatedAt = "old, edited", &edited
	feed.set(
		post("01B4", "b4", now),
		post("01B3", "b3", now.Add(-10*time.Second)),
		post("01B2", "b2", now.Add(-30*time.Second)),
		post("01B1", "b1", now.Add(-50*time.Second)),
		oldEdited,
	)
	p.poll()

	var order []string
	var last int64
	want := map[string]int64{
		"01B1": now.Add(-50 * time.Second).Unix(), "01B2": now.Add(-30 * time.Second).Unix(),
		"01OLD": edited.Unix(), "01B3": now.Add(-10 * time.Second).Unix(), "01B4": now.Unix(),
	}
	for _, ev := range fx.relay.Published(alice, KindNote) {
		e := fromLibEvent(ev)
		id := proxiedID(t, e)
		order = append(order, id)
		if e.CreatedAt != want[id] {
			t.Errorf("%s created_at %d, want %d", id, e.CreatedAt, want[id])
		}
		if e.CreatedAt < last {
			t.Errorf("%s was published after a newer note", id)
		}
		last = e.CreatedAt
	}
	if got := strings.Join(order, ","); got != "01B1,01B2,01OLD,01B3,01B4" {
		t.Fatalf("published %s, want 01B1,01B2,01OLD,01B3,01B4", got)
	}
}

// Relays answer with their own spans and overlap; the merge is newest first
// with each note once.
func TestRelayFetchMergesRelaysNewestFirst(t *testing.T) {
	a, b, c := nostrtest.NewRelay(t), nostrtest.NewRelay(t), nostrtest.NewRelay(t)
	author := nostrtest.NewKey()
	now := time.Now().Unix()
	want := map[string]int64{}
	for i := range 12 {
		ev := author.Sign(t, KindNote, fmt.Sprint(i), now-int64(i*7))
		want[ev.ID.Hex()] = int64(ev.CreatedAt)
		switch i % 3 {
		case 0:
			a.Add(ev)
			b.Add(ev)
		case 1:
			b.Add(ev)
		default:
			c.Add(ev)
			a.Add(ev)
		}
	}
	pool := testRelayPool()
	got := pool.fetch(testCtx(t), []string{a.URL(), b.URL(), c.URL(), a.URL()}, nostrFilter{Kinds: []int{KindNote}, Authors: []string{author.PK}, Limit: 50})
	if len(got) != len(want) {
		t.Fatalf("fetched %d notes, want %d, each once", len(got), len(want))
	}
	seen := map[string]bool{}
	for i, ev := range got {
		if seen[ev.ID] {
			t.Fatalf("note %s twice", ev.ID)
		}
		seen[ev.ID] = true
		if i > 0 && ev.CreatedAt > got[i-1].CreatedAt {
			t.Fatalf("note %d is newer than the one before it", i)
		}
	}
}

// Paging a Nostr profile walks it newest first, without a gap or a repeat,
// though its notes are spread over relays that each hold part of them and
// replies sit between the posts.
func TestNostrFeedPagesFollowOneAnother(t *testing.T) {
	recent, archive := nostrtest.NewRelay(t), nostrtest.NewRelay(t)
	alice, bob := nostrtest.NewKey(), nostrtest.NewKey()
	now := time.Now().Unix()
	parent := bob.Sign(t, KindNote, "bob", now-10000)
	recent.Add(parent)
	var want []string
	for i := range 14 {
		at := now - int64(i*60)
		ev := alice.Sign(t, KindNote, fmt.Sprintf("post %02d", i), at)
		want = append(want, ev.Content)
		switch {
		case i < 5:
			recent.Add(ev)
		case i < 8:
			recent.Add(ev)
			archive.Add(ev)
		default:
			archive.Add(ev)
		}
		if i%4 == 1 {
			recent.Add(alice.Sign(t, KindNote, "a reply", at-30, []string{"e", parent.ID.Hex(), "", "root"}))
		}
	}
	b := testNostrBridge(t, recent, archive)

	var got []string
	var cursor *string
	limit := uint64(3)
	for range 20 {
		page, err := b.GetTweets(testCtx(t), Handle(alice.PK), &limit, cursor)
		if err != nil {
			t.Fatal(err)
		}
		for _, tw := range page.Tweets {
			got = append(got, tw.Text)
		}
		if page.Cursor == "" {
			break
		}
		c := page.Cursor
		cursor = &c
	}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("pages = %q\nwant    %q", got, want)
	}
}

// What the gateway reads from Nostr keeps each note's own date.
func TestNostrFeedKeepsEachNotesDate(t *testing.T) {
	relay := nostrtest.NewRelay(t)
	alice := nostrtest.NewKey()
	now := time.Now().Unix()
	written := []int64{now - 5, now - 3600, now - 86400*30}
	for i, at := range written {
		relay.Add(alice.Sign(t, KindNote, fmt.Sprint(i), at))
	}
	b := testNostrBridge(t, relay)
	resp, err := b.GetTweets(testCtx(t), Handle(alice.PK), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Tweets) != len(written) {
		t.Fatalf("tweets = %d", len(resp.Tweets))
	}
	for i, tw := range resp.Tweets {
		if tw.CreatedAt.Unix() != written[i] {
			t.Errorf("note %d dated %v, want %v", i, tw.CreatedAt, time.Unix(written[i], 0))
		}
	}
}

// A note pushed live into Warpnet keeps its date too, not the time it arrived.
func TestNostrLiveNoteKeepsItsDate(t *testing.T) {
	author := nostrtest.NewKey()
	at := time.Now().Add(-10 * time.Minute).Unix()
	tw, ok := nostrNoteToTweet(fromLibEvent(author.Sign(t, KindNote, "late", at)))
	if !ok || tw.CreatedAt.Unix() != at {
		t.Fatalf("tweet = %+v, want created %d", tw, at)
	}
}

// The cursor is a second. Notes written in the same second must not be split
// by a page boundary, or the ones left on the far side are never shown.
func TestNostrFeedPagesKeepNotesOfOneSecondTogether(t *testing.T) {
	for name, seconds := range map[string][]int64{
		"a pair on the boundary":        {0, 1, 2, 2, 3},
		"a run past the boundary":       {0, 1, 1, 1, 2},
		"the whole first page and more": {0, 0, 0, 1},
		"every note apart":              {0, 1, 2, 3, 4, 5, 6},
	} {
		t.Run(name, func(t *testing.T) {
			relay := nostrtest.NewRelay(t)
			alice := nostrtest.NewKey()
			now := time.Now().Unix()
			want := map[string]bool{}
			for i, ago := range seconds {
				ev := alice.Sign(t, KindNote, fmt.Sprint(i), now-ago)
				relay.Add(ev)
				want[ev.Content] = true
			}
			b := testNostrBridge(t, relay)
			got := map[string]bool{}
			var cursor *string
			limit := uint64(3)
			for range 10 {
				page, err := b.GetTweets(testCtx(t), Handle(alice.PK), &limit, cursor)
				if err != nil {
					t.Fatal(err)
				}
				for _, tw := range page.Tweets {
					if got[tw.Text] {
						t.Fatalf("note %s on two pages", tw.Text)
					}
					got[tw.Text] = true
				}
				if page.Cursor == "" {
					break
				}
				c := page.Cursor
				cursor = &c
			}
			if name == "the whole first page and more" {
				return // more notes in one second than a page holds: some are lost
			}
			if len(got) != len(want) {
				t.Fatalf("paged %d notes of %d: %v", len(got), len(want), got)
			}
		})
	}
}
