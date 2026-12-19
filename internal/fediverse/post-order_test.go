// Copyright 2025 Vadim Filin
// SPDX-License-Identifier: AGPL-3.0-or-later

package fediverse

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/Warp-net/bridge-gateway/internal/fediverse/fediversetest"
	"github.com/Warp-net/bridge-gateway/internal/warp"
)

// A follower's server orders a profile by arrival. Posts that turn up in one
// poll (written within a minute, or while the node was out of reach) must go
// out oldest first, or the newest would end up below the older ones.
func TestTweetPollerPublishesABurstOldestFirst(t *testing.T) {
	now := time.Now()
	burst := []warp.Tweet{
		alicePost("b3", now.Add(-10*time.Second)),
		alicePost("b1", now.Add(-50*time.Second)),
		alicePost("b4", now),
		alicePost("b2", now.Add(-30*time.Second)),
	}
	for name, page := range map[string][]warp.Tweet{
		"newest first, as a node pages": {burst[2], burst[0], burst[3], burst[1]},
		"any order":                     burst,
	} {
		t.Run(name, func(t *testing.T) {
			feed := &ownerFeed{posts: feedOf(5), pageSize: 20}
			p, published := recordingPoller(feed)
			p.seed()
			feed.mu.Lock()
			feed.posts = append(append([]warp.Tweet{}, page...), feed.posts...)
			feed.mu.Unlock()
			p.poll(context.Background())
			if got := strings.Join(*published, ","); got != "b1,b2,b3,b4" {
				t.Fatalf("published %s, want b1,b2,b3,b4", got)
			}
		})
	}
}

// The whole Warpnet -> Fediverse path: what a follower's inbox receives, in
// order, as alice writes and deletes posts.
func TestFollowerReceivesPostsInTheOrderTheyWereWritten(t *testing.T) {
	g := testGateway(t)
	f := attachFake(fediversetest.NewInstance(t), g)
	if err := g.Followers.Add("alice", f.Actor("bob", nil)); err != nil {
		t.Fatal(err)
	}
	feed := &ownerFeed{posts: feedOf(25), pageSize: 20}
	p := newTweetPoller(feed, "alice", g.publishNote)
	if !p.seed() {
		t.Fatal("seed failed")
	}
	now := time.Now().Truncate(time.Second)
	written := map[string]time.Time{}
	write := func(id string, at time.Time) {
		written[id] = at
		feed.post(alicePost(id, at))
	}

	write("n1", now.Add(-3*time.Minute))
	write("n2", now.Add(-2*time.Minute))
	write("n3", now.Add(-time.Minute))
	p.poll(context.Background())
	write("n4", now)
	p.poll(context.Background())
	p.poll(context.Background())
	feed.remove("n4")
	feed.remove("n3")
	p.poll(context.Background())
	write("n5", now.Add(time.Second))
	p.poll(context.Background())

	var ids []string
	var last time.Time
	for _, d := range f.Delivered() {
		if d.Doc["type"] != TypeCreate {
			t.Fatalf("delivered a %v", d.Doc["type"])
		}
		n, _ := d.Doc["object"].(map[string]any)
		id := strings.TrimPrefix(fmt.Sprint(n["id"]), g.ActorID("alice")+PathStatuses)
		ids = append(ids, id)
		published, err := time.Parse(time.RFC3339, fmt.Sprint(n["published"]))
		if err != nil || !published.Equal(written[id]) {
			t.Fatalf("%s published %v, want the time it was written, %v", id, n["published"], written[id])
		}
		if published.Before(last) {
			t.Fatalf("%s arrived after a newer post", id)
		}
		last = published
	}
	if got := strings.Join(ids, ","); got != "n1,n2,n3,n4,n5" {
		t.Fatalf("bob received %s, want n1,n2,n3,n4,n5", got)
	}
}

// A post the node hands over late, dated between two seen ones, carries its
// own date; it is not restamped as new.
func TestLatePostKeepsItsWrittenTime(t *testing.T) {
	g := testGateway(t)
	f := attachFake(fediversetest.NewInstance(t), g)
	if err := g.Followers.Add("alice", f.Actor("bob", nil)); err != nil {
		t.Fatal(err)
	}
	feed := &ownerFeed{posts: feedOf(5), pageSize: 20}
	p := newTweetPoller(feed, "alice", g.publishNote)
	p.seed()
	at := feed.posts[2].CreatedAt.Add(time.Minute).Truncate(time.Second)
	feed.mu.Lock()
	feed.posts = append(feed.posts[:2:2], append([]warp.Tweet{alicePost("late", at)}, feed.posts[2:]...)...)
	feed.mu.Unlock()
	p.poll(context.Background())

	got := f.Delivered()
	if len(got) != 1 {
		t.Fatalf("deliveries = %d", len(got))
	}
	n, _ := got[0].Doc["object"].(map[string]any)
	if n["published"] != at.UTC().Format(time.RFC3339) {
		t.Fatalf("published = %v, want %s", n["published"], at.UTC().Format(time.RFC3339))
	}
}

func restStatus(f *fediversetest.Instance, id, created string, extra map[string]any) map[string]any {
	s := map[string]any{
		"id": id, "uri": f.URL("/users/bob/statuses/" + id), "content": "<p>s" + id + "</p>",
		"created_at": created, "account": map[string]any{"acct": "bob"},
	}
	for k, v := range extra {
		s[k] = v
	}
	return s
}

// A Mastodon profile read into Warpnet keeps the instance's order and dates,
// and its pages follow one another without a gap or a repeat.
func TestBridgedProfileKeepsTheInstancesOrder(t *testing.T) {
	b, _, f := newBridgeFixture(t)
	handle := "bob@" + f.Host()
	f.ServeDoc("/api/v1/accounts/lookup", "application/json", map[string]any{"id": "42", "acct": "bob"})
	carol := map[string]any{"acct": "carol@other.example"}
	pages := map[string][]any{
		"": {
			restStatus(f, "109", "2026-12-18T10:00:00.000Z", nil),
			restStatus(f, "108", "2026-12-18T09:00:00.000Z", map[string]any{
				"reblog": map[string]any{
					"id": "7", "uri": "https://other.example/users/carol/statuses/7", "content": "<p>boosted</p>",
					"created_at": "2026-01-01T00:00:00.000Z", "account": carol,
				},
			}),
			restStatus(f, "107", "2026-12-18T08:00:00.000Z", map[string]any{"in_reply_to_id": "106"}),
			restStatus(f, "106", "2026-12-18T07:00:00.000Z", nil),
		},
		"106": {
			restStatus(f, "105", "2026-12-17T10:00:00.000Z", nil),
			restStatus(f, "104", "2026-12-17T09:00:00.000Z", nil),
		},
		"104": {},
	}
	f.On("/api/v1/accounts/42/statuses", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, "application/json", pages[r.URL.Query().Get("max_id")])
	})

	var all []string
	var created []time.Time
	var cursor *string
	for range 3 {
		resp, err := b.GetTweets(context.Background(), handle, cursor)
		if err != nil {
			t.Fatal(err)
		}
		for _, tw := range resp.Tweets {
			all = append(all, tw.Id[strings.LastIndex(tw.Id, "/")+1:])
			created = append(created, tw.CreatedAt)
		}
		if resp.Cursor == "" {
			break
		}
		c := resp.Cursor
		cursor = &c
	}
	if got := strings.Join(all, ","); got != "109,7,106,105,104" {
		t.Fatalf("profile = %s, want 109,7,106,105,104 (the self-reply stays in its thread)", got)
	}
	want := []string{"2026-12-18T10:00:00Z", "2026-01-01T00:00:00Z", "2026-12-18T07:00:00Z", "2026-12-17T10:00:00Z", "2026-12-17T09:00:00Z"}
	for i, at := range created {
		if at.UTC().Format(time.RFC3339) != want[i] {
			t.Errorf("%s created %v, want %s", all[i], at, want[i])
		}
	}
}

// Outbox items are rendered concurrently; a slow item must not move.
func TestBridgedOutboxKeepsItsOrderDespiteSlowItems(t *testing.T) {
	b, _, f := newBridgeFixture(t)
	f.Actor("carol", nil)
	const n = 12
	items := make([]any, 0, n)
	for i := range n {
		noteURL := f.URL(fmt.Sprintf("/notes/%02d", i))
		delay := time.Duration(n-i) * 3 * time.Millisecond
		f.On(fmt.Sprintf("/notes/%02d", i), func(w http.ResponseWriter, _ *http.Request) {
			time.Sleep(delay)
			writeJSON(w, ContentTypeAP, fediversetest.Note(noteURL, f.URL("/users/carol"), fmt.Sprintf("<p>%02d</p>", i)))
		})
		if i%3 == 0 {
			items = append(items, map[string]any{"type": TypeCreate, "object": fediversetest.Note(f.URL(fmt.Sprintf("/own/%02d", i)), f.URL("/users/bob"), fmt.Sprintf("<p>%02d</p>", i))})
			continue
		}
		items = append(items, map[string]any{"type": TypeAnnounce, "object": noteURL})
	}
	f.ServeDoc("/users/bob/outbox-page", ContentTypeAP, map[string]any{"type": "OrderedCollectionPage", "orderedItems": items})

	cursor := f.URL("/users/bob/outbox-page")
	resp, err := b.GetTweets(context.Background(), "bob@"+f.Host(), &cursor)
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Tweets) != n {
		t.Fatalf("tweets = %d, want %d", len(resp.Tweets), n)
	}
	for i, tw := range resp.Tweets {
		if tw.Text != fmt.Sprintf("%02d", i) {
			t.Fatalf("item %d is %q: the outbox order moved", i, tw.Text)
		}
	}
}

// A thread's replies keep the order the instance lists them in.
func TestBridgedThreadKeepsTheInstancesOrder(t *testing.T) {
	b, _, f := newBridgeFixture(t)
	root := f.URL("/users/bob/statuses/1")
	b.rememberRef(root, f.Host(), "1")
	var desc []any
	for i, at := range []string{"2026-12-18T10:00:00Z", "2026-12-18T10:05:00Z", "2026-12-18T10:01:00Z", "2026-12-18T11:00:00Z"} {
		id := fmt.Sprint(10 + i)
		desc = append(desc, restStatus(f, id, at, map[string]any{"in_reply_to_id": "1"}))
	}
	desc = append(desc[:2:2], append([]any{restStatus(f, "99", "2026-12-18T10:02:00Z", map[string]any{"in_reply_to_id": "10"})}, desc[2:]...)...)
	f.ServeDoc("/api/v1/statuses/1/context", "application/json", map[string]any{"ancestors": []any{}, "descendants": desc})

	resp, err := b.GetReplies(context.Background(), root)
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, tw := range resp.Tweets {
		u, _ := url.Parse(tw.Id)
		ids = append(ids, u.Path[strings.LastIndex(u.Path, "/")+1:])
	}
	if got := strings.Join(ids, ","); got != "10,11,12,13" {
		t.Fatalf("replies = %s, want the direct replies in the instance's order", got)
	}
}
