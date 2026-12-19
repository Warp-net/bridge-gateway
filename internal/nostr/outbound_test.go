/*

 Warpnet - Decentralized Social Network
 Copyright (C) 2025 Vadim Filin, https://github.com/Warp-net,
 <github.com.mecdy@passmail.net>

 This program is free software: you can redistribute it and/or modify
 it under the terms of the GNU Affero General Public License as published by
 the Free Software Foundation, either version 3 of the License, or
 (at your option) any later version.

 This program is distributed in the hope that it will be useful,
 but WITHOUT ANY WARRANTY; without even the implied warranty of
 MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 GNU Affero General Public License for more details.

 You should have received a copy of the GNU Affero General Public License
 along with this program.  If not, see <https://www.gnu.org/licenses/>.

WarpNet is provided “as is” without warranty of any kind, either expressed or implied.
Use at your own risk. The maintainers shall not be liable for any damages or data loss
resulting from the use or misuse of this software.
*/

// Copyright 2025 Vadim Filin
// SPDX-License-Identifier: AGPL-3.0-or-later

package nostr

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Warp-net/bridge-gateway/internal/nostr/nostrtest"
	"github.com/Warp-net/bridge-gateway/internal/warp"
)

// fakeFeed serves a user's timeline page, swappable between polls, and names
// the member nodes' owners.
type fakeFeed struct {
	mu        sync.Mutex
	page      []warp.Tweet
	owners    []string
	broadcast int
	down      bool
}

func (f *fakeFeed) set(ts ...warp.Tweet) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.page = ts
}

func (f *fakeFeed) Request(string, any) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.broadcast++
	return json.Marshal(warp.UsersResponse{})
}

func (f *fakeFeed) MemberOwners() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.owners
}

func (f *fakeFeed) setOwners(owners ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.owners = owners
}

func (f *fakeFeed) setDown(down bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.down = down
}

func (f *fakeFeed) RequestUser(userID, _ string, _ any) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.down {
		return nil, errors.New("node is offline")
	}
	return json.Marshal(warp.TweetsResponse{UserId: userID, Tweets: f.page})
}

func post(id, text string, at time.Time) warp.Tweet {
	return warp.Tweet{Id: id, RootId: id, UserId: aliceULID, Text: text, CreatedAt: at}
}

func TestVanishedOnlyWithinTheCurrentPage(t *testing.T) {
	now := time.Now()
	old, mid, newest := post("old", "", now.Add(-3*time.Hour)), post("mid", "", now.Add(-2*time.Hour)), post("new", "", now.Add(-time.Hour))
	if got := vanished([]warp.Tweet{newest, mid, old}, []warp.Tweet{newest, old}); len(got) != 1 || got[0].Id != "mid" {
		t.Fatalf("vanished = %v, want the deleted middle post", got)
	}
	if got := vanished([]warp.Tweet{mid, old}, []warp.Tweet{newest, mid}); len(got) != 0 {
		t.Fatalf("vanished = %v, a post that scrolled out of the page is not deleted", got)
	}
}

func TestNostrPostPollerPublishesPostsEditsAndDeletes(t *testing.T) {
	fx := newPublishFixture(t)
	alice := fx.pk(t, aliceULID)
	site := "https://alice.example"
	fx.home.users[aliceULID] = warp.User{Id: aliceULID, Username: "Alice", Bio: "hi", AvatarKey: "avatar-key", Website: &site}
	feed := &fakeFeed{}
	now := time.Now()
	existing := post("01EXISTING", "already there", now.Add(-time.Hour))
	feed.set(existing)
	p := newNostrPostPoller(feed, fx.pub, aliceULID)

	p.seed()
	if notes := fx.relay.Published(alice, KindNote); len(notes) != 0 {
		t.Fatal("existing posts are not replayed")
	}
	profiles := fx.relay.Published(alice, KindProfile)
	if len(profiles) != 1 || !tagged(profiles[0], "proxy", "https://gw.example/users/"+aliceULID, "web") {
		t.Fatalf("kind 0 = %v", profiles)
	}
	var prof map[string]string
	_ = json.Unmarshal([]byte(profiles[0].Content), &prof)
	if prof["name"] != "Alice" || prof["about"] != "hi" || prof["website"] != site ||
		prof["nip05"] != strings.ToLower(aliceULID)+"@gw.example" || !strings.HasPrefix(prof["picture"], "https://gw.example/media/") {
		t.Fatalf("profile = %v", prof)
	}
	if len(fx.relay.Published(alice, kindRelayList)) != 1 {
		t.Fatal("the relay list goes out with the profile")
	}

	fresh := post("01FRESH", "new post", now)
	fresh.ImageKeys = []string{"img-key"}
	reply := post("01REPLY", "a reply", now)
	parent := "01EXISTING"
	reply.ParentId = &parent
	paid := post("01PAID", "paid", now)
	paid.Price = &pricedT
	feed.set(paid, reply, fresh, existing)
	p.poll()
	notes := fx.relay.Published(alice, KindNote)
	if len(notes) != 1 || !strings.HasPrefix(notes[0].Content, "new post\nhttps://gw.example/media/") ||
		!tagged(notes[0], "proxy", "https://gw.example/users/"+aliceULID+"/statuses/01FRESH", "web") {
		t.Fatalf("notes = %v, want only the new top-level post", notes)
	}

	edited := fresh
	at := now.Add(time.Minute)
	edited.UpdatedAt = &at
	edited.Text = "new post, edited"
	feed.set(paid, reply, edited, existing)
	p.poll()
	if notes = fx.relay.Published(alice, KindNote); len(notes) != 2 || !strings.HasPrefix(notes[1].Content, "new post, edited") {
		t.Fatalf("an edit must go out as a new note: %v", notes)
	}
	p.poll()
	if len(fx.relay.Published(alice, KindNote)) != 2 {
		t.Fatal("an unchanged post is published once")
	}

	feed.set(existing)
	p.poll()
	del := fx.relay.Published(alice, kindDelete)
	if len(del) != 1 || !tagged(del[0], "e", notes[0].ID.Hex()) || !tagged(del[0], "e", notes[1].ID.Hex()) {
		t.Fatalf("delete = %v, want every version of the vanished post", del)
	}

	feed.set()
	p.poll()
	if len(fx.relay.Published(alice, kindDelete)) != 1 {
		t.Fatal("a failed read must not delete everything")
	}
}

func TestNostrOutboundStartsConsentingUsersOnce(t *testing.T) {
	fx := newPublishFixture(t)
	feed := &fakeFeed{owners: []string{aliceULID, carolULID}}
	o := newOutbound(testCtx(t), feed, fx.pub)
	for range 2 {
		if !o.scan() {
			t.Fatal("a scan that read owners must report the network reachable")
		}
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if len(o.started) != 1 || !o.started[aliceULID] {
		t.Fatalf("started = %v, want only the consenting user", o.started)
	}
	if feed.broadcast != 0 {
		t.Fatalf("broadcasts = %d, want the users read from the member nodes' owners only", feed.broadcast)
	}
}

// startedUser reports whether the outbound has a poller for a user.
type startedUser struct {
	o  *nostrOutbound
	id string
}

func (s startedUser) ok() bool {
	s.o.mu.Lock()
	defer s.o.mu.Unlock()
	return s.o.started[s.id]
}

func TestNostrOutboundRetriesAnUnreachableNetworkSoon(t *testing.T) {
	fx := newPublishFixture(t)
	feed := &fakeFeed{}
	o := newOutbound(testCtx(t), feed, fx.pub)
	o.retry = 10 * time.Millisecond
	go o.RunScanner()

	time.Sleep(30 * time.Millisecond)
	feed.setOwners(aliceULID)
	nostrtest.WaitFor(t, "a scan soon after the network answers", startedUser{o, aliceULID}.ok)
}

func TestNostrJSON(t *testing.T) {
	fx := newPublishFixture(t)
	srv := httptest.NewServer(newNIP05Handler(publisherList{fx.pub}.all))
	defer srv.Close()

	code, body := nostrJSONName(t, srv.URL, strings.ToLower(aliceULID))
	if code != http.StatusOK || body[strings.ToLower(aliceULID)] != fx.pk(t, aliceULID) {
		t.Fatalf("alice = %d %v", code, body)
	}
	for _, name := range []string{strings.ToLower(carolULID), "not-a-ulid", ""} {
		if code, _ := nostrJSONName(t, srv.URL, name); code != http.StatusNotFound {
			t.Errorf("%q = %d, want 404", name, code)
		}
	}
}

func nostrJSONName(t *testing.T, base, name string) (int, map[string]string) {
	t.Helper()
	resp, err := http.Get(base + "/.well-known/nostr.json?name=" + name)
	if err != nil {
		t.Fatal(err)
	}
	var body struct {
		Names map[string]string `json:"names"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&body)
	_ = resp.Body.Close()
	return resp.StatusCode, body.Names
}

// publisherList serves a fixed set of publishers to the NIP-05 handler.
type publisherList []*Publisher

func (l publisherList) all() []*Publisher { return l }

// history is n of alice's posts an hour apart, newest first.
func history(n int) []warp.Tweet {
	start := time.Now().Add(-time.Duration(n+1) * time.Hour)
	out := make([]warp.Tweet, n)
	for i := range n {
		out[n-1-i] = post(fmt.Sprintf("01OLD%02d", i), fmt.Sprintf("old %d", i), start.Add(time.Duration(i)*time.Hour))
	}
	return out
}

// Deleting the newest post moved a months-old one into the page; published
// as new, it sat at the top of the user's Nostr feed.
func TestNostrPostPollerSkipsAPostThatScrolledIntoThePage(t *testing.T) {
	fx := newPublishFixture(t)
	alice := fx.pk(t, aliceULID)
	posts := history(21)
	feed := &fakeFeed{}
	feed.set(posts[:20]...)
	p := newNostrPostPoller(feed, fx.pub, aliceULID)
	p.seed()

	feed.set(posts[1:21]...) // the newest deleted, the 21st moves in
	p.poll()
	if notes := fx.relay.Published(alice, KindNote); len(notes) != 0 {
		t.Fatalf("notes = %v, an old post published as new", notes)
	}

	fresh := post("01FRESH", "fresh", time.Now())
	feed.set(append([]warp.Tweet{fresh}, posts[1:20]...)...)
	p.poll()
	if notes := fx.relay.Published(alice, KindNote); len(notes) != 1 || notes[0].Content != "fresh" {
		t.Fatalf("notes = %v, want the fresh post", notes)
	}
}

// When the startup read fails the feed is unseen; the first good read must
// seed it, not publish the whole page.
func TestNostrPostPollerSeedsOnTheFirstGoodReadAfterAFailedStart(t *testing.T) {
	fx := newPublishFixture(t)
	alice := fx.pk(t, aliceULID)
	feed := &fakeFeed{}
	feed.set(history(20)...)
	feed.setDown(true)
	p := newNostrPostPoller(feed, fx.pub, aliceULID)
	p.seed()
	p.poll()
	if len(fx.relay.Published(alice, KindProfile)) != 1 {
		t.Fatal("the profile goes out though the feed is unread")
	}

	feed.setDown(false)
	p.poll()
	if notes := fx.relay.Published(alice, KindNote); len(notes) != 0 {
		t.Fatalf("notes = %d, history replayed", len(notes))
	}
	feed.set(append([]warp.Tweet{post("01FRESH", "fresh", time.Now())}, history(20)...)...)
	p.poll()
	if notes := fx.relay.Published(alice, KindNote); len(notes) != 1 || notes[0].Content != "fresh" {
		t.Fatalf("notes = %v, want the fresh post alone", notes)
	}
}

// A note is dated by its post, so clients order it among the user's posts by
// when it was written rather than when the gateway noticed it.
func TestNostrNoteIsDatedByItsPost(t *testing.T) {
	fx := newPublishFixture(t)
	alice := fx.pk(t, aliceULID)
	written := time.Now().Add(-90 * time.Minute).Truncate(time.Second)
	fx.pub.PublishPost(aliceULID, post("01DATED", "dated", written))
	notes := fx.relay.Published(alice, KindNote)
	if len(notes) != 1 || int64(notes[0].CreatedAt) != written.Unix() {
		t.Fatalf("notes = %v, want created_at %d", notes, written.Unix())
	}
}

func TestPostTime(t *testing.T) {
	now := time.Now()
	written, edited, ahead := now.Add(-2*time.Hour), now.Add(-time.Hour), now.Add(time.Hour)
	at := func(created time.Time, updated *time.Time) int64 {
		return postTime(warp.Tweet{CreatedAt: created, UpdatedAt: updated})
	}
	near := func(got int64) bool { return got >= now.Unix()-1 && got <= time.Now().Unix()+1 }
	if got := at(written, nil); got != written.Unix() {
		t.Fatalf("written: %d", got)
	}
	if got := at(written, &edited); got != edited.Unix() {
		t.Fatalf("edited: %d, want the edit time", got)
	}
	if got := at(written, &written); got != written.Unix() {
		t.Fatalf("an unedited UpdatedAt: %d", got)
	}
	if got := at(ahead, nil); !near(got) {
		t.Fatalf("a node clock ahead: %d, want now", got)
	}
	if got := at(written, &ahead); !near(got) {
		t.Fatalf("an edit ahead: %d, want now", got)
	}
	if got := at(time.Time{}, nil); !near(got) {
		t.Fatalf("no time: %d, want now", got)
	}
}
