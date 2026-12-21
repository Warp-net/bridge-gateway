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
	"context"
	"encoding/json"
	"strings"
	"sync"
	"time"

	"github.com/Warp-net/bridge-gateway/internal/warp"
)

// nostrInbound delivers Nostr follows, replies and reposts of consenting
// Warpnet users to their nodes, as the fediverse inbox does for Mastodon: a
// kind 3 list naming a user's key is a follow, the author's next list without
// it an unfollow, a kind 1 whose parent is the user's published tweet a reply,
// and a kind 6 or 16 of that tweet a retweet. The followers already stored on a node are read back when its user is
// added, so the gateway keeps no state of its own.

const (
	nostrInboundMaxKeys     = 1000
	nostrInboundRefresh     = 30 * time.Minute
	nostrInboundKeyRetry    = 5 * time.Second
	nostrInboundPageSize    = uint64(100)
	nostrInboundMaxPages    = 100
	nostrInboundStoredLists = 1 // asks relays for stored lists too, not only new ones
)

type nostrInbound struct {
	req warp.Requester
	pub *Publisher

	mu        sync.Mutex
	owners    map[string]string              // Warpnet user's key -> user id
	ownerKeys map[string]string              // user id -> key
	followers map[string]map[string]struct{} // follower key -> followed user ids
	applied   map[string]int64               // follower key -> created_at of the list applied
	changed   chan struct{}

	resubscribeDelay time.Duration
	keyRetry         time.Duration
}

func newInbound(req warp.Requester, pub *Publisher) *nostrInbound {
	return &nostrInbound{
		req:              req,
		pub:              pub,
		owners:           map[string]string{},
		ownerKeys:        map[string]string{},
		followers:        map[string]map[string]struct{}{},
		applied:          map[string]int64{},
		changed:          make(chan struct{}, 1),
		resubscribeDelay: nostrResubscribeDelay,
		keyRetry:         nostrInboundKeyRetry,
	}
}

// watch adds owner as soon as their node has sent its bridge key: a gateway
// that has just started knows no keys yet.
func (in *nostrInbound) watch(ctx context.Context, owner string) {
	for !in.add(owner) {
		select {
		case <-ctx.Done():
			return
		case <-time.After(in.keyRetry):
		}
	}
}

// add watches a consenting user's key and loads their Nostr followers from
// their node. It reports false while the key is unknown.
func (in *nostrInbound) add(owner string) bool {
	pk, ok := in.pub.keys.pubKey(in.pub.network, owner)
	if !ok {
		return false
	}
	stored := in.storedFollowers(owner)
	in.mu.Lock()
	in.owners[pk], in.ownerKeys[owner] = owner, pk
	for _, fpk := range stored {
		in.addFollower(fpk, owner)
	}
	in.mu.Unlock()
	in.notify()
	return true
}

func (in *nostrInbound) storedFollowers(owner string) []string {
	limit := nostrInboundPageSize
	var cursor string
	var out []string
	for range nostrInboundMaxPages {
		ev := warp.GetFollowersEvent{UserId: owner, Limit: &limit}
		if cursor != "" {
			ev.Cursor = &cursor
		}
		bt, err := in.req.RequestUser(owner, warp.RouteGetFollowers, ev)
		if err != nil || warp.NodeResponseError(bt) != nil {
			return out
		}
		var resp warp.FollowersResponse
		if json.Unmarshal(bt, &resp) != nil {
			return out
		}
		for _, id := range resp.Followers {
			if pk, ok := nostrPubKey(id); ok {
				out = append(out, pk)
			}
		}
		if len(resp.Followers) == 0 || resp.Cursor == "" || resp.Cursor == cursor {
			return out
		}
		cursor = resp.Cursor
	}
	return out
}

// addFollower reports whether fpk is a new follower key.
func (in *nostrInbound) addFollower(fpk, owner string) bool {
	fs := in.followers[fpk]
	if fs == nil {
		fs = map[string]struct{}{}
		in.followers[fpk] = fs
	}
	fs[owner] = struct{}{}
	return len(fs) == 1
}

// removeFollower reports whether fpk follows no watched user any more.
func (in *nostrInbound) removeFollower(fpk, owner string) bool {
	delete(in.followers[fpk], owner)
	if len(in.followers[fpk]) == 0 {
		delete(in.followers, fpk)
		return true
	}
	return false
}

func (in *nostrInbound) notify() {
	select {
	case in.changed <- struct{}{}:
	default:
	}
}

func (in *nostrInbound) keys() (owners, followers []string) {
	in.mu.Lock()
	defer in.mu.Unlock()
	for pk := range in.owners {
		if len(owners) == nostrInboundMaxKeys {
			break
		}
		owners = append(owners, pk)
	}
	for pk := range in.followers {
		if len(followers) == nostrInboundMaxKeys {
			break
		}
		followers = append(followers, pk)
	}
	return owners, followers
}

// Run keeps four subscriptions on the default relays: lists naming a watched
// user, which bring follows, the known followers' lists, which bring
// unfollows, and new notes and reposts tagging a watched user, which bring
// replies and retweets. All are re-opened whenever either set changes.
func (in *nostrInbound) Run(ctx context.Context) {
	for {
		owners, followers := in.keys()
		subCtx, cancel := context.WithCancel(ctx)
		relays := in.pub.bridge.defaults
		if len(owners) > 0 {
			go in.pub.bridge.relays.subscribe(subCtx, relays, nostrFilter{
				Kinds: []int{kindFollowList}, Tags: map[string][]string{"p": owners}, Since: nostrInboundStoredLists,
			}, in.onEvent)
			go in.pub.bridge.relays.subscribe(subCtx, relays, nostrFilter{
				Kinds: []int{KindNote}, Tags: map[string][]string{"p": owners},
			}, in.onReply)
			go in.pub.bridge.relays.subscribe(subCtx, relays, nostrFilter{
				Kinds: []int{kindRepost, kindGenericRepost}, Tags: map[string][]string{"p": owners},
			}, in.onRepost)
		}
		if len(followers) > 0 {
			go in.pub.bridge.relays.subscribe(subCtx, relays, nostrFilter{
				Kinds: []int{kindFollowList}, Authors: followers, Since: nostrInboundStoredLists,
			}, in.onEvent)
		}
		select {
		case <-ctx.Done():
			cancel()
			return
		case <-in.changed:
			select {
			case <-ctx.Done():
			case <-time.After(in.resubscribeDelay):
			}
		case <-time.After(nostrInboundRefresh):
		}
		cancel()
	}
}

// onEvent applies an author's newest follow list to the watched users. The
// same list arriving again is applied again: it reaches users added since and
// retries a failed delivery, while a list already in effect changes nothing.
// A list that changes something is first checked against the author's newest
// one on the relays, since a relay may still hold an older version.
func (in *nostrInbound) onEvent(ev nostrEvent) {
	if ev.Kind != kindFollowList {
		return
	}
	if _, own := in.pub.keys.owner(ev.PubKey); own {
		return // a Warpnet user's own list; their follows are native
	}
	tagged := map[string]bool{}
	for _, tag := range ev.Tags {
		if len(tag) >= 2 && tag[0] == "p" {
			tagged[tag[1]] = true
		}
	}
	in.mu.Lock()
	if ev.CreatedAt < in.applied[ev.PubKey] {
		in.mu.Unlock()
		return
	}
	in.applied[ev.PubKey] = ev.CreatedAt
	var follows, unfollows []string
	for pk := range tagged {
		if owner, ok := in.owners[pk]; ok {
			if _, had := in.followers[ev.PubKey][owner]; !had {
				follows = append(follows, owner)
			}
		}
	}
	for owner := range in.followers[ev.PubKey] {
		if !tagged[in.ownerKeys[owner]] {
			unfollows = append(unfollows, owner)
		}
	}
	in.mu.Unlock()
	if len(follows)+len(unfollows) > 0 {
		if in.bridgedAuthor(ev.PubKey) {
			return
		}
		if newer, ok := in.newerList(ev); ok {
			in.onEvent(newer)
			return
		}
	}

	keysChanged := false
	for _, owner := range follows {
		if !in.pub.consents(owner) {
			continue
		}
		if !in.deliver(owner, ev.PubKey, false) {
			continue
		}
		in.mu.Lock()
		keysChanged = in.addFollower(ev.PubKey, owner) || keysChanged
		in.mu.Unlock()
	}
	for _, owner := range unfollows {
		if !in.deliver(owner, ev.PubKey, true) {
			continue
		}
		in.mu.Lock()
		keysChanged = in.removeFollower(ev.PubKey, owner) || keysChanged
		in.mu.Unlock()
	}
	if keysChanged {
		in.notify() // the followers' subscription must cover the new key set
	}
}

// bridgedAuthor reports a list author whose profile the bridge refuses to show:
// the key of a Warpnet user this gateway published, one not used since the
// gateway started, or a Mostr copy. Its list mirrors follows made elsewhere,
// and the node, unable to look its author up, would refuse each of them.
func (in *nostrInbound) bridgedAuthor(pk string) bool {
	ctx, cancel := context.WithTimeout(context.Background(), nostrPublishTimeout)
	defer cancel()
	p, ok := in.pub.bridge.profile(ctx, pk)
	return ok && droppedNostrEvent(p, in.pub.bridge.selfHost)
}

// newerList is the author's newest follow list on the relays when it is newer
// than ev.
func (in *nostrInbound) newerList(ev nostrEvent) (nostrEvent, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), nostrPublishTimeout)
	defer cancel()
	b := in.pub.bridge
	evs := b.relays.fetch(ctx, b.authorRelays(ctx, ev.PubKey), nostrFilter{Kinds: []int{kindFollowList}, Authors: []string{ev.PubKey}, Limit: 1})
	if len(evs) == 0 || evs[0].PubKey != ev.PubKey || evs[0].Kind != kindFollowList || evs[0].CreatedAt <= ev.CreatedAt {
		return nostrEvent{}, false
	}
	return evs[0], true
}

func (in *nostrInbound) deliver(owner, follower string, undo bool) bool {
	route := warp.RoutePostFollow
	if undo {
		route = warp.RoutePostUnfollow
	}
	bt, err := in.req.RequestUser(owner, route, warp.NewFollowEvent{FollowerId: Handle(follower), FollowingId: owner})
	if err == nil {
		err = warp.NodeResponseError(bt)
	}
	if err != nil {
		warp.NetLog(in.pub.network).Warnf("nostr: delivering %s of %s by %s: %v", route, owner, follower, err)
		return false
	}
	warp.NetLog(in.pub.network).Infof("nostr: delivered %s of %s by %s", route, owner, follower)
	return true
}

// onReply delivers a reply to a watched user's published tweet. Deeper
// replies in the thread tag the user too but answer someone else, so they
// stay on Nostr.
func (in *nostrInbound) onReply(ev nostrEvent) {
	if _, own := in.pub.keys.owner(ev.PubKey); own {
		return
	}
	root, parent := threadRefs(ev)
	if parent == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), nostrPublishTimeout)
	defer cancel()
	owner, tweetID, ok := in.warpnetTweet(ctx, parent)
	if !ok || !in.pub.consents(owner) {
		return
	}
	t, ok := nostrNoteToTweet(ev)
	if !ok {
		return
	}
	t.ParentId, t.ParentUserId, t.RootId = &tweetID, &owner, tweetID
	if root != parent {
		t.RootId = root
		if _, rootTweet, ok := in.warpnetTweet(ctx, root); ok {
			t.RootId = rootTweet
		}
	}
	ts := []warp.Tweet{t}
	in.pub.bridge.names(ctx, ts)
	bt, err := in.req.RequestUser(owner, warp.RoutePostReply, ts[0])
	if err == nil {
		err = warp.NodeResponseError(bt)
	}
	if err != nil {
		warp.NetLog(in.pub.network).Warnf("nostr: delivering reply %s to %s: %v", ev.ID, owner, err)
		return
	}
	warp.NetLog(in.pub.network).Infof("nostr: delivered reply %s to %s", ev.ID, owner)
}

// onRepost delivers a repost of a watched user's published tweet as a retweet,
// the way the fediverse inbox turns a Mastodon Announce into one.
func (in *nostrInbound) onRepost(ev nostrEvent) {
	if _, own := in.pub.keys.owner(ev.PubKey); own {
		return
	}
	target, _ := repostTarget(ev)
	if target == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), nostrPublishTimeout)
	defer cancel()
	owner, tweetID, ok := in.warpnetTweet(ctx, target)
	if !ok || !in.pub.consents(owner) {
		return
	}
	by := Handle(ev.PubKey)
	bt, err := in.req.RequestUser(owner, warp.RoutePostRetweet, warp.Tweet{
		Id:          tweetID,
		RootId:      tweetID,
		UserId:      owner,
		RetweetedBy: &by,
		CreatedAt:   time.Now(),
	})
	if err == nil {
		err = warp.NodeResponseError(bt)
	}
	if err != nil {
		warp.NetLog(in.pub.network).Warnf("nostr: delivering repost %s to %s: %v", ev.ID, owner, err)
		return
	}
	warp.NetLog(in.pub.network).Infof("nostr: delivered repost %s to %s", ev.ID, owner)
}

// warpnetTweet names the tweet behind a watched user's note: the gateway
// published it with the tweet's status url as its proxy tag.
func (in *nostrInbound) warpnetTweet(ctx context.Context, id string) (owner, tweetID string, ok bool) {
	note, ok := in.pub.target(ctx, id)
	if !ok {
		return "", "", false
	}
	in.mu.Lock()
	owner, ok = in.owners[note.PubKey]
	in.mu.Unlock()
	proxy, protocol := proxiedFrom(note)
	tweetID = proxy[strings.LastIndex(proxy, "/")+1:]
	if !ok || protocol != "web" || tweetID == "" || proxy != in.pub.statusURL(owner, tweetID) {
		return "", "", false
	}
	return owner, tweetID, true
}
