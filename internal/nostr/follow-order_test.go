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
	"testing"
	"time"

	"fiatjaf.com/nostr"

	"github.com/Warp-net/bridge-gateway/internal/nostr/nostrtest"
	"github.com/Warp-net/bridge-gateway/internal/warp"
)

func signedList(t *testing.T, k nostrtest.Key, at int64, pks ...string) nostr.Event {
	t.Helper()
	tags := make([][]string, 0, len(pks))
	for _, pk := range pks {
		tags = append(tags, []string{"p", pk})
	}
	return k.Sign(t, kindFollowList, "", at, tags...)
}

func (in *nostrInbound) appliedAt(pk string) int64 {
	in.mu.Lock()
	defer in.mu.Unlock()
	return in.applied[pk]
}

// A relay may still hold an author's older follow list after the author
// replaced it elsewhere. Such a list must not turn into a follow or an
// unfollow the newest list does not make.
func TestNostrInboundIgnoresAStaleFollow(t *testing.T) {
	nodes := &inboundNodes{}
	in, fx := newTestInbound(t, nodes, aliceULID)
	alice := fx.pk(t, aliceULID)
	fan := nostrtest.NewKey()
	now := time.Now().Unix()
	newest := signedList(t, fan, now, "197b0f883697921f002500bfc952b21251eabf6f4b79e39e0d23180ca4a5a707")
	fx.relay.Add(newest)

	in.onEvent(fromLibEvent(signedList(t, fan, now-2*86400, alice)))
	if calls := nodes.take(); len(calls) != 0 {
		t.Fatalf("a stale list is delivered: %+v", calls)
	}
	if _, followers := in.keys(); len(followers) != 0 {
		t.Fatalf("followers watched = %v", followers)
	}
	if got := in.appliedAt(fan.PK); got != now {
		t.Fatalf("applied list of %d, want the newest of %d", got, now)
	}

	in.onEvent(fromLibEvent(newest))
	in.onEvent(fromLibEvent(signedList(t, fan, now-86400, alice)))
	if calls := nodes.take(); len(calls) != 0 {
		t.Fatalf("calls = %+v after the newest list", calls)
	}
}

func TestNostrInboundIgnoresAStaleUnfollow(t *testing.T) {
	fan := nostrtest.NewKey()
	nodes := &inboundNodes{followers: map[string][]string{aliceULID: {Handle(fan.PK)}}}
	in, fx := newTestInbound(t, nodes, aliceULID)
	alice := fx.pk(t, aliceULID)
	now := time.Now().Unix()
	fx.relay.Add(signedList(t, fan, now, alice))

	in.onEvent(fromLibEvent(signedList(t, fan, now-3600)))
	if calls := nodes.take(); len(calls) != 0 {
		t.Fatalf("a stale list unfollows: %+v", calls)
	}
	if _, followers := in.keys(); len(followers) != 1 || followers[0] != fan.PK {
		t.Fatalf("followers watched = %v, want the fan kept", followers)
	}
}

func TestNostrInboundAppliesTheNewestListInstead(t *testing.T) {
	fan := nostrtest.NewKey()
	nodes := &inboundNodes{followers: map[string][]string{aliceULID: {Handle(fan.PK)}}}
	in, fx := newTestInbound(t, nodes, aliceULID, bobULID)
	alice, bob := fx.pk(t, aliceULID), fx.pk(t, bobULID)
	now := time.Now().Unix()
	fx.relay.Add(signedList(t, fan, now, bob))

	in.onEvent(fromLibEvent(signedList(t, fan, now-60, alice, bob)))
	calls := nodes.take()
	if len(calls) != 2 {
		t.Fatalf("calls = %+v, want bob followed and alice unfollowed by the newest list", calls)
	}
	for _, c := range calls {
		want := map[string]string{bobULID: warp.RoutePostFollow, aliceULID: warp.RoutePostUnfollow}[c.ev.FollowingId]
		if c.route != want {
			t.Fatalf("%s got %s, want %s", c.ev.FollowingId, c.route, want)
		}
	}
}

func TestNostrInboundDeliversTheNewestListItself(t *testing.T) {
	nodes := &inboundNodes{}
	in, fx := newTestInbound(t, nodes, aliceULID)
	fan := nostrtest.NewKey()
	list := signedList(t, fan, time.Now().Unix(), fx.pk(t, aliceULID))
	fx.relay.Add(list)

	in.onEvent(fromLibEvent(list))
	if calls := nodes.take(); len(calls) != 1 || calls[0].route != warp.RoutePostFollow || calls[0].ev.FollowerId != Handle(fan.PK) {
		t.Fatalf("calls = %+v, want the follow delivered", calls)
	}
}

// The case seen live: one relay keeps the author's old list naming a Warpnet
// user, another has the newest without them. The subscription over both
// brings only the old one, as only it tags the user.
func TestNostrInboundRunSkipsAListReplacedOnAnotherRelay(t *testing.T) {
	nodes := &inboundNodes{}
	in, fx := newTestInbound(t, nodes, aliceULID)
	alice := fx.pk(t, aliceULID)
	other := nostrtest.NewRelay(t)
	fx.pub.bridge.defaults = append(fx.pub.bridge.defaults, other.URL())

	now := time.Now().Unix()
	bot, fan := nostrtest.NewKey(), nostrtest.NewKey()
	fx.relay.Add(signedList(t, bot, now-2*86400, alice), signedList(t, fan, now-60, alice))
	other.Add(signedList(t, bot, now, fx.other.PK))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go in.Run(ctx)

	deadline := time.Now().Add(10 * time.Second)
	var calls []followCall
	for {
		calls = append(calls, nodes.take()...)
		if in.appliedAt(bot.PK) == now && len(calls) > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("bot's applied list %d, want %d; calls = %+v", in.appliedAt(bot.PK), now, calls)
		}
		time.Sleep(10 * time.Millisecond)
	}
	calls = append(calls, nodes.take()...)
	if len(calls) != 1 || calls[0].route != warp.RoutePostFollow || calls[0].ev.FollowerId != Handle(fan.PK) {
		t.Fatalf("calls = %+v, want only the fan's follow", calls)
	}
}
