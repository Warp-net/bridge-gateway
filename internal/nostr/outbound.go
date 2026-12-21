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
	"cmp"
	"context"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/Warp-net/bridge-gateway/internal/warp"
	"github.com/hashicorp/golang-lru/v2/expirable"
)

// nostrOutbound publishes consenting Warpnet users' own posts to Nostr. A
// scan finds the consenting users of a network; each gets a poller that
// publishes new posts and edits as kind 1, vanished posts as kind 5, and the
// profile as kind 0 whenever it changes. Like tweetPoller it seeds what
// already exists, so no history is replayed and nothing is stored.

const (
	nostrOutboundScanInterval = 30 * time.Minute
	nostrPostPollInterval     = time.Minute
	nostrScanRetry            = time.Minute
	// nostrProfileEvery polls pass between profile checks.
	nostrProfileEvery = 30
	nostrSeenSize     = 8192
	nostrSeenTTL      = 24 * time.Hour
)

type nostrOutbound struct {
	ctx context.Context
	req warp.Requester
	pub *Publisher
	// inbound, when set, also watches every started user's Nostr followers.
	inbound *nostrInbound

	retry time.Duration

	mu      sync.Mutex
	started map[string]bool
}

func newOutbound(ctx context.Context, req warp.Requester, pub *Publisher) *nostrOutbound {
	return &nostrOutbound{ctx: ctx, req: req, pub: pub, retry: nostrScanRetry, started: map[string]bool{}}
}

func (o *nostrOutbound) RunScanner() {
	for {
		wait := nostrOutboundScanInterval
		if !o.scan() {
			wait = o.retry // the network is not reachable yet
		}
		select {
		case <-o.ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

// scan starts a poller for every consenting user; consent cannot be revoked,
// so a poller is never stopped (it skips while an account is locked).
// scan reports whether the network listed any user at all.
func (o *nostrOutbound) scan() bool {
	users := warp.NativeUsers(o.req)
	for _, user := range users {
		if o.pub.consents(user) {
			o.start(user)
		}
	}
	return len(users) > 0
}

func (o *nostrOutbound) start(owner string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.started[owner] {
		return
	}
	o.started[owner] = true
	warp.NetLog(o.pub.network).Infof("nostr: publishing %s", owner)
	go newNostrPostPoller(o.req, o.pub, owner).run(o.ctx)
	if o.inbound != nil {
		go o.inbound.watch(o.ctx, owner)
	}
}

type nostrPostPoller struct {
	req      warp.Requester
	pub      *Publisher
	owner    string
	interval time.Duration
	// seen holds tweet versions, id plus edit time, so an edit is new.
	seen    *expirable.LRU[string, struct{}]
	last    []warp.Tweet
	profile string
	polls   int
	// seeded is false until a read of the feed succeeds.
	seeded bool
}

func newNostrPostPoller(req warp.Requester, pub *Publisher, owner string) *nostrPostPoller {
	return &nostrPostPoller{
		req:      req,
		pub:      pub,
		owner:    owner,
		interval: nostrPostPollInterval,
		seen:     expirable.NewLRU[string, struct{}](nostrSeenSize, nil, nostrSeenTTL),
	}
}

func tweetVersion(t warp.Tweet) string {
	if t.UpdatedAt == nil {
		return t.Id
	}
	return t.Id + "|" + strconv.FormatInt(t.UpdatedAt.UnixNano(), 10)
}

func (p *nostrPostPoller) run(ctx context.Context) {
	p.seed()
	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p.poll()
		}
	}
}

// seed marks the feed as seen so a restart doesn't replay history. A failed
// read seeds nothing, and the next good one seeds instead of publishing.
func (p *nostrPostPoller) seed() {
	if cur, ok := warp.FetchTweets(p.req, p.owner); ok {
		p.last, p.seeded = cur, true
		for _, t := range cur {
			p.seen.Add(tweetVersion(t), struct{}{})
		}
	}
	p.profile = p.pub.PublishProfile(p.owner, p.profile)
}

func (p *nostrPostPoller) poll() {
	p.polls++
	if !p.pub.consents(p.owner) {
		return
	}
	if p.polls%nostrProfileEvery == 0 {
		p.profile = p.pub.PublishProfile(p.owner, p.profile)
	}
	if !p.seeded {
		p.seed()
		return
	}
	cur, ok := warp.FetchTweets(p.req, p.owner)
	if !ok || len(cur) == 0 {
		return // an empty page is more likely a blip than every post deleted
	}
	var fresh []warp.Tweet
	for _, t := range cur {
		v := tweetVersion(t)
		if p.seen.Contains(v) {
			p.seen.Add(v, struct{}{})
			continue
		}
		p.seen.Add(v, struct{}{})
		if !warp.ScrolledIn(p.last, t) {
			fresh = append(fresh, t)
		}
	}
	slices.SortStableFunc(fresh, func(a, b warp.Tweet) int { return cmp.Compare(postTime(a), postTime(b)) })
	for _, t := range fresh {
		p.pub.PublishPost(p.owner, t)
	}
	for _, t := range vanished(p.last, cur) {
		if nostrPublishablePost(t, p.owner) {
			p.pub.DeletePost(p.owner, t.Id)
		}
	}
	p.last = cur
}

// vanished lists the posts of prev missing from cur that cur's page still
// spans: anything older than cur's oldest post may just have scrolled out.
func vanished(prev, cur []warp.Tweet) []warp.Tweet {
	present := make(map[string]bool, len(cur))
	oldest := time.Time{}
	for _, t := range cur {
		present[t.Id] = true
		if oldest.IsZero() || t.CreatedAt.Before(oldest) {
			oldest = t.CreatedAt
		}
	}
	var out []warp.Tweet
	for _, t := range prev {
		if !present[t.Id] && t.CreatedAt.After(oldest) {
			out = append(out, t)
		}
	}
	return out
}
