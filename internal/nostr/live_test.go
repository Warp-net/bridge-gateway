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
	"testing"

	"github.com/Warp-net/bridge-gateway/internal/nostr/nostrtest"
	"github.com/Warp-net/bridge-gateway/internal/warp"
)

// nostrScanRequester names the member nodes' owners and serves per-user
// followings for the scan; it lists no users, so a scan that pages them reads
// nobody.
type nostrScanRequester struct {
	owners     []string
	followings map[string][]string
}

func (s nostrScanRequester) MemberOwners() []string { return s.owners }

func (s nostrScanRequester) Request(string, any) ([]byte, error) {
	return nil, errors.New("the scan must not broadcast")
}

func (s nostrScanRequester) RequestUser(userID, route string, _ any) ([]byte, error) {
	return json.Marshal(warp.FollowingsResponse{FollowerId: userID, Followings: s.followings[userID]})
}

func TestNostrLiveScanRebuildsFollows(t *testing.T) {
	alice, bob := nostrtest.NewKey(), nostrtest.NewKey()
	live := newLive(testNostrBridge(t), nil)
	live.scan(nostrScanRequester{
		owners: []string{"01NATIVE", "01EMPTY"},
		followings: map[string][]string{
			"01NATIVE": {Handle(alice.PK), "bob@mastodon.social", "01WARP"},
			"01EMPTY":  {},
		},
	})
	if f := live.FollowersOf(alice.PK); len(f) != 1 || f[0] != "01NATIVE" {
		t.Fatalf("followers of alice = %v", f)
	}
	live.SetFollow("01NATIVE", Handle(bob.PK), false)
	live.scan(nostrScanRequester{
		owners:     []string{"01NATIVE"},
		followings: map[string][]string{"01NATIVE": {Handle(bob.PK)}},
	})
	if len(live.FollowersOf(alice.PK)) != 0 || len(live.FollowersOf(bob.PK)) != 1 {
		t.Fatal("a scan must replace what it read for a user")
	}

	t.Run("an offline user keeps the follows read before", func(t *testing.T) {
		live.scan(nostrScanRequester{})
		if len(live.FollowersOf(bob.PK)) != 1 {
			t.Fatal("a user missing from one scan must not lose their follows")
		}
	})
}
