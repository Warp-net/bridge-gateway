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

package node

import (
	"context"
	"encoding/json"
	"slices"
	"sync"
	"time"

	"github.com/Warp-net/bridge-gateway/internal/warp"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/oklog/ulid/v2"
)

const (
	maxMemberCandidates = 64
	maxInfoInflight     = 8
	findPeerTimeout     = 15 * time.Second
	foundAddrsTTL       = time.Hour
)

// memberCandidates lists the members that answered before, then the DHT
// routing table; members that throttled the route go last.
func (n *Node) memberCandidates(route string) []peer.ID {
	seen := make(map[peer.ID]struct{})
	candidates := make([]peer.ID, 0, maxMemberCandidates)
	add := func(p peer.ID) {
		if p == "" || p == n.host.ID() {
			return
		}
		if _, isRelay := n.relays[p]; isRelay {
			return
		}
		if _, isSeen := seen[p]; isSeen {
			return
		}
		seen[p] = struct{}{}
		candidates = append(candidates, p)
	}

	n.mu.Lock()
	for _, p := range n.members {
		add(p)
	}
	n.mu.Unlock()

	if n.dht != nil {
		for _, p := range n.dht.RoutingTable().ListPeers() {
			add(p)
		}
	}
	if len(candidates) > maxMemberCandidates {
		candidates = candidates[:maxMemberCandidates]
	}

	ready := make([]peer.ID, 0, len(candidates))
	var cooling []peer.ID
	for _, p := range candidates {
		if n.isThrottled(route, p) {
			cooling = append(cooling, p)
			continue
		}
		ready = append(ready, p)
	}
	return append(ready, cooling...)
}

// remember puts a member that answered first in line for the next request.
func (n *Node) remember(p peer.ID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	members := make([]peer.ID, 0, len(n.members)+1)
	members = append(members, p)
	for _, q := range n.members {
		if q != p {
			members = append(members, q)
		}
	}
	if len(members) > maxMemberCandidates {
		members = members[:maxMemberCandidates]
	}
	n.members = members
}

func (n *Node) markThrottled(route string, p peer.ID) {
	n.throttled.Add(route+"|"+p.String(), struct{}{})
}

func (n *Node) isThrottled(route string, p peer.ID) bool {
	return n.throttled.Contains(route + "|" + p.String())
}

func (n *Node) streamToMember(ctx context.Context, p peer.ID, route string, payload any) ([]byte, error) {
	if len(n.host.Peerstore().Addrs(p)) == 0 && n.dht != nil {
		findCtx, cancel := context.WithTimeout(ctx, findPeerTimeout)
		if pi, err := n.dht.FindPeer(findCtx, p); err == nil {
			n.host.Peerstore().AddAddrs(p, pi.Addrs, foundAddrsTTL)
		}
		cancel()
	}
	return sendStream(ctx, n.host, p, n.privKey, route, payload)
}

// MemberOwners asks every member node in reach who runs it. A Warpnet node is
// run by one user, so the owners are the network's native users that are
// online. Each answer also pins the owner's node for user-scoped routes.
func (n *Node) MemberOwners() []string {
	type answer struct {
		owner string
		peer  peer.ID
	}
	peers := n.ownerCandidates()
	answers := make(chan answer, len(peers))
	sem := make(chan struct{}, maxInfoInflight)
	var wg sync.WaitGroup
	for _, p := range peers {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer func() { <-sem; wg.Done() }()
			if owner, ok := n.memberOwner(p); ok {
				answers <- answer{owner: owner, peer: p}
			}
		}()
	}
	wg.Wait()
	close(answers)

	owners := make([]string, 0, len(peers))
	for a := range answers {
		if slices.Contains(owners, a.owner) {
			continue
		}
		n.owners.Add(a.owner, a.peer)
		owners = append(owners, a.owner)
	}
	slices.Sort(owners)
	return owners
}

// ownerCandidates adds the connected peers to the member candidates: a NATed
// member that calls the gateway is connected but not in the DHT routing table.
func (n *Node) ownerCandidates() []peer.ID {
	candidates := n.memberCandidates(warp.RouteGetInfo)
	for _, p := range n.host.Network().Peers() {
		if _, isRelay := n.relays[p]; isRelay || p == n.host.ID() || slices.Contains(candidates, p) {
			continue
		}
		candidates = append(candidates, p)
	}
	return candidates
}

// memberOwner reads p's owner from its node info. Only a ULID is a Warpnet
// user: relays answer "bootstrap", moderators "None", gateways a bridged handle.
func (n *Node) memberOwner(p peer.ID) (string, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), perPeerTimeout)
	defer cancel()
	bt, err := n.stream(ctx, p, warp.RouteGetInfo, struct{}{})
	if err != nil || warp.NodeResponseError(bt) != nil {
		return "", false
	}
	var info struct {
		OwnerId string `json:"owner_id"`
	}
	if json.Unmarshal(bt, &info) != nil || !isUserID(info.OwnerId) {
		return "", false
	}
	return info.OwnerId, true
}

func isUserID(id string) bool {
	_, err := ulid.ParseStrict(id)
	return err == nil
}
