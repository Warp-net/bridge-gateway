// Copyright 2025 Vadim Filin
// SPDX-License-Identifier: AGPL-3.0-or-later

package node

import (
	"context"
	"encoding/base64"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Warp-net/bridge-gateway/internal/fediverse"
	"github.com/Warp-net/bridge-gateway/internal/warp"
	"github.com/Warp-net/warpnet/json"
	"github.com/libp2p/go-libp2p/core/peer"
)

// TestOutboundScanReachesTheOwnerWithoutListingUsers is the self-loop
// regression over libp2p: a member node whose owner has a Fediverse follower
// gets federated, and the gateway never sends it a /public/get/users listing.
// Each listing made the node pull the gateway's who-to-follow into its own user
// store, until its owner sat past every page the scan read.
func TestOutboundScanReachesTheOwnerWithoutListingUsers(t *testing.T) {
	var listings, tweetReads atomic.Int32
	follower := warp.APFollowerPrefix + base64.RawURLEncoding.EncodeToString([]byte("https://m.example/users/bob"))

	member := newTestNode(t, "member-"+t.Name())
	member.Serve(aliceULID, map[string]HandlerFunc{
		warp.RouteGetUsers: func(context.Context, []byte) (any, error) {
			listings.Add(1)
			return warp.UsersResponse{}, nil
		},
		warp.RouteGetFollowers: func(_ context.Context, buf []byte) (any, error) {
			var ev warp.GetFollowersEvent
			if err := json.Unmarshal(buf, &ev); err != nil {
				return nil, err
			}
			if ev.UserId != aliceULID {
				return warp.FollowersResponse{}, nil
			}
			return warp.FollowersResponse{Followers: []string{follower}}, nil
		},
		warp.RouteGetFollowings: func(context.Context, []byte) (any, error) {
			return warp.FollowingsResponse{}, nil
		},
		warp.RouteGetTweets: func(_ context.Context, buf []byte) (any, error) {
			var ev warp.GetAllTweetsEvent
			if err := json.Unmarshal(buf, &ev); err != nil {
				return nil, err
			}
			if ev.UserId == aliceULID {
				tweetReads.Add(1)
			}
			return warp.TweetsResponse{}, nil
		},
	})

	n := newTestNode(t, "gateway-"+t.Name())
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	connectCtx, connectCancel := context.WithTimeout(ctx, 10*time.Second)
	defer connectCancel()
	if err := n.host.Connect(connectCtx, peer.AddrInfo{ID: member.host.ID(), Addrs: member.host.Addrs()}); err != nil {
		t.Fatalf("connect: %v", err)
	}

	g := newTestGateway(t, fediverse.Config{Requester: n})
	go fediverse.NewOutboundFederation(ctx, n, g).RunScanner()

	deadline := time.Now().Add(20 * time.Second)
	for tweetReads.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the member's owner was never federated: no tweet poll reached their node")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if got := listings.Load(); got != 0 {
		t.Fatalf("user listings = %d, want none: a listing feeds the self-loop", got)
	}
}
