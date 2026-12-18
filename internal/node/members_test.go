// Copyright 2025 Vadim Filin
// SPDX-License-Identifier: AGPL-3.0-or-later

package node

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Warp-net/bridge-gateway/internal/warp"
	"github.com/libp2p/go-libp2p/core/peer"
)

const (
	aliceULID = "01M3J6Y3V6YX180AP0PMZ6B3D4"
	carolULID = "01M4BG32BRBD7B7JWMXD076Q4A"
)

// infoAnswers stubs the node info each member peer streams back and records
// every route the node sent.
type infoAnswers struct {
	mu     sync.Mutex
	bodies map[peer.ID]string
	errs   map[peer.ID]error
	asked  []peer.ID
	routes []string
}

func (a *infoAnswers) stream(_ context.Context, p peer.ID, route string, _ any) ([]byte, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.asked = append(a.asked, p)
	a.routes = append(a.routes, route)
	if err, ok := a.errs[p]; ok {
		return nil, err
	}
	body, ok := a.bodies[p]
	if !ok {
		return nil, errors.New("no such member")
	}
	return []byte(body), nil
}

func ownerInfo(owner string) string {
	return fmt.Sprintf(`{"type":"member","owner_id":%q,"node_id":"x"}`, owner)
}

func newOwnersNode(t *testing.T, a *infoAnswers, members ...peer.ID) *Node {
	t.Helper()
	n := newTestNode(t, "owners-"+t.Name())
	n.stream = a.stream
	for i := len(members) - 1; i >= 0; i-- {
		n.remember(members[i])
	}
	return n
}

func TestMemberOwnersNamesTheNativeOwners(t *testing.T) {
	a := &infoAnswers{bodies: map[peer.ID]string{
		"alice-node": ownerInfo(aliceULID),
		"carol-node": ownerInfo(carolULID),
	}}
	n := newOwnersNode(t, a, "carol-node", "alice-node")

	got := n.MemberOwners()
	if !slices.Equal(got, []string{aliceULID, carolULID}) {
		t.Fatalf("owners = %v, want both native owners, sorted", got)
	}
	for _, route := range a.routes {
		if route != warp.RouteGetInfo {
			t.Fatalf("route = %s, want only the node info asked", route)
		}
	}
}

func TestMemberOwnersPinsEachOwnersNode(t *testing.T) {
	a := &infoAnswers{bodies: map[peer.ID]string{"alice-node": ownerInfo(aliceULID)}}
	n := newOwnersNode(t, a, "alice-node")
	n.MemberOwners()

	if p, ok := n.owners.Get(aliceULID); !ok || p != "alice-node" {
		t.Fatalf("owner node = %v, %v; want the node that named its owner", p, ok)
	}
	asked := len(a.asked)
	if p, ok := n.ownerNode(aliceULID); !ok || p != "alice-node" {
		t.Fatalf("ownerNode = %v, %v", p, ok)
	}
	if len(a.asked) != asked {
		t.Fatal("a pinned owner must resolve without asking the network")
	}
}

func TestMemberOwnersSkipsWhatIsNotANativeOwner(t *testing.T) {
	a := &infoAnswers{
		bodies: map[peer.ID]string{
			"alice-node":   ownerInfo(aliceULID),
			"gateway":      ownerInfo(warp.DefaultOwnerHandle),
			"ap-node":      ownerInfo(warp.APFollowerPrefix + "aHR0cHM6Ly9tLmV4YW1wbGU"),
			"no-owner":     `{"type":"member","owner_id":""}`,
			"relay":        ownerInfo("bootstrap"),
			"moderator":    ownerInfo("None"),
			"too-long":     ownerInfo(aliceULID + "0"),
			"rate-limited": `{"code":5001,"message":"middleware: too many requests for this route"}`,
			"broken":       `not json`,
			"wrong-shape":  `["owner_id"]`,
		},
		errs: map[peer.ID]error{"offline": errors.New("failed to dial: no addresses")},
	}
	n := newOwnersNode(t, a, "gateway", "ap-node", "no-owner", "relay", "moderator", "too-long", "rate-limited", "broken", "wrong-shape", "offline", "alice-node")

	if got := n.MemberOwners(); !slices.Equal(got, []string{aliceULID}) {
		t.Fatalf("owners = %v, want only the native owner", got)
	}
	if _, ok := n.owners.Get(warp.DefaultOwnerHandle); ok {
		t.Fatal("another gateway's owner must not be pinned")
	}
}

func TestMemberOwnersListsAnOwnerOnce(t *testing.T) {
	a := &infoAnswers{bodies: map[peer.ID]string{
		"alice-laptop": ownerInfo(aliceULID),
		"alice-phone":  ownerInfo(aliceULID),
	}}
	n := newOwnersNode(t, a, "alice-laptop", "alice-phone")

	if got := n.MemberOwners(); !slices.Equal(got, []string{aliceULID}) {
		t.Fatalf("owners = %v, want the owner once", got)
	}
	if p, _ := n.owners.Get(aliceULID); p != "alice-laptop" && p != "alice-phone" {
		t.Fatalf("owner node = %v, want one of the nodes that named her", p)
	}
}

func TestMemberOwnersNeverAsksARelayOrItself(t *testing.T) {
	a := &infoAnswers{bodies: map[peer.ID]string{
		"relay":      ownerInfo(carolULID),
		"alice-node": ownerInfo(aliceULID),
	}}
	n := newOwnersNode(t, a, "relay", "alice-node")
	n.relays["relay"] = struct{}{}
	n.remember(n.host.ID())

	if got := n.MemberOwners(); !slices.Equal(got, []string{aliceULID}) {
		t.Fatalf("owners = %v", got)
	}
	for _, p := range a.asked {
		if p == "relay" || p == n.host.ID() {
			t.Fatalf("asked %s; relays serve discovery only and the node is no member of itself", p)
		}
	}
}

func TestMemberOwnersWithNoMembersIsEmpty(t *testing.T) {
	n := newOwnersNode(t, &infoAnswers{})
	if got := n.MemberOwners(); len(got) != 0 {
		t.Fatalf("owners = %v, want none", got)
	}
}

func TestMemberOwnersBoundsTheInflightInfoRequests(t *testing.T) {
	var inflight, peak atomic.Int32
	members := make([]peer.ID, 0, 3*maxInfoInflight)
	for i := range 3 * maxInfoInflight {
		members = append(members, peer.ID(fmt.Sprintf("node-%02d", i)))
	}
	n := newOwnersNode(t, &infoAnswers{}, members...)
	n.stream = func(_ context.Context, p peer.ID, _ string, _ any) ([]byte, error) {
		now := inflight.Add(1)
		defer inflight.Add(-1)
		for {
			old := peak.Load()
			if now <= old || peak.CompareAndSwap(old, now) {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
		return []byte(ownerInfo("01M4BG32BRBD7B7JWMXD0760" + string(p)[5:])), nil
	}

	got := n.MemberOwners()
	if len(got) != len(members) {
		t.Fatalf("owners = %d, want every member's", len(got))
	}
	if p := peak.Load(); p > maxInfoInflight || p < 2 {
		t.Fatalf("peak in-flight = %d, want parallel but at most %d", p, maxInfoInflight)
	}
}

// A slow member must not hold the others' answers past its own timeout.
func TestMemberOwnersReturnsDespiteAHangingMember(t *testing.T) {
	a := &infoAnswers{bodies: map[peer.ID]string{"alice-node": ownerInfo(aliceULID)}}
	n := newOwnersNode(t, a, "hanging", "alice-node")
	n.stream = func(ctx context.Context, p peer.ID, route string, payload any) ([]byte, error) {
		if p == "hanging" {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return a.stream(ctx, p, route, payload)
	}

	done := make(chan []string)
	go func() { done <- n.MemberOwners() }()
	select {
	case got := <-done:
		if !slices.Equal(got, []string{aliceULID}) {
			t.Fatalf("owners = %v", got)
		}
	case <-time.After(perPeerTimeout + 5*time.Second):
		t.Fatal("a hanging member must be cut off by its own timeout")
	}
}

// End to end over libp2p: a NATed member that only called in is connected but
// was never remembered or seen in the DHT, and must still be asked.
func TestMemberOwnersAsksConnectedMembersOverLibp2p(t *testing.T) {
	member := newTestNode(t, "member-"+t.Name())
	member.Serve(aliceULID, nil)
	gateway := newTestNode(t, "other-gateway-"+t.Name())
	gateway.Serve(warp.DefaultOwnerHandle, nil)
	n := newTestNode(t, "scanner-"+t.Name())

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, peerNode := range []*Node{member, gateway} {
		if err := n.host.Connect(ctx, peer.AddrInfo{ID: peerNode.host.ID(), Addrs: peerNode.host.Addrs()}); err != nil {
			t.Fatalf("connect: %v", err)
		}
	}

	if got := n.MemberOwners(); !slices.Equal(got, []string{aliceULID}) {
		t.Fatalf("owners = %v, want the member's owner and not the other gateway's", got)
	}
	if p, ok := n.owners.Get(aliceULID); !ok || p != member.host.ID() {
		t.Fatalf("owner node = %v, %v; want the member", p, ok)
	}
}

func TestNodeIsAnOwnerLister(t *testing.T) {
	var req warp.Requester = newTestNode(t, "lister-"+t.Name())
	if _, ok := req.(warp.OwnerLister); !ok {
		t.Fatal("a node must name its members' owners, or every scanner reads nobody")
	}
}
