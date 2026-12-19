// Copyright 2025 Vadim Filin
// SPDX-License-Identifier: AGPL-3.0-or-later

package fediverse

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Warp-net/bridge-gateway/internal/fediverse/fediversetest"
	"github.com/Warp-net/bridge-gateway/internal/warp"

	log "github.com/sirupsen/logrus"
)

// loopNode records every write the gateway hands to a Warpnet node.
type loopNode struct {
	mu     sync.Mutex
	routes []string
}

func (n *loopNode) Request(route string, payload any) ([]byte, error) {
	return n.RequestUser("", route, payload)
}

func (n *loopNode) RequestUser(_, route string, _ any) ([]byte, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.routes = append(n.routes, route)
	return []byte(`["accepted"]`), nil
}

func (n *loopNode) writes() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]string(nil), n.routes...)
}

// hostRecorder notes the host of every request that leaves the gateway.
type hostRecorder struct {
	next  http.RoundTripper
	mu    sync.Mutex
	hosts []string
}

func (h *hostRecorder) RoundTrip(r *http.Request) (*http.Response, error) {
	h.mu.Lock()
	h.hosts = append(h.hosts, r.URL.Hostname())
	h.mu.Unlock()
	return h.next.RoundTrip(r)
}

func (h *hostRecorder) reached(host string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, got := range h.hosts {
		if strings.EqualFold(got, host) {
			return true
		}
	}
	return false
}

func recordHosts(g *Gateway) *hostRecorder {
	next := g.client.Transport
	if next == nil {
		next = http.DefaultTransport
	}
	rec := &hostRecorder{next: next}
	c := *g.client
	c.Transport = rec
	g.client = &c
	return rec
}

// servedUnderAnyHost makes the gateway reach f whatever host a URL names, so
// a test can play an instance with a real name such as mostr.pub.
func servedUnderAnyHost(f *fediversetest.Instance, g *Gateway) {
	addr := f.Host()
	g.client = &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, addr)
		},
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true}, //nolint:gosec // the test's own peer
	}}
}

// actorAt serves an actor whose id is actorURL and whose key is the gateway's,
// so a request the test signs verifies against it.
func actorAt(f *fediversetest.Instance, g *Gateway, path, actorURL string) {
	f.ServeDoc(path, ContentTypeAP, map[string]any{
		"id": actorURL, "type": "Person", "inbox": actorURL + "/inbox",
		"publicKey": map[string]any{"id": actorURL + "#main-key", "owner": actorURL, "publicKeyPem": g.keyPubPEM},
	})
	f.Inbox(path + "/inbox")
}

func signedActivity(t *testing.T, g *Gateway, keyID string, doc map[string]any) *http.Request {
	t.Helper()
	body, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "https://gw.example"+pathInbox, bytes.NewReader(body))
	if err := signRequest(req, keyID, g.key, body); err != nil {
		t.Fatalf("sign: %v", err)
	}
	return req
}

// Every activity a peer sends about one of our statuses, as actor.
func activitiesAbout(g *Gateway, actor string) map[string]map[string]any {
	status := g.ActorID("alice") + PathStatuses + "t1"
	return map[string]map[string]any{
		"Like":     {"type": TypeLike, "actor": actor, "object": status},
		"Announce": {"type": TypeAnnounce, "actor": actor, "object": status},
		"reply": {"type": TypeCreate, "actor": actor, "object": map[string]any{
			"type": "Note", "id": actor + "/notes/1", "inReplyTo": status, "content": "<p>echo</p>",
		}},
		"quote": {"type": TypeCreate, "actor": actor, "object": map[string]any{
			"type": "Note", "id": actor + "/notes/2", "quoteUrl": status, "content": "<p>look</p>",
		}},
		"Follow":          {"type": TypeFollow, "actor": actor, "object": g.ActorID("alice")},
		"Undo Like":       {"type": TypeUndo, "actor": actor, "object": map[string]any{"type": TypeLike, "object": status}},
		"Undo Announce":   {"type": TypeUndo, "actor": actor, "object": map[string]any{"type": TypeAnnounce, "object": status}},
		"Undo Follow":     {"type": TypeUndo, "actor": actor, "object": map[string]any{"type": TypeFollow, "object": g.ActorID("alice")}},
		"Update of actor": {"type": "Update", "actor": actor, "object": map[string]any{"type": "Person", "id": actor}},
	}
}

// An activity that names one of the gateway's own actors is the gateway's own
// output coming back: a peer replaying it, or a forgery. Taking it would book a
// Warpnet user as a Fediverse account liking, boosting or answering themself.
func TestInboxRefusesActivitiesOfTheGatewaysOwnActors(t *testing.T) {
	for _, own := range []string{"https://gw.example/users/alice", "https://GW.example/users/bob"} {
		g := testGateway(t)
		for name, doc := range activitiesAbout(g, own) {
			t.Run(own+" "+name, func(t *testing.T) {
				g := testGateway(t)
				node := &loopNode{}
				g.Requester = node
				rec := recordHosts(g)

				w := httptest.NewRecorder()
				g.handleInbox(w, signedActivity(t, g, own+"#main-key", doc), "")
				if w.Code != http.StatusUnauthorized {
					t.Fatalf("status = %d, want the gateway's own actor refused", w.Code)
				}
				if rec.reached("gw.example") {
					t.Fatal("the gateway fetched its own actor over the network")
				}
				time.Sleep(20 * time.Millisecond)
				if writes := node.writes(); len(writes) != 0 {
					t.Fatalf("node writes = %v", writes)
				}
				if urls, _ := g.Followers.List("alice"); len(urls) != 0 {
					t.Fatalf("followers = %v", urls)
				}
			})
		}
	}
}

// Mostr copies Nostr accounts into the Fediverse. The gateway reads Nostr
// itself, so a Mostr copy's activity is the same Nostr action arriving twice.
func TestInboxDropsMostrCopiesOfNostrAccounts(t *testing.T) {
	for _, host := range []string{"mostr.pub", "relay.mostr.pub", "MOSTR.PUB"} {
		g := testGateway(t)
		for name, doc := range activitiesAbout(g, "https://"+host+"/users/m") {
			t.Run(host+" "+name, func(t *testing.T) {
				g := testGateway(t)
				f := fediversetest.NewInstance(t)
				servedUnderAnyHost(f, g)
				node := &loopNode{}
				g.Requester = node
				actorAt(f, g, "/users/m", "https://"+host+"/users/m")

				w := httptest.NewRecorder()
				g.handleInbox(w, signedActivity(t, g, "https://"+host+"/users/m#main-key", doc), "")
				if w.Code != http.StatusAccepted {
					t.Fatalf("status = %d, want the copy acknowledged so it is not redelivered", w.Code)
				}
				time.Sleep(20 * time.Millisecond)
				if writes := node.writes(); len(writes) != 0 {
					t.Fatalf("node writes = %v", writes)
				}
				if len(f.Delivered()) != 0 {
					t.Fatalf("answered the copy: %+v", f.Delivered())
				}
				if urls, _ := g.Followers.List("alice"); len(urls) != 0 {
					t.Fatalf("followers = %v", urls)
				}
			})
		}
	}

	t.Run("the same Like from another instance reaches the node", func(t *testing.T) {
		g := testGateway(t)
		f := fediversetest.NewInstance(t)
		servedUnderAnyHost(f, g)
		node := &loopNode{}
		g.Requester = node
		actorAt(f, g, "/users/m", "https://mastodon.example/users/m")

		w := httptest.NewRecorder()
		g.handleInbox(w, signedActivity(t, g, "https://mastodon.example/users/m#main-key",
			activitiesAbout(g, "https://mastodon.example/users/m")["Like"]), "")
		if w.Code != http.StatusAccepted {
			t.Fatalf("status = %d", w.Code)
		}
		waitFor(t, "the Like to reach the node", func() bool { return len(node.writes()) == 1 })
		if got := node.writes()[0]; got != warp.RoutePostReact {
			t.Fatalf("route = %s", got)
		}
	})
}

// Only a status URL of this very gateway is a Warpnet tweet. A lookalike
// must not become a write about some Warpnet tweet.
func TestTranslateInboundIgnoresLookalikeStatuses(t *testing.T) {
	g := testGateway(t)
	lookalikes := []string{
		"https://gw.example.evil/users/alice/statuses/t1",
		"https://evil.example/users/alice/statuses/t1",
		"http://gw.example/users/alice/statuses/t1",
		"https://evil.example/?u=https://gw.example/users/alice/statuses/t1",
		"https://gw.example/users//statuses/t1",
		"https://gw.example/users/alice/statuses/",
		"https://gw.example/users/alice",
		"",
	}
	actor := "https://remote.example/users/bob"
	for _, target := range lookalikes {
		for name, doc := range map[string]map[string]any{
			"Like":          {"type": TypeLike, "actor": actor, "object": target},
			"Announce":      {"type": TypeAnnounce, "actor": actor, "object": target},
			"Undo Like":     {"type": TypeUndo, "actor": actor, "object": map[string]any{"type": TypeLike, "object": target}},
			"Undo Announce": {"type": TypeUndo, "actor": actor, "object": map[string]any{"type": TypeAnnounce, "object": target}},
			"reply": {"type": TypeCreate, "actor": actor, "object": map[string]any{
				"type": "Note", "id": actor + "/notes/1", "inReplyTo": target, "content": "<p>hi</p>",
			}},
			"quote": {"type": TypeCreate, "actor": actor, "object": map[string]any{
				"type": "Note", "id": actor + "/notes/2", "quoteUrl": target, "content": "<p>hi</p>",
			}},
			"RE: prefix": {"type": TypeCreate, "actor": actor, "object": map[string]any{
				"type": "Note", "id": actor + "/notes/3", "content": "<p>RE: " + target + "</p><p>hi</p>",
			}},
		} {
			if route, _, _, ok := g.translateInbound(context.Background(), doc); ok {
				t.Errorf("%s of %q became %s", name, target, route)
			}
		}
	}
}

// A Warpnet user is listed among a remote account's followers under the
// gateway's own actor URL. Delivering to it would post into our own inbox.
func TestDeliveryNeverLoopsBackIntoTheGateway(t *testing.T) {
	g := testGateway(t)
	f := attachFake(fediversetest.NewInstance(t), g)
	rec := recordHosts(g)
	bob := f.Actor("bob", nil)
	for _, follower := range []string{g.ActorID("carol"), "https://GW.EXAMPLE/users/dan", bob} {
		if err := g.Followers.Add("alice", follower); err != nil {
			t.Fatal(err)
		}
	}

	g.publishNote(context.Background(), "alice", warp.Tweet{Id: "t1", UserId: "alice", Text: "hi", CreatedAt: time.Now()})
	g.sendActorUpdate(context.Background(), "alice")
	g.sendFollow("alice", g.ActorID("carol"))
	g.sendUndoFollow("alice", g.ActorID("carol"))

	if rec.reached("gw.example") {
		t.Fatal("the gateway sent a request to itself")
	}
	got := f.Delivered()
	if len(got) != 2 {
		t.Fatalf("deliveries = %d, want the Create and the Update to bob alone", len(got))
	}
	for _, d := range got {
		if d.Path != "/users/bob"+pathInbox {
			t.Fatalf("delivered to %s", d.Path)
		}
	}
}

// Only Fediverse accounts are followed over ActivityPub. A Warpnet user, the
// gateway's own actors and a Nostr account each have their own way in, and a
// Follow sent over ActivityPub would come back as a second copy.
func TestFollowPollerFollowsOnlyFediverseAccounts(t *testing.T) {
	g := testGateway(t)
	g.foreignHandle = func(h string) bool { return strings.HasSuffix(h, "@nostr.com") }
	f := attachFake(fediversetest.NewInstance(t), g)
	bob := f.Actor("bob", nil)
	f.WebfingerFor("bob", bob)

	npub := "npub1sg6plzptd64u62a878hep2kev88swjh3tw00gjsfl8f237lmu63q0uf63m@nostr.com"
	carl := f.Actor("carl", nil)
	followings := []string{"01M3J6Y3V6YX180AP0PMZ6B3D4", encodeActorID(carl)}
	req := &followingsFeed{}
	var followed, unfollowed []string
	p := newFollowPoller(req, g, "alice", func(a string) { followed = append(followed, a) }, func(a string) { unfollowed = append(unfollowed, a) })

	var buf bytes.Buffer
	prevOut, prevLvl := log.StandardLogger().Out, log.GetLevel()
	log.SetOutput(&buf)
	log.SetLevel(log.InfoLevel)
	defer func() { log.SetOutput(prevOut); log.SetLevel(prevLvl) }()

	req.set(followings...)
	if err := p.poll(); err != nil {
		t.Fatal(err)
	}
	req.set(append(followings, npub, "alice@gw.example", "carol@GW.EXAMPLE", "m@mostr.pub", encodeActorID("https://mostr.pub/users/m"), encodeActorID(g.ActorID("dan")), "bob@"+f.Host())...)
	if err := p.poll(); err != nil {
		t.Fatal(err)
	}
	if len(followed) != 1 || followed[0] != bob {
		t.Fatalf("followed = %v, want bob alone", followed)
	}
	for _, quiet := range []string{"npub1", "mostr.pub"} {
		if strings.Contains(buf.String(), quiet) {
			t.Fatalf("a Nostr following was warned about:\n%s", buf.String())
		}
	}

	req.set(followings...)
	if err := p.poll(); err != nil {
		t.Fatal(err)
	}
	if len(unfollowed) != 1 || unfollowed[0] != bob {
		t.Fatalf("unfollowed = %v, want bob alone", unfollowed)
	}
}

type followingsFeed struct {
	mu  sync.Mutex
	ids []string
}

func (f *followingsFeed) set(ids ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ids = ids
}

func (f *followingsFeed) Request(route string, payload any) ([]byte, error) {
	return f.RequestUser("", route, payload)
}

func (f *followingsFeed) RequestUser(userID, _ string, _ any) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return json.Marshal(warp.FollowingsResponse{FollowerId: userID, Followings: f.ids})
}

// A Warpnet feed holds more than the owner's own posts: boosts of Fediverse
// and Nostr posts, replies bridged in from them, other people's tweets. Only
// the owner's own top-level posts go out; the rest would return to where they
// came from as a copy under the owner's name.
func TestTweetPollerNeverSendsBridgedPostsBack(t *testing.T) {
	now := time.Now()
	alice := "alice"
	bridged := []warp.Tweet{
		{Id: "https://m.example/users/bob/statuses/1", UserId: "bob@m.example", RetweetedBy: &alice, CreatedAt: now.Add(-5 * time.Minute), Network: warp.MastodonNetwork},
		{Id: strings.Repeat("ab", 32), UserId: "npub1x@nostr.com", RetweetedBy: &alice, CreatedAt: now.Add(-4 * time.Minute), Network: warp.NostrNetwork},
		{Id: "https://m.example/users/bob/statuses/2", UserId: "bob@m.example", ParentId: strptr("t0"), CreatedAt: now.Add(-3 * time.Minute)},
		{Id: "t-own-boost", UserId: "alice", RetweetedBy: &alice, CreatedAt: now.Add(-2 * time.Minute)},
		{Id: "t-reply", UserId: "alice", ParentId: strptr("https://m.example/users/bob/statuses/1"), CreatedAt: now.Add(-time.Minute)},
		{Id: "t-other", UserId: "01M3J6Y3V6YX180AP0PMZ6B3D4", CreatedAt: now.Add(-30 * time.Second)},
	}
	feed := &ownerFeed{posts: feedOf(3), pageSize: 20}
	p, published := recordingPoller(feed)
	p.seed()
	for _, t := range bridged {
		feed.post(t)
	}
	feed.post(alicePost("own", now))
	p.poll(context.Background())
	if len(*published) != 1 || (*published)[0] != "own" {
		t.Fatalf("published = %v, want alice's own post alone", *published)
	}
}

// Every id that names a copy of an account the gateway serves some other way
// resolves to an error, never to an actor that a Follow or a Create could
// reach.
func TestResolveActorIDRefusesEveryBridgedCopy(t *testing.T) {
	g := testGateway(t)
	g.foreignHandle = func(h string) bool { return strings.HasSuffix(h, "@nostr.com") }
	for id, want := range map[string]error{
		"alice@gw.example":  errSelfTarget,
		"alice@GW.Example":  errSelfTarget,
		"@alice@gw.example": errSelfTarget,
		encodeActorID("https://gw.example/users/alice"):   errSelfTarget,
		encodeActorID("https://GW.EXAMPLE/users/alice"):   errSelfTarget,
		"npub1abc@nostr.com":                              errForeignHandle,
		"m@mostr.pub":                                     errForeignHandle,
		"m@relay.mostr.pub":                               errForeignHandle,
		encodeActorID("https://mostr.pub/users/m"):        errForeignHandle,
		encodeActorID("https://relay.mostr.pub/users/m"):  errForeignHandle,
		encodeActorID("https://MOSTR.PUB/users/m"):        errForeignHandle,
		encodeActorID("https://notmostr.pub/users/m"):     nil,
		encodeActorID("https://mastodon.example/users/m"): nil,
	} {
		_, err := g.resolveActorID(context.Background(), id)
		if want == nil {
			if err != nil {
				t.Errorf("%s: err = %v, want the actor", id, err)
			}
			continue
		}
		if !errors.Is(err, want) {
			t.Errorf("%s: err = %v, want %v", id, err, want)
		}
	}
}

// A Mostr account that followed a Warpnet user before the inbox dropped Mostr
// is still stored as a follower. Delivering to it would hand Nostr a second
// copy of every post, so the list leaves it out, quietly.
func TestNodeFollowerStoreLeavesOutMostrAndOwnActors(t *testing.T) {
	g := testGateway(t)
	req := &pagedRequester{pages: [][]byte{page(t, "",
		encodeActorID("https://mostr.pub/users/m"),
		"m@mostr.pub",
		encodeActorID(g.ActorID("bob")),
		encodeActorID("https://m.example/users/bob"),
	)}}

	var buf bytes.Buffer
	prevOut, prevLvl := log.StandardLogger().Out, log.GetLevel()
	log.SetOutput(&buf)
	log.SetLevel(log.InfoLevel)
	defer func() { log.SetOutput(prevOut); log.SetLevel(prevLvl) }()

	urls, err := nodeFollowerStore{req: req, resolver: g}.List("alice")
	if err != nil {
		t.Fatal(err)
	}
	if len(urls) != 1 || urls[0] != "https://m.example/users/bob" {
		t.Fatalf("urls = %v, want only the Fediverse follower", urls)
	}
	if strings.Contains(buf.String(), "mostr.pub") {
		t.Fatalf("a Mostr follower was warned about:\n%s", buf.String())
	}
}
