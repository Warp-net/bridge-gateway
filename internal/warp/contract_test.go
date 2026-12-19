// Copyright 2025 Vadim Filin
// SPDX-License-Identifier: AGPL-3.0-or-later

package warp

import (
	"errors"
	"slices"
	"testing"
	"time"
)

// listingRequester counts every broadcast and lists a user to whoever pages.
type listingRequester struct{ broadcasts int }

func (r *listingRequester) Request(string, any) ([]byte, error) {
	r.broadcasts++
	return []byte(`{"users":[{"id":"01M3J6Y3V6YX180AP0PMZ6B3D4"}]}`), nil
}

func (r *listingRequester) RequestUser(string, string, any) ([]byte, error) {
	return nil, errors.New("not a user-scoped read")
}

type ownerRequester struct {
	listingRequester
	owners []string
}

func (r *ownerRequester) MemberOwners() []string { return r.owners }

func TestNativeUsersAreTheMemberNodesOwners(t *testing.T) {
	req := &ownerRequester{owners: []string{"01M3J6Y3V6YX180AP0PMZ6B3D4", "01M4BG32BRBD7B7JWMXD076Q4A"}}
	if got := NativeUsers(req); !slices.Equal(got, req.owners) {
		t.Fatalf("users = %v, want the owners", got)
	}
	if req.broadcasts != 0 {
		t.Fatalf("broadcasts = %d; a user listing makes the node pull the gateway's who-to-follow into its store", req.broadcasts)
	}
}

func TestNativeUsersWithoutAnOwnerListerIsEmpty(t *testing.T) {
	req := &listingRequester{}
	if got := NativeUsers(req); len(got) != 0 {
		t.Fatalf("users = %v, want none", got)
	}
	if req.broadcasts != 0 {
		t.Fatalf("broadcasts = %d, want the users listing never paged", req.broadcasts)
	}
}

func TestEnvOr(t *testing.T) {
	const key = "GATEWAY_TEST_ENV_OR"
	if got := EnvOr(key, "fallback"); got != "fallback" {
		t.Fatalf("unset = %q, want the default", got)
	}
	t.Setenv(key, "value")
	if got := EnvOr(key, "fallback"); got != "value" {
		t.Fatalf("set = %q", got)
	}
	t.Setenv(key, "") // an empty value counts as unset
	if got := EnvOr(key, "fallback"); got != "fallback" {
		t.Fatalf("empty = %q, want the default", got)
	}
}

type tweetsNode struct {
	body []byte
	err  error
}

func (n tweetsNode) Request(string, any) ([]byte, error) { return nil, errors.New("unused") }
func (n tweetsNode) RequestUser(string, string, any) ([]byte, error) {
	return n.body, n.err
}

func TestFetchTweetsTellsAFailedReadFromAnEmptyFeed(t *testing.T) {
	for name, tc := range map[string]struct {
		node tweetsNode
		n    int
		ok   bool
	}{
		"a page":          {tweetsNode{body: []byte(`{"tweets":[{"id":"a"},{"id":"b"}]}`)}, 2, true},
		"an empty feed":   {tweetsNode{body: []byte(`{"tweets":[]}`)}, 0, true},
		"no tweets field": {tweetsNode{body: []byte(`{}`)}, 0, true},
		"offline":         {tweetsNode{err: errors.New("dial")}, 0, false},
		"rate limited":    {tweetsNode{body: []byte(`{"code":5001,"message":"middleware: too many requests for this route"}`)}, 0, false},
		"a node error":    {tweetsNode{body: []byte(`{"code":5000,"message":"user not found"}`)}, 0, false},
		"not json":        {tweetsNode{body: []byte(`<html>`)}, 0, false},
	} {
		t.Run(name, func(t *testing.T) {
			got, ok := FetchTweets(tc.node, "alice")
			if len(got) != tc.n || ok != tc.ok {
				t.Fatalf("tweets = %d, ok = %v; want %d, %v", len(got), ok, tc.n, tc.ok)
			}
		})
	}
}

func TestScrolledIn(t *testing.T) {
	now := time.Now()
	at := func(h int) Tweet { return Tweet{CreatedAt: now.Add(time.Duration(h) * time.Hour)} }
	page := []Tweet{at(-1), at(-5), at(-3)} // not necessarily sorted
	for name, tc := range map[string]struct {
		prev []Tweet
		t    Tweet
		want bool
	}{
		"older than the whole page":   {page, at(-6), true},
		"as old as the oldest":        {page, at(-5), false},
		"within the page":             {page, at(-4), false},
		"newer than the page":         {page, at(0), false},
		"no page read before":         {nil, at(-100), false},
		"an empty page read before":   {[]Tweet{}, at(-100), false},
		"a one-post page, older post": {[]Tweet{at(-2)}, at(-3), true},
	} {
		t.Run(name, func(t *testing.T) {
			if got := ScrolledIn(tc.prev, tc.t); got != tc.want {
				t.Fatalf("ScrolledIn = %v, want %v", got, tc.want)
			}
		})
	}
}
