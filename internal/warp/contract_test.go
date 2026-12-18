// Copyright 2025 Vadim Filin
// SPDX-License-Identifier: AGPL-3.0-or-later

package warp

import (
	"errors"
	"slices"
	"testing"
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
