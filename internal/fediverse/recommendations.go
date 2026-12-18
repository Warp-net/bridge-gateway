// Copyright 2025 Vadim Filin
// SPDX-License-Identifier: AGPL-3.0-or-later

package fediverse

import (
	"context"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Warp-net/bridge-gateway/internal/warp"
	"github.com/oklog/ulid/v2"
)

const (
	directoryLimit        = uint64(80)
	directoryTimeout      = 5 * time.Second
	directoryCursorPrefix = "directory:"
	threadsCacheKey       = "threads"
)

// threadsSuggestions are Threads accounts with fediverse sharing on, the most
// followed first. Threads serves no directory and no follow graph, so nothing
// else ever discovers one.
var threadsSuggestions = []string{
	"engineer_of_your_ass@threads.net",
	"barackobama@threads.net",
	"threads@threads.net",
	"zuck@threads.net",
	"mkbhd@threads.net",
	"ted@threads.net",
	"theonion@threads.net",
	"hankgreen@threads.net",
	"mosseri@threads.net",
	"techcrunch@threads.net",
	"karaswisher@threads.net",
	"yannlecun@threads.net",
	"9to5mac@threads.net",
	"joannastern@threads.net",
	"medium@threads.net",
	"alexheath@threads.net",
	"mattnavarra@threads.net",
	"boztank@threads.net",
	"buffer@threads.net",
	"flipboard@threads.net",
	"metaopensource@threads.net",
}

// ThreadsWhoToFollow suggests the Threads accounts the mirror knows: it is the
// only source of their posts, so one it does not know would show empty.
func (b *MastodonBridge) ThreadsWhoToFollow(ctx context.Context) []warp.User {
	if cached, ok := b.recommendations.Get(threadsCacheKey); ok {
		return cached.Users
	}
	ctx, cancel := context.WithTimeout(ctx, directoryTimeout)
	defer cancel()
	found := make([]warp.User, len(threadsSuggestions))
	sem := make(chan struct{}, 8)
	var wg sync.WaitGroup
	for i, handle := range threadsSuggestions {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer func() { <-sem; wg.Done() }()
			if u, ok := b.mirrorUser(ctx, handle); ok {
				found[i] = u
			}
		}()
	}
	wg.Wait()
	users := make([]warp.User, 0, len(found))
	for _, u := range found {
		if u.Id != "" {
			users = append(users, u)
		}
	}
	if len(users) > 0 {
		b.recommendations.Add(threadsCacheKey, warp.UsersResponse{Users: users})
	}
	return users
}

// GetWhoToFollow supplies public discovery candidates, without an OAuth account.
func (b *MastodonBridge) GetWhoToFollow(ctx context.Context, ev warp.GetAllUsersEvent) (warp.UsersResponse, error) {
	resp := warp.UsersResponse{Users: []warp.User{}, Cursor: "end"}
	host, configured := os.LookupEnv("GATEWAY_DISCOVERY_HOST")
	if !configured {
		host = defaultMirrorHost
	}
	if host == "" || (ev.Cursor != nil && *ev.Cursor == "end") {
		return resp, nil
	}
	limit := uint64(40)
	if ev.Limit != nil && *ev.Limit > 0 {
		limit = min(*ev.Limit, directoryLimit)
	}
	var offset uint64
	if ev.Cursor != nil && *ev.Cursor != "" {
		raw, ok := strings.CutPrefix(*ev.Cursor, directoryCursorPrefix)
		var err error
		offset, err = strconv.ParseUint(raw, 10, 64)
		if !ok || err != nil || offset > ^uint64(0)-limit {
			return resp, nil // a cursor of the node's own list: nothing more here
		}
	}
	u := url.URL{Scheme: "https", Host: host, Path: "/api/v1/directory"}
	q := url.Values{"order": {"active"}, "local": {"false"}, "limit": {strconv.FormatUint(limit, 10)}, "offset": {strconv.FormatUint(offset, 10)}}
	u.RawQuery = q.Encode()
	key := u.String()
	if cached, ok := b.recommendations.Get(key); ok {
		return cached, nil
	}
	ctx, cancel := context.WithTimeout(ctx, directoryTimeout)
	defer cancel()
	arr, err := b.ap.apGetArray(ctx, key, "application/json")
	if err != nil {
		return resp, err
	}
	seen := map[string]bool{}
	for _, item := range arr[:min(uint64(len(arr)), limit)] {
		acc := asMap(item)
		handle := acctHandle(host, asString(acc["acct"]))
		if handle == "" || seen[handle] || acc["suspended"] == true || acc["moved"] != nil {
			continue
		}
		name, instance, ok := strings.Cut(handle, "@")
		_, nativeIDErr := ulid.ParseStrict(name)
		if !ok || name == "" || instance == "" || strings.Contains(instance, "@") || nativeIDErr == nil || b.ap.isSelfHost(instance) {
			continue
		}
		seen[handle] = true
		b.rememberAccountHandle(acc)
		resp.Users = append(resp.Users, restAccountToUser(handle, acc, b.nodeID))
	}
	if uint64(len(arr)) >= limit {
		resp.Cursor = directoryCursorPrefix + strconv.FormatUint(offset+limit, 10)
	}
	b.recommendations.Add(key, resp)
	return resp, nil
}
