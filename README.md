# bridge-gateway

A thin bridge between Warpnet and the outside networks: it makes Warpnet users
discoverable and followable from Mastodon / the Fediverse and Nostr, and brings
their accounts into Warpnet. It is agnostic to node, user, and network: it
joins Warpnet through the network's bootstrap nodes and resolves any requested
user via the public routes.

> [!WARNING]  
> The gateway was entirely vibecoded because the ActivityPub feature is nice to
> have but not necessary for Warpnet. Besides, ActivityPub is considered obsolete
> and goes against Warpnet's principles.

## Run your own gateway

Anyone can run a gateway. Its libp2p peer id comes from the key it creates on
first start, so a new gateway never collides with the official one; Warpnet
users opt into yours by its peer id.

### 1. Prepare a domain and a reverse proxy

The gateway serves plain HTTP on `GATEWAY_LISTEN` (`127.0.0.1:4090`) and needs a
TLS-terminating reverse proxy in front of it for its public host:

1. Point a DNS `A` record for your domain at the host, with ports 80 and 443
   open.
2. Run a reverse proxy to the listener, e.g.
   `caddy reverse-proxy --from <domain> --to 127.0.0.1:4090`. It must keep the
   `Host` header and set `X-Forwarded-For`; Caddy does both by default and gets
   the certificate itself.

### 2. Start it

With Docker, from the repository root:

```sh
docker build -f Dockerfile.bridge-gateway -t bridge-gateway .
docker run -d --name bridge-gateway --restart always --network host \
  -v bridge-gateway-data:/data \
  -e GATEWAY_HOST=gw.example.org \
  bridge-gateway
```

Without Docker (Go 1.26):

```sh
go build -o bridge-gateway ./cmd/bridge-gateway
GATEWAY_HOST=gw.example.org GATEWAY_KEY=./data/key.pem ./bridge-gateway
```

The `/data` volume (or the key path above) is the gateway's only state: the RSA
key that signs its ActivityPub requests and seeds its peer id. Back it up.
Losing it gives the gateway a new peer id and new signing key: Warpnet users
have to point at the gateway again. Changing `GATEWAY_HOST` orphans every
Fediverse follower. Never run two gateways from
copies of the same state, since they would fight over one peer id.

### 3. Find its address and peer id

```sh
docker logs bridge-gateway 2>&1 | grep -E "serving public|serving .* public routes"
```

```
level=info msg="bridge-gateway: serving public https://gw.example.org behind a reverse proxy on 127.0.0.1:4090"
level=info msg="nodeserver: serving 21 public routes as 12D3KooW... (owner ...)" net=warpnet
```

`GATEWAY_HOST` is the gateway's host on the Fediverse: a Warpnet user
`<user-id>` becomes `@<user-id>@gw.example.org`. The `12D3KooW…`
value is its peer id.

### 4. Point Warpnet at it

Each Warpnet user who wants your gateway opens **Settings → Bridge gateway**
in their node, enters the peer id as **Gateway node id**, saves and restarts
the node. From then on their node bridges Mastodon, Threads and Nostr through
your gateway and hands it the key that signs their Nostr posts.

### Configuration

| Variable | Purpose | Default |
| --- | --- | --- |
| `GATEWAY_HOST` | public host, served behind a reverse proxy; required | none |
| `GATEWAY_LISTEN` | plain-HTTP listener for the reverse proxy | `127.0.0.1:4090` |
| `GATEWAY_KEY` | path of the RSA signing key, created if missing | `/data/key.pem` in Docker |
| `NODE_NETWORK` | Warpnet networks to join, e.g. `warpnet,testnet` | `warpnet` |
| `GATEWAY_DISABLE_<NETWORK>` | `true` takes one joined network out | unset |
| `GATEWAY_DISCOVERY_HOST` | Mastodon instance for who-to-follow; empty disables it | `mastodon.social` |
| `GATEWAY_AP_MIRROR` | instance asked for posts the author's server will not serve; empty disables it | `mastodon.social` |
| `GATEWAY_NOSTR_RELAYS` | comma-separated `wss://` relays replacing the defaults | damus, primal, nos.lol, purplepag.es, user.kindpag.es |
| `GATEWAY_LOGS_TOKEN` | token for `/logs` and `/debug/pprof`; unset hides them | unset |
| `GATEWAY_LOGS_ADDR` | extra plain-HTTP listener for `/logs` and `/debug/pprof`, e.g. `:4080` | unset |

The gateway listens for Warpnet on TCP 4040 (`warpnet`) and 4041 (`testnet`);
`--network host` keeps those reachable from other nodes. The gateway publishes
the actions of every Warpnet user whose account is not locked to Nostr; it
serves their NIP-05 names at `https://<host>/.well-known/nostr.json`.
