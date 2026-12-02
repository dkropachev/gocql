# Client routes

`config.ConfigBuilder.WithClientRoutes` takes one `config.ClientRoute` per
client connection ID; a non-empty `Hostname` is dialed instead of the address
the cluster publishes for it. `Hostname` is a bare DNS name or IP address:
the port comes from the route, and `Build` rejects a `Hostname` with a port,
a scheme, whitespace or a comma. Each call replaces the whole setting, and
`WithClientRoutes()` with no routes removes it. With TLS configured
(`WithTLS`) routed connections dial each route's `tls_port`, otherwise its
`port`. `Build` rejects an empty or repeated connection ID and client
routes together with `WithAddressTranslator`, and `Build` with a Cassandra
dialect fails with a `*cql.ValidationError` wrapping a
`*cqlerr.UnsupportedSettingError`.

<!-- snippet
var tlsConfig *tls.Config
-->
```go
cfg, err := config.New(config.ScyllaV4, "10.0.0.1").
	WithTLS(config.TLS{Config: tlsConfig}).
	WithClientRoutes(
		config.ClientRoute{ConnectionID: "conn-a"},
		config.ClientRoute{ConnectionID: "conn-b", Hostname: "b.proxy.example.com"},
	).
	Build()
```

A route's host, the `Hostname` override or the address published in
`system.client_routes`, is resolved on every dial. When it is a DNS name, a
TLS connection over the route sends it as SNI and verifies the node's
certificate against it, as for a contact point's name, and
`endpoint.DialTarget.Endpoint` carries it, so `config.TLS.Identity` sees it
too. Above, connections of `conn-b` verify `b.proxy.example.com`. A route
published as an IP address verifies that address, unless the `tls.Config`
sets `ServerName` or `TLS.Identity` returns another name.

Client routes turn advanced shard awareness off by default, because a proxy in
front of them commonly rewrites the source port that picks the shard. When
every route endpoint forwards to ScyllaDB's Proxy Protocol v2 shard-aware
listener and passes the client's source port, turn it on with
`ConfigBuilder.WithPool(config.PerShard{ShardAwarePort: cql.Some(true)})`;
`PerShard.SourcePorts` picks the source ports. Off, shard-aware routing still
works: the pool keeps dialing the regular port until every shard has a
connection.
The driver uses typed internal metadata queries; route refresh and connection lifecycle obey context cancellation.
