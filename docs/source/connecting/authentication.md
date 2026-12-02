# Authentication

Call `WithAuth(auth.Password(username, password))` (package
`github.com/scylladb/gocql/v2/auth`) on the `ConfigBuilder`. Name the
authenticator classes the credentials may go to after the password, and a
server that asks for another class fails the connection before they are sent:

<!-- snippet
var username, password string
-->
```go
auth.Password(username, password, auth.PasswordAuthenticator, auth.ScyllaTransitionalAuthenticator)
```

With no classes named, any server that asks gets the credentials. Without
`WithAuth`, a server that asks a connection to authenticate fails it with an
error wrapping `auth.ErrNoProvider`, which `WithConnectRetry` does not retry. The
constants `auth.PasswordAuthenticator`, `auth.ScyllaTransitionalAuthenticator`
and `auth.ScyllaSaslauthdAuthenticator` name the classes that check a
password.

Custom `auth.Provider.Start` creates an `auth.Exchange` per connection. It
receives an `auth.StartInfo`: the server's authenticator class, the dial
target (the host, and the endpoint dialed, whose host is the DNS name the
address translator returned, as a Kerberos provider needs), the connection's
TLS state, nil on plaintext, and `Downgraded`, set when `config.TLS.Fallback`
let the connection fall back to plaintext. Providers
must support concurrent calls, and exchanges implement typed challenge and
success handling with context cancellation. Authentication bytes use typed
nullable values and are borrowed: a server message is valid only during the
call that receives it, and a response returned to the driver must stay
unchanged until the exchange is called again. Configuration and logs should
not expose credentials.

Authentication is independent of encryption; configure TLS when the deployment
requires encrypted credentials and transport. `auth.Password` and
`auth.PasswordFunc` refuse to send credentials on a connection that
`config.TLS.Fallback` let fall back to plaintext: it fails with an error
wrapping `auth.ErrNotAllowed`, which `WithConnectRetry` does not retry.
