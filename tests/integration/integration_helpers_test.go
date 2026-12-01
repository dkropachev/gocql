//go:build integration

package integration

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	gocql "github.com/scylladb/gocql/v2"
	"github.com/scylladb/gocql/v2/auth"
	"github.com/scylladb/gocql/v2/config"
	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/execopt"
	"github.com/scylladb/gocql/v2/retry"
)

// errMultipleRows reports that a helper expecting one row read several.
var errMultipleRows = errors.New("integration: multiple rows")

// errNoRows reports a read that found no row.
var errNoRows = errors.New("integration: no rows")

// fixtureParts names the settings the shared fixture chooses from the
// integration flags. A test that chooses one of them itself leaves that part
// out, because a setting can be chosen only once.
type fixtureParts uint

const (
	fixtureProtocol    fixtureParts = 1 << iota // ProtocolVersion and CQLVersion
	fixtureCompression                          // Compression
	fixtureAuth                                 // Auth
	fixtureTLS                                  // TLS; the port is still chosen
	fixtureAgreement                            // SchemaAgreement
	fixtureConsistency                          // default profile Consistency
	fixtureTimeout                              // default profile ExecutionTimeout
	fixtureRetry                                // default profile Retry
)

// createV2Cluster starts a fixture config for the integration cluster.
func createV2Cluster(opts ...func(*config.ConfigBuilder)) *config.ConfigBuilder {
	return newFixtureConfig(getClusterHosts(), 0, opts...)
}

// createV2ClusterWithout starts a fixture config that leaves out skip, for a
// test that chooses those settings itself.
func createV2ClusterWithout(skip fixtureParts, opts ...func(*config.ConfigBuilder)) *config.ConfigBuilder {
	return newFixtureConfig(getClusterHosts(), skip, opts...)
}

// newFixtureConfig applies the integration flags, except skip, to a config
// of the suite's dialect for hosts, then opts.
func newFixtureConfig(hosts []string, skip fixtureParts, opts ...func(*config.ConfigBuilder)) *config.ConfigBuilder {
	return newFixtureConfigFor(testDialect, hosts, skip, opts...)
}

// newFixtureConfigFor is newFixtureConfig for dialect.
func newFixtureConfigFor(dialect config.Dialect, hosts []string, skip fixtureParts, opts ...func(*config.ConfigBuilder)) *config.ConfigBuilder {
	b := config.New(dialect, hosts...)
	if skip&fixtureProtocol == 0 {
		b.WithStartup(config.Startup{CQLVersion: *flagCQL})
	}
	if skip&fixtureAgreement == 0 {
		b.WithSchemaChange(config.SchemaChange{Poll: 200 * time.Millisecond, Timeout: 2 * time.Minute})
	}
	var defaults execopt.Options
	fixtureDefaultsExcept(&defaults, skip)
	b.WithDefaults(defaults)
	if *flagRunAuthTest && skip&fixtureAuth == 0 {
		b.WithAuth(auth.Password("cassandra", "cassandra"))
	}
	if skip&fixtureCompression == 0 {
		switch *flagCompressTest {
		case "snappy":
			b.WithCompression(config.SnappyCompression)
		case "lz4":
			b.WithCompression(config.LZ4Compression)
		case "no-compression", "":
			b.WithCompression(config.NoCompression)
		default:
			panic("invalid compressor: " + *flagCompressTest)
		}
	}
	if *flagRunSslTest {
		if *flagDistribution == "cassandra" {
			b.WithPort(9042)
		} else {
			b.WithPort(9142)
		}
		if skip&fixtureTLS == 0 {
			b.WithTLS(config.TLS{Config: fixtureTLSConfig(fixtureClientTLS())})
		}
	}
	for _, opt := range opts {
		opt(b)
	}
	return b
}

// editDefaults replaces b's execution defaults with those defaults changed
// by edit, deriving them from the ones b builds with config.Config.Defaults.
func editDefaults(b *config.ConfigBuilder, edit func(*execopt.Options)) *config.ConfigBuilder {
	cfg, err := b.Build()
	if err != nil {
		panic(fmt.Errorf("derive the execution defaults: %w", err))
	}
	defaults := cfg.Defaults()
	edit(&defaults)
	return b.WithDefaults(defaults)
}

// fixtureDefaultsExcept applies the fixture's execution defaults, except
// skip.
func fixtureDefaultsExcept(o *execopt.Options, skip fixtureParts) {
	if skip&fixtureConsistency == 0 {
		o.Consistency = cql.Some(cql.ConsistencyQuorum)
	}
	if skip&fixtureTimeout == 0 {
		o.ExecutionTimeout = cql.Some(*flagTimeout)
	}
	if skip&fixtureRetry == 0 {
		o.Retry = retry.Safe{MaxAttempts: max(1, *flagRetry+1)}
	}
}

// fixtureClientTLS returns the integration client's certificate and CA.
func fixtureClientTLS() *tls.Config {
	certificate, err := tls.LoadX509KeyPair("../../testdata/pki/gocql.crt", "../../testdata/pki/gocql.key")
	if err != nil {
		panic(fmt.Errorf("load integration client certificate: %w", err))
	}
	pem, err := os.ReadFile("../../testdata/pki/ca.crt")
	if err != nil {
		panic(fmt.Errorf("load integration CA: %w", err))
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		panic("invalid integration CA certificate")
	}
	return &tls.Config{
		Certificates: []tls.Certificate{certificate},
		RootCAs:      roots,
		MinVersion:   tls.VersionTLS12,
	}
}

// fixtureTLSConfig verifies the fixture server, which identifies itself with
// a SPIFFE URI rather than an IP SAN. It keeps base's client certificates,
// session cache and callbacks, but replaces the default IP check with chain
// and URI verification; base's VerifyConnection runs after those checks.
func fixtureTLSConfig(base *tls.Config) *tls.Config {
	fixtureTLS := base.Clone()
	verifyConnection := fixtureTLS.VerifyConnection
	fixtureTLS.InsecureSkipVerify = true
	fixtureTLS.VerifyConnection = func(state tls.ConnectionState) error {
		if len(state.PeerCertificates) == 0 {
			return fmt.Errorf("integration TLS server supplied no certificate")
		}
		intermediates := x509.NewCertPool()
		for _, certificate := range state.PeerCertificates[1:] {
			intermediates.AddCert(certificate)
		}
		now := time.Now()
		if fixtureTLS.Time != nil {
			now = fixtureTLS.Time()
		}
		chains, err := state.PeerCertificates[0].Verify(x509.VerifyOptions{
			Roots:         fixtureTLS.RootCAs,
			Intermediates: intermediates,
			KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
			CurrentTime:   now,
		})
		if err != nil {
			return fmt.Errorf("verify integration TLS server chain: %w", err)
		}
		const expectedURI = "spiffe://test.cassandra.apache.org/cassandra-gocql-driver/integrationTest/cassandra"
		matched := false
		for _, identity := range state.PeerCertificates[0].URIs {
			if identity.String() == expectedURI {
				matched = true
				break
			}
		}
		if !matched {
			return fmt.Errorf("integration TLS server certificate has no expected URI SAN %q", expectedURI)
		}
		if verifyConnection != nil {
			state.VerifiedChains = chains
			return verifyConnection(state)
		}
		return nil
	}
	return fixtureTLS
}

func createV2Session(t testing.TB, opts ...func(*config.ConfigBuilder)) *gocql.Session {
	t.Helper()
	return createV2SessionFromConfig(createV2Cluster(opts...), t, false)
}

// createV2SessionWithout opens a fixture session that leaves out skip, for a
// test whose options choose those settings.
func createV2SessionWithout(t testing.TB, skip fixtureParts, opts ...func(*config.ConfigBuilder)) *gocql.Session {
	t.Helper()
	return createV2SessionFromConfig(createV2ClusterWithout(skip, opts...), t, false)
}

// mustBuild builds b or fails the test.
func mustBuild(t testing.TB, b *config.ConfigBuilder) config.Config {
	t.Helper()
	cfg, err := b.Build()
	if err != nil {
		t.Fatalf("build integration config: %v", err)
	}
	return cfg
}

func createV2SessionFromConfig(b *config.ConfigBuilder, t testing.TB, tabletsDisabled bool) *gocql.Session {
	t.Helper()
	keyspace := fixtureKeyspace("")
	if tabletsDisabled {
		keyspace = fixtureKeyspace("_td")
	}
	// Use a separate once key while both fixture implementations coexist. Creating
	// an existing keyspace is harmless; dropping it would race other test sessions.
	initKeyspaceOnce.GetOnce("v2:" + keyspace).Do(func() {
		// Keyspace creation uses a fresh fixture config: the test's own
		// choices may not reach a working cluster.
		bootstrap := mustBuild(t, editDefaults(createV2ClusterWithout(fixtureTimeout).WithKeyspace("system"),
			func(o *execopt.Options) { o.ExecutionTimeout = cql.Some(30 * time.Second) }))
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		session, err := gocql.Connect(ctx, bootstrap)
		if err != nil {
			t.Fatalf("connect to create typed integration keyspace: %v", err)
		}
		defer session.Close()
		supported, err := v2TabletsSupported(ctx, session)
		if err != nil {
			t.Fatalf("probe tablet support: %v", err)
		}
		stmt := fmt.Sprintf("CREATE KEYSPACE IF NOT EXISTS %s WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': %d}", keyspace, *flagRF)
		if supported {
			stmt += fmt.Sprintf(" AND tablets = {'enabled': %t}", !tabletsDisabled)
		}
		if err := v2CreateTable(ctx, session, stmt); err != nil {
			t.Fatalf("create typed integration keyspace: %v", err)
		}
	})
	cfg := mustBuild(t, b.WithKeyspace(keyspace))
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	session, err := gocql.Connect(ctx, cfg)
	if err != nil {
		t.Fatalf("create typed integration session: %v", err)
	}
	if err := session.AwaitSchemaAgreement(ctx); err != nil {
		session.Close()
		t.Fatalf("wait for typed integration schema agreement: %v", err)
	}
	if _, err := session.RefreshMetadata(ctx); err != nil {
		session.Close()
		t.Fatalf("refresh typed integration metadata: %v", err)
	}
	return session
}

func v2TabletsSupported(ctx context.Context, session *gocql.Session) (bool, error) {
	row, err := v2ReadOne(ctx, session, "SELECT * FROM system.local")
	if err != nil {
		return false, err
	}
	// Cassandra does not expose supported_features. Check the schema before
	// looking up the value so a missing column is distinct from a decode failure.
	for i := 0; i < row.Columns().Len(); i++ {
		column, _ := row.Columns().At(i)
		if column.Name != "supported_features" {
			continue
		}
		value, err := row.At(i)
		if err != nil {
			return false, err
		}
		if value.State() == cql.CellNull {
			return false, nil
		}
		features, err := value.TextView()
		if err != nil {
			return false, err
		}
		for _, feature := range strings.Split(fmt.Sprint(features), ",") {
			if feature == "TABLETS" {
				return true, nil
			}
		}
		return false, nil
	}
	return false, nil
}

// v2Exec, v2Query and v2ReadOne accept only explicitly typed dynamic values.
// Statements with values are prepared; v2Exec and v2ReadOne run statements
// without values unprepared.
func v2Exec(ctx context.Context, session *gocql.Session, stmt string, values ...cql.Value) (cql.Result, error) {
	statement := cql.Statement[[]cql.Value, cql.EmptyRow]{CQL: stmt, Params: cql.DynamicParams}
	if len(values) == 0 {
		return session.UnpreparedExec(ctx, statement, values)
	}
	prepared, err := session.Prepare(ctx, statement, execopt.PrepareOptions{})
	if err != nil {
		return cql.Result{}, err
	}
	return prepared.Exec(ctx, values)
}

// v2Query prepares stmt, because only prepared statements return a cursor.
func v2Query(ctx context.Context, session *gocql.Session, stmt string, values ...cql.Value) (gocql.Rows[cql.DynamicRow], error) {
	statement := cql.Statement[[]cql.Value, cql.DynamicRow]{CQL: stmt, Params: cql.DynamicParams, Rows: cql.DynamicRows}
	prepared, err := session.Prepare(ctx, statement, execopt.PrepareOptions{})
	if err != nil {
		return gocql.Rows[cql.DynamicRow]{}, err
	}
	return prepared.Run(ctx, values)
}

func v2ReadOne(ctx context.Context, session *gocql.Session, stmt string, values ...cql.Value) (cql.DynamicRow, error) {
	if len(values) == 0 {
		statement := cql.Statement[[]cql.Value, cql.DynamicRow]{CQL: stmt, Params: cql.DynamicParams, Rows: cql.DynamicRows}
		var row, cur cql.DynamicRow
		count := 0
		if _, err := session.UnpreparedEach(ctx, statement, values, &cur, func(r *cql.DynamicRow) error {
			count++
			if count > 1 {
				return errMultipleRows
			}
			row = r.Clone()
			return nil
		}); err != nil {
			return cql.DynamicRow{}, err
		}
		if count == 0 {
			return cql.DynamicRow{}, errNoRows
		}
		return row, nil
	}
	rows, err := v2Query(ctx, session, stmt, values...)
	if err != nil {
		return cql.DynamicRow{}, err
	}
	defer rows.Close()
	var cur cql.DynamicRow
	if !rows.NextInto(&cur) {
		if err := rows.Err(); err != nil {
			return cql.DynamicRow{}, err
		}
		return cql.DynamicRow{}, errNoRows
	}
	row, err := rows.Clone()
	if err != nil {
		return cql.DynamicRow{}, err
	}
	if rows.NextInto(&cur) {
		return cql.DynamicRow{}, errMultipleRows
	}
	if err := rows.Err(); err != nil {
		return cql.DynamicRow{}, err
	}
	return row, rows.Close()
}

func v2CreateTable(ctx context.Context, session *gocql.Session, stmt string) error {
	options, err := session.CompileOptions(execopt.Options{Idempotent: cql.Some(true), Retry: retry.Safe{MaxAttempts: 4}})
	if err != nil {
		return err
	}
	if err := resendOnGroup0Conflict(ctx, func() error {
		_, err := session.UnpreparedExec(ctx, cql.Write(stmt, cql.NoParams), cql.EmptyParams{}, options)
		return err
	}); err != nil {
		return err
	}
	if err := session.AwaitSchemaAgreement(ctx); err != nil {
		return err
	}
	_, err = session.RefreshMetadata(ctx)
	return err
}

// skipIfTabletsReject skips tb when err is ScyllaDB refusing a feature on a
// keyspace with tablets: ScyllaDB 2025.1 does so for counters, LWT,
// materialized views and secondary indexes ("... not yet supported with
// tablets", "... not supported on base tables with tablets"). It skips only
// on ScyllaDB before 2025.2, so that a newer version refusing the feature
// still fails the test.
func skipIfTabletsReject(tb testing.TB, err error) {
	tb.Helper()
	if err == nil || *flagDistribution != "scylla" || !flagCassVersion.Before(2025, 2, 0) {
		return
	}
	if msg := err.Error(); strings.Contains(msg, "with tablets") && strings.Contains(msg, "supported") {
		tb.Skip("the server does not support this on a keyspace with tablets:", err)
	}
}

// isGroup0ConflictErr reports whether err is ScyllaDB's explicit abort of a
// group-0 schema transaction that raced another schema or topology change.
// The server applied nothing, so the statement can be sent again.
func isGroup0ConflictErr(err error) bool {
	server, ok := errors.AsType[cqlerr.ServerError](err)
	return ok && server.Message() == "Failed to apply group 0 change due to concurrent modification"
}

// resendOnGroup0Conflict runs send, a schema change, and runs it again, up
// to four times in all, while it fails with isGroup0ConflictErr, which
// applied nothing (docs/flaky-tests.md).
func resendOnGroup0Conflict(ctx context.Context, send func() error) error {
	for attempt := 1; ; attempt++ {
		err := send()
		if !isGroup0ConflictErr(err) || attempt == 4 {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(time.Duration(attempt) * 100 * time.Millisecond):
		}
	}
}
