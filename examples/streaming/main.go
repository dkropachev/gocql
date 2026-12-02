// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

// Command streaming demonstrates typed execution into reusable caller storage.
package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/scylladb/gocql/v2"
	"github.com/scylladb/gocql/v2/auth"
	"github.com/scylladb/gocql/v2/config"
	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/endpoint"
	"github.com/scylladb/gocql/v2/execopt"
	"github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/routing"
)

// record maps a row of the example table by column name; StreamRowOf
// decodes into it, reusing the storage of Payload and Pieces across rows.
type record struct {
	Payload []byte
	Pieces  [][]byte
	ID      int32
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
func run() (resultErr error) {
	hosts := flag.String("hosts", "127.0.0.1:9042", "comma-separated native endpoints")
	incremental := flag.Bool("incremental", false, "use bounded incremental receive instead of page buffering")
	var d config.Dialect
	flag.TextVar(&d, "dialect", config.ScyllaV4, "ScyllaV4, CassandraV4 or CassandraV5")
	var frameCompression config.Compression
	flag.TextVar(&frameCompression, "compression", config.NoCompression, "none, lz4 or snappy")
	username := flag.String("username", "", "authentication username")
	password := flag.String("password", "", "authentication password (prefer GOCQL_PASSWORD)")
	ca := flag.String("ca", "", "TLS CA PEM file")
	cert := flag.String("cert", "", "TLS client certificate PEM file")
	key := flag.String("key", "", "TLS client private key PEM file")
	serverName := flag.String("server-name", "", "TLS server DNS identity")
	uri := flag.String("tls-uri", "", "explicit TLS URI identity instead of DNS")
	flag.Parse()
	contactPoints := strings.Split(*hosts, ",")
	for i, host := range contactPoints {
		contactPoints[i] = strings.TrimSpace(host)
	}
	builder := config.New(d, contactPoints...).
		WithPool(config.PerHost{Connections: 1}).
		WithHeartbeat(config.Heartbeat{Interval: config.Off()}).
		WithMetadata(config.Metadata{Refresh: config.Off()})
	if *password == "" {
		*password = os.Getenv("GOCQL_PASSWORD")
	}
	builder.WithCompression(frameCompression)
	if *username != "" {
		builder.WithAuth(auth.Password(*username, *password))
	}
	if *ca != "" {
		tlsConfig, err := config.LoadTLSFiles(&tls.Config{ServerName: *serverName, MinVersion: tls.VersionTLS12},
			config.TLSFiles{CertFile: *cert, KeyFile: *key, CAFile: *ca})
		if err != nil {
			return err
		}
		tlsSetting := config.TLS{Config: tlsConfig}
		if *uri != "" {
			// The driver verifies the certificate chain against the CA; the
			// node is identified by a URI in its certificate, not a name.
			want := *uri
			tlsSetting.Identity = func(endpoint.DialTarget) endpoint.TLSIdentity {
				return endpoint.TLSIdentity{ChainOnly: true, Verify: func(state tls.ConnectionState) error {
					for _, id := range state.PeerCertificates[0].URIs {
						if id.String() == want {
							return nil
						}
					}
					return fmt.Errorf("missing expected TLS URI %q", want)
				}}
			}
		}
		builder.WithTLS(tlsSetting)
	}
	cfg, err := builder.Build()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	// Protocol 5 compresses transport segments rather than frames.
	return streamTable(ctx, cfg, *incremental, d == config.CassandraV5, frameCompression)
}

// streamTable connects with cfg and streams the example table. segments
// reports that the dialect's protocol compresses transport segments rather
// than frames.
func streamTable(ctx context.Context, cfg config.Config, incremental, segments bool, frameCompression config.Compression) (resultErr error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	s, err := gocql.Connect(ctx, cfg)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, s.Close()) }()
	prefix := os.Getenv("GOCQL_TEST_RUN")
	if prefix == "" {
		prefix = "gocql"
	}
	id := cql.NewRandomUUID()
	namespace := prefix + "_stream_" + strings.ReplaceAll(id.String(), "-", "")[:16]
	if !regexp.MustCompile(`^[a-z][a-z0-9_]{0,47}$`).MatchString(namespace) {
		return fmt.Errorf("invalid owned namespace %q", namespace)
	}
	execContext := func(operation context.Context, text string) error {
		_, err := s.UnpreparedCommand(operation, text)
		return err
	}
	runDDL := func(text string) error { return execContext(ctx, text) }
	owned := true
	defer func() {
		if owned {
			cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			err := execContext(cleanup, "DROP KEYSPACE IF EXISTS "+namespace)
			resultErr = errors.Join(resultErr, err)
			if err == nil {
				fmt.Println("CLEANED", namespace)
			}
		}
	}()
	if err := runDDL("CREATE KEYSPACE " + namespace + " WITH replication = {'class':'NetworkTopologyStrategy','replication_factor':1}"); err != nil {
		if _, ok := errors.AsType[*cqlerr.AlreadyExistsError](err); ok {
			owned = false
		}
		return err
	}
	fmt.Println("READY", namespace)
	switch os.Getenv("GOCQL_EXAMPLE_FAILURE") {
	case "error":
		return errors.New("injected example failure after create")
	case "cancel":
		cancel()
		return ctx.Err()
	case "pause":
		<-ctx.Done()
		return ctx.Err()
	}
	table := namespace + ".records"
	if err := runDDL("CREATE TABLE " + table + " (id int PRIMARY KEY,payload blob,pieces list<blob>)"); err != nil {
		return err
	}
	insert, err := s.Prepare(ctx, cql.Write("INSERT INTO "+table+" (id,payload,pieces) VALUES (?,?,?)", cql.ParamsOf[record]()))
	if err != nil {
		return err
	}
	writer, err := insert.Worker()
	if err != nil {
		return err
	}
	defer writer.Close()
	payload := bytes.Repeat([]byte("typed-stream-"), 16384)
	for i := int32(0); i < 3; i++ {
		if _, err := writer.Exec(ctx, record{ID: i, Payload: payload, Pieces: [][]byte{[]byte("nested"), []byte("storage")}}); err != nil {
			return err
		}
	}
	// StreamRowOf maps the struct by column name, as RowOf does, with the
	// streaming decoders: blob and list<blob> decode into the struct's own
	// []byte and [][]byte storage.
	prepared, err := s.PrepareStream(ctx, cql.StreamSelect("SELECT id,payload,pieces FROM "+table, cql.NoParams, cql.StreamRowOf[record]()))
	if err != nil {
		return err
	}
	// Routing reports where the statement would go without running it, and
	// routing.PlanFor lists the routes the session's policy would try for
	// it: the stream is pinned to the first. A statement that binds its
	// partition key gets a token, so the first route is one of its replicas.
	info, err := prepared.Routing(cql.NoParams)
	if err != nil {
		return err
	}
	routes, err := routing.PlanFor(s.Defaults().RoutingPolicy, info, s.Metadata())
	if err != nil {
		return err
	}
	if len(routes) == 0 {
		return fmt.Errorf("no route for %s", table)
	}
	// Worker fails with the error of options With could not compile.
	pinned := execopt.Options{PageSize: 2, Target: cql.Some(metadata.Target{HostID: routes[0].HostID()})}
	var streamOptions execopt.StreamOptions
	if incremental {
		// The zero IncrementalLimits takes the default receive limits.
		streamOptions.Incremental = cql.Some(execopt.IncrementalLimits{})
	}
	worker, err := prepared.With(pinned).Worker(streamOptions)
	if err != nil {
		return err
	}
	defer worker.Close()
	stream, err := worker.Run(ctx, cql.NoParams)
	if incremental && !segments && frameCompression != config.NoCompression {
		if _, ok := errors.AsType[*cqlerr.StreamCapabilityError](err); !ok {
			return fmt.Errorf("expected frame compression capability error, got %w", err)
		}
		fmt.Println("frame compression explicitly rejected before streaming submission")
		return nil
	}
	if err != nil {
		return err
	}
	defer stream.Close()
	// One goroutine owns one worker; overlapping use is rejected immediately.
	blockedCtx, blockedCancel := context.WithTimeout(ctx, 20*time.Millisecond)
	_, blockedErr := worker.Run(blockedCtx, cql.NoParams)
	blockedCancel()
	if !errors.Is(blockedErr, cqlerr.ErrBusy) {
		return fmt.Errorf("worker admission: %w", blockedErr)
	}
	// The first row grows the empty storage, within the default
	// execopt.StreamOptions.MaxGrowBytes of 1 MiB per row; later rows reuse
	// it instead of allocating.
	var row record
	var backing, nested *byte
	seen := map[int32]bool{}
	for stream.NextInto(&row) {
		if seen[row.ID] || !bytes.Equal(row.Payload, payload) || len(row.Pieces) != 2 || string(row.Pieces[0]) != "nested" || string(row.Pieces[1]) != "storage" {
			return fmt.Errorf("incorrect streamed row %d", row.ID)
		}
		if backing == nil {
			backing, nested = &row.Payload[0], &row.Pieces[0][0]
		} else if &row.Payload[0] != backing || &row.Pieces[0][0] != nested {
			return fmt.Errorf("grown storage replaced")
		}
		seen[row.ID] = true
	}
	if err := stream.Err(); err != nil {
		return err
	}
	if err := stream.Close(); err != nil {
		return err
	}
	worker.Close()
	if err := worker.Wait(ctx); err != nil {
		return err
	}
	if len(seen) != 3 || !bytes.Equal(row.Payload, payload) {
		return fmt.Errorf("incomplete stream or output lost on Close")
	}
	fmt.Println("3 rows; grown nested storage reused; worker admission and drain verified")
	return nil
}
