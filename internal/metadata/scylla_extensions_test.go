/*
 * Copyright (C) 2026 ScyllaDB
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package metadata

import (
	"encoding/binary"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/metadata"
)

// le32 is the little-endian length prefix of ScyllaDB's IDL serialization.
func le32(v uint32) []byte { return binary.LittleEndian.AppendUint32(nil, v) }

// scyllaMapBlob serializes kv, in order, as ScyllaDB stores a map<text,
// text> schema extension.
func scyllaMapBlob(kv ...[2]string) []byte {
	blob := le32(uint32(len(kv)))
	for _, e := range kv {
		blob = append(blob, le32(uint32(len(e[0])))...)
		blob = append(blob, e[0]...)
		blob = append(blob, le32(uint32(len(e[1])))...)
		blob = append(blob, e[1]...)
	}
	return blob
}

func TestDecodeScyllaStringMap(t *testing.T) {
	t.Parallel()
	t.Run("AcceptsWellFormed", func(t *testing.T) {
		got, err := decodeScyllaStringMap(scyllaMapBlob([2]string{"cipher_algorithm", "AES/ECB/PKCS5Padding"}, [2]string{"secret_key_strength", "128"}))
		if err != nil {
			t.Fatal(err)
		}
		want := map[string]string{"cipher_algorithm": "AES/ECB/PKCS5Padding", "secret_key_strength": "128"}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("decoded blob differs (-want +got):\n%s", diff)
		}
	})
	// The recording is a scylla_encryption_options extension a ScyllaDB
	// Enterprise server stored.
	t.Run("Golden", func(t *testing.T) {
		blob, err := os.ReadFile("testdata/scylla_encryption_options.bin")
		if err != nil {
			t.Fatal(err)
		}
		got, err := decodeScyllaStringMap(blob)
		if err != nil {
			t.Fatal(err)
		}
		want := map[string]string{
			"cipher_algorithm":    "AES/ECB/PKCS5Padding",
			"secret_key_strength": "128",
			"key_provider":        "LocalFileSystemKeyProviderFactory",
			"secret_key_file":     "/etc/scylla/encryption_keys/data_encryption_keys",
		}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("decoded blob differs from the golden (-want +got):\n%s", diff)
		}
		lit := encryptionOptionsToCQL(got)
		const wantLit = `{'cipher_algorithm': 'AES/ECB/PKCS5Padding', 'key_provider': 'LocalFileSystemKeyProviderFactory', 'secret_key_file': '/etc/scylla/encryption_keys/data_encryption_keys', 'secret_key_strength': 128}`
		if lit != wantLit {
			t.Errorf("literal %s, want %s", lit, wantLit)
		}
	})
	// Each of these used to panic with a slice-bounds error on a blob the
	// server supplied.
	t.Run("RejectsShortBlobs", func(t *testing.T) {
		concat := func(parts ...[]byte) []byte {
			var out []byte
			for _, p := range parts {
				out = append(out, p...)
			}
			return out
		}
		for _, tc := range []struct {
			name    string
			blob    []byte
			wantErr string
		}{
			{name: "no blob at all", blob: nil},
			{name: "shorter than the entry count", blob: []byte{1, 2}},
			{name: "an entry count and nothing else", blob: le32(1)},
			{name: "a key length past the end", blob: concat(le32(1), le32(100))},
			{name: "a key that stops short", blob: concat(le32(1), le32(10), []byte("abc"))},
			{name: "a key but no value length", blob: concat(le32(1), le32(3), []byte("abc"))},
			{name: "a value length past the end", blob: concat(le32(1), le32(3), []byte("abc"), le32(100))},
			{name: "a value that stops short", blob: concat(le32(1), le32(3), []byte("abc"), le32(10), []byte("xy"))},
			// It has to be rejected before it reaches make().
			{name: "an entry count larger than the blob", blob: concat(le32(1<<30), le32(3), []byte("abc")), wantErr: "claims 1073741824 entries"},
		} {
			_, err := decodeScyllaStringMap(tc.blob)
			if err == nil {
				t.Errorf("%s: no error", tc.name)
			} else if tc.wantErr != "" && !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("%s: %q, want it to mention %q", tc.name, err, tc.wantErr)
			}
		}
	})
	t.Run("QuotesInLiteral", func(t *testing.T) {
		got := encryptionOptionsToCQL(map[string]string{"cipher_algorithm": `a"b it's`, "secret_key_strength": "x"})
		const want = `{'cipher_algorithm': 'a"b it''s', 'secret_key_strength': 'x'}`
		if got != want {
			t.Errorf("literal %s, want %s", got, want)
		}
	})
}

// TestApplyV2ScyllaExtensions checks that the loader reads the options
// ScyllaDB stores as schema extensions, and leaves unreadable ones out.
func TestApplyV2ScyllaExtensions(t *testing.T) {
	t.Parallel()
	enc, err := os.ReadFile("testdata/scylla_encryption_options.bin")
	if err != nil {
		t.Fatal(err)
	}
	extensions := map[string][]byte{
		"tombstone_gc":              scyllaMapBlob([2]string{"mode", "timeout"}, [2]string{"propagation_delay_in_seconds", "3600"}),
		"per_partition_rate_limit":  scyllaMapBlob([2]string{"max_writes_per_second", "100"}),
		"paxos_grace_seconds":       le32(864000),
		"scylla_encryption_options": enc,
		"unknown":                   []byte("x"),
	}
	var opts metadata.TableOptions
	applyV2ScyllaExtensions(&opts, extensions)
	want := metadata.TableOptions{
		TombstoneGC:           map[string]string{"mode": "timeout", "propagation_delay_in_seconds": "3600"},
		PerPartitionRateLimit: map[string]string{"max_writes_per_second": "100"},
		PaxosGrace:            cql.Option[time.Duration]{Value: 864000 * time.Second, Set: true},
		Other:                 map[string]string{"scylla_encryption_options": `{'cipher_algorithm': 'AES/ECB/PKCS5Padding', 'key_provider': 'LocalFileSystemKeyProviderFactory', 'secret_key_file': '/etc/scylla/encryption_keys/data_encryption_keys', 'secret_key_strength': 128}`},
	}
	if diff := cmp.Diff(want, opts); diff != "" {
		t.Errorf("options differ (-want +got):\n%s", diff)
	}

	var corrupt metadata.TableOptions
	applyV2ScyllaExtensions(&corrupt, map[string][]byte{"tombstone_gc": {1}, "paxos_grace_seconds": {1, 2}, "scylla_encryption_options": le32(5)})
	if diff := cmp.Diff(metadata.TableOptions{}, corrupt); diff != "" {
		t.Errorf("corrupt extensions were read (-want +got):\n%s", diff)
	}

	for _, tc := range []struct {
		ext  map[string][]byte
		want cql.Option[bool]
	}{
		{nil, cql.Option[bool]{}},
		{map[string][]byte{"scylla_tags": scyllaMapBlob([2]string{"system:synchronous_view_updates", "true"})}, cql.Option[bool]{Value: true, Set: true}},
		{map[string][]byte{"scylla_tags": scyllaMapBlob([2]string{"system:synchronous_view_updates", "false"}, [2]string{"other", "x"})}, cql.Option[bool]{Set: true}},
		{map[string][]byte{"scylla_tags": scyllaMapBlob([2]string{"other", "x"})}, cql.Option[bool]{}},
		{map[string][]byte{"scylla_tags": {9}}, cql.Option[bool]{}},
	} {
		if got := v2SynchronousUpdates(tc.ext); got != tc.want {
			t.Errorf("v2SynchronousUpdates(%v) = %v, want %v", tc.ext, got, tc.want)
		}
	}
}
