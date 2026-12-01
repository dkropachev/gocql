/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
/*
 * Content before git sha 34fdeebefcbf183ed7f916f931aa0586fdaa1b40
 * Copyright (c) 2016, The Gocql authors,
 * provided under the BSD-3-Clause License.
 * See the NOTICE file distributed with this work for additional information.
 */

package cql

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

var testsUUID = []struct {
	input   string
	variant int
	version int
}{
	{"b4f00409-cef8-4822-802c-deb20704c365", VariantIETF, 4},
	{"B4F00409-CEF8-4822-802C-DEB20704C365", VariantIETF, 4}, //Use capital letters
	{"f81d4fae-7dec-11d0-a765-00a0c91e6bf6", VariantIETF, 1},
	{"00000000-7dec-11d0-a765-00a0c91e6bf6", VariantIETF, 1},
	{"3051a8d7-aea7-1801-e0bf-bc539dd60cf3", VariantFuture, 1},
	{"3051a8d7-aea7-2801-e0bf-bc539dd60cf3", VariantFuture, 2},
	{"3051a8d7-aea7-3801-e0bf-bc539dd60cf3", VariantFuture, 3},
	{"3051a8d7-aea7-4801-e0bf-bc539dd60cf3", VariantFuture, 4},
	{"3051a8d7-aea7-3801-e0bf-bc539dd60cf3", VariantFuture, 5},
	{"d0e817e1-e4b1-1801-3fe6-b4b60ccecf9d", VariantNCSCompat, 0},
	{"d0e817e1-e4b1-1801-bfe6-b4b60ccecf9d", VariantIETF, 1},
	{"d0e817e1-e4b1-1801-dfe6-b4b60ccecf9d", VariantMicrosoft, 0},
	{"d0e817e1-e4b1-1801-ffe6-b4b60ccecf9d", VariantFuture, 0},
}

func TestUUID(t *testing.T) {
	t.Parallel()

	t.Run("String", func(t *testing.T) {
		t.Run("Nil", func(t *testing.T) {
			t.Parallel()

			var uuid UUID
			want, got := "00000000-0000-0000-0000-000000000000", uuid.String()
			if want != got {
				t.Fatalf("TestNil: expected %q got %q", want, got)
			}
		})
	})

	t.Run("ParseUUID", func(t *testing.T) {
		t.Run("Predefined", func(t *testing.T) {
			t.Parallel()

			for i := range testsUUID {
				uuid, err := ParseUUID(testsUUID[i].input)
				if err != nil {
					t.Errorf("ParseUUID #%d: %v", i, err)
					continue
				}

				if str := uuid.String(); str != strings.ToLower(testsUUID[i].input) {
					t.Errorf("String #%d: expected %q got %q", i, testsUUID[i].input, str)
					continue
				}

				if variant := uuid.Variant(); variant != testsUUID[i].variant {
					t.Errorf("Variant #%d: expected %d got %d", i, testsUUID[i].variant, variant)
				}

				if testsUUID[i].variant == VariantIETF {
					if version := uuid.Version(); version != testsUUID[i].version {
						t.Errorf("Version #%d: expected %d got %d", i, testsUUID[i].version, version)
					}
				}

				encoded, err := json.Marshal(uuid)
				if err != nil {
					t.Errorf("MarshalJSON #%d: %v", i, err)
				}
				expectedJson := `"` + strings.ToLower(testsUUID[i].input) + `"`
				if string(encoded) != expectedJson {
					t.Errorf("MarshalJSON #%d: expected %v got %v", i, expectedJson, string(encoded))
				}

				var unmarshaled UUID
				err = json.Unmarshal(encoded, &unmarshaled)
				if err != nil {
					t.Errorf("UnmarshalJSON #%d: %v", i, err)
				}
				if unmarshaled != uuid {
					t.Errorf("UnmarshalJSON #%d: expected %v got %v", i, uuid, unmarshaled)
				}
			}
		})

		t.Run("InvalidCharacter", func(t *testing.T) {
			t.Parallel()

			_, err := ParseUUID("z4f00409-cef8-4822-802c-deb20704c365")
			if v, ok := errors.AsType[*ValidationError](err); !ok || v.Field != "uuid" {
				t.Fatalf("expected invalid uuid error, got '%v' ", err)
			}
		})

		t.Run("InvalidLength", func(t *testing.T) {
			t.Parallel()

			_, err := ParseUUID("4f00")
			if v, ok := errors.AsType[*ValidationError](err); !ok || v.Field != "uuid" {
				t.Fatalf("expected invalid uuid error, got '%v' ", err)
			}

			_, err = UUIDFromBytes(newTimeUUID().Bytes()[:15])
			if err == nil || err.Error() != "gocql: invalid uuid: 15 bytes, want 16" {
				t.Fatalf("expected error '%v', got '%v'", "gocql: invalid uuid: 15 bytes, want 16", err)
			}
		})
	})

	t.Run("RandomUUID", func(t *testing.T) {
		t.Run("Valid", func(t *testing.T) {
			t.Parallel()

			for i := 0; i < 20; i++ {
				uuid, err := randomUUID()
				if err != nil {
					t.Errorf("RandomUUID: %v", err)
				}
				if variant := uuid.Variant(); variant != VariantIETF {
					t.Errorf("wrong variant. expected %d got %d", VariantIETF, variant)
				}
				if version := uuid.Version(); version != 4 {
					t.Errorf("wrong version. expected %d got %d", 4, version)
				}
			}
		})

		t.Run("TimeAccessorsOnRandom", func(t *testing.T) {
			t.Parallel()

			uuid, err := randomUUID()
			if err != nil {
				t.Fatalf("unexpected error %v", err)
			}

			if node := TimeUUID(uuid).Node(); node != [6]byte{} {
				t.Fatalf("expected the zero node, got %v", node)
			}

			if stamp := TimeUUID(uuid).Ticks(); stamp != 0 {
				t.Fatalf("expceted 0, got %v", stamp)
			}
			zeroT := time.Time{}
			if to := TimeUUID(uuid).Time(); to != zeroT {
				t.Fatalf("expected %v, got %v", zeroT, to)
			}
		})
	})

	t.Run("TimeUUIDFromTime", func(t *testing.T) {
		t.Parallel()

		date := time.Date(1982, 5, 5, 12, 34, 56, 400, time.UTC)
		uuid := TimeUUIDFromTime(date)

		if uuid.Time() != date {
			t.Errorf("embedded time incorrect. Expected %v got %v", date, uuid.Time())
		}
	})

	t.Run("TimeUUIDWith", func(t *testing.T) {
		t.Parallel()

		utcTime := time.Date(1982, 5, 5, 12, 34, 56, 400, time.UTC)
		ts := int64(utcTime.Unix()-timeBase)*10000000 + int64(utcTime.Nanosecond()/100)
		clockSeq := uint16(0x3FFF) // Max number of clock sequence.
		node := [6]byte{0, 1, 2, 3, 4, 5}
		uuid := TimeUUIDWith(utcTime, clockSeq, node)

		if got := uuid.Variant(); got != VariantIETF {
			t.Errorf("wrong variant. expected %d got %d", VariantIETF, got)
		}
		if got, want := uuid.Version(), 1; got != want {
			t.Errorf("wrong version. Expected %v got %v", want, got)
		}
		if got := uuid.Ticks(); got != int64(ts) {
			t.Errorf("wrong timestamp. Expected %v got %v", ts, got)
		}
		if got := uuid.Clock(); got != clockSeq {
			t.Errorf("wrong clock. expected %v got %v", clockSeq, got)
		}
		if got, want := uuid.Node(), node; got != want {
			t.Errorf("wrong node. expected %x, bot %x", want, got)
		}
	})

	t.Run("MustParseUUID", func(t *testing.T) {
		t.Run("Time", func(t *testing.T) {
			t.Parallel()

			uuid := MustParseUUID("486f3a88-775b-11e3-ae07-d231feb1dc81")
			if TimeUUID(uuid).Time() != time.Date(2014, 1, 7, 5, 19, 29, 222516000, time.UTC) {
				t.Errorf("Expected date of 1/7/2014 at 5:19:29.222516, got %v", TimeUUID(uuid).Time())
			}
		})
	})

	t.Run("NewTimeUUID", func(t *testing.T) {
		t.Parallel()

		var node [6]byte
		timestamp := int64(0)
		for i := 0; i < 20; i++ {
			uuid := newTimeUUID()

			if variant := uuid.Variant(); variant != VariantIETF {
				t.Errorf("wrong variant. expected %d got %d", VariantIETF, variant)
			}
			if version := uuid.Version(); version != 1 {
				t.Errorf("wrong version. expected %d got %d", 1, version)
			}

			if n := TimeUUID(uuid).Node(); n != node && i > 0 {
				t.Errorf("wrong node. expected %x, got %x", node, n)
			} else if i == 0 {
				node = n
			}

			ts := TimeUUID(uuid).Ticks()
			if ts < timestamp {
				t.Errorf("timestamps must grow: timestamp=%v ts=%v", timestamp, ts)
			}
			timestamp = ts
		}
	})

	t.Run("UnmarshalJSON", func(t *testing.T) {
		t.Parallel()

		var withHyphens, withoutHypens, tooLong UUID

		_ = json.Unmarshal([]byte(`"486f3a88-775b-11e3-ae07-d231feb1dc81"`), &withHyphens)
		if TimeUUID(withHyphens).Time().Truncate(time.Second) != time.Date(2014, 1, 7, 5, 19, 29, 0, time.UTC) {
			t.Errorf("Expected date of 1/7/2014 at 5:19:29, got %v", TimeUUID(withHyphens).Time())
		}

		_ = json.Unmarshal([]byte(`"486f3a88775b11e3ae07d231feb1dc81"`), &withoutHypens)
		if TimeUUID(withoutHypens).Time().Truncate(time.Second) != time.Date(2014, 1, 7, 5, 19, 29, 0, time.UTC) {
			t.Errorf("Expected date of 1/7/2014 at 5:19:29, got %v", TimeUUID(withoutHypens).Time())
		}

		err := json.Unmarshal([]byte(`"486f3a88-775b-11e3-ae07-d231feb1dc81486f3a88"`), &tooLong)
		if err == nil {
			t.Errorf("no error for invalid JSON UUID")
		}

	})

	t.Run("MarshalText", func(t *testing.T) {
		t.Parallel()

		u, err := ParseUUID("486f3a88-775b-11e3-ae07-d231feb1dc81")
		if err != nil {
			t.Fatal(err)
		}

		text, err := u.MarshalText()
		if err != nil {
			t.Fatal(err)
		}

		var u2 UUID
		if err := u2.UnmarshalText(text); err != nil {
			t.Fatal(err)
		}

		if u != u2 {
			t.Fatalf("uuids not equal after marshalling: before=%s after=%s", u, u2)
		}
	})

	t.Run("MinTimeUUID", func(t *testing.T) {
		t.Parallel()

		aTime := time.Now()
		minTimeUUID := minTimeUUID(aTime)

		ts := aTime.Unix()
		tsFromUUID := TimeUUID(minTimeUUID).Time().Unix()
		if ts != tsFromUUID {
			t.Errorf("timestamps are not equal: expected %d, got %d", ts, tsFromUUID)
		}

		clockFromUUID := TimeUUID(minTimeUUID).Clock()
		// clear two most significant bits, as they are used for IETF variant
		if minClock&0x3FFF != clockFromUUID {
			t.Errorf("clocks are not equal: expected %08b, got %08b", minClock&0x3FFF, clockFromUUID)
		}

		nodeFromUUID := TimeUUID(minTimeUUID).Node()
		if minNode != nodeFromUUID {
			t.Errorf("nodes are not equal: expected %08b, got %08b", minNode, nodeFromUUID)
		}
	})

	t.Run("MaxTimeUUID", func(t *testing.T) {
		t.Parallel()

		aTime := time.Now()
		maxTimeUUID := maxTimeUUID(aTime)

		ts := aTime.Unix()
		tsFromUUID := TimeUUID(maxTimeUUID).Time().Unix()
		if ts != tsFromUUID {
			t.Errorf("timestamps are not equal: expected %d, got %d", ts, tsFromUUID)
		}

		clockFromUUID := TimeUUID(maxTimeUUID).Clock()
		if maxClock&0x3FFF != clockFromUUID {
			t.Errorf("clocks are not equal: expected %08b, got %08b", maxClock&0x3FFF, clockFromUUID)
		}

		nodeFromUUID := TimeUUID(maxTimeUUID).Node()
		if maxNode != nodeFromUUID {
			t.Errorf("nodes are not equal:  expected %08b, got %08b", maxNode, nodeFromUUID)
		}
	})
}
