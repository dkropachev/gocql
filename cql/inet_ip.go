// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"net"
	"net/netip"
)

// IPCodec maps inet to net.IP, the default codec of net.IP struct
// fields, which therefore map an inet column and not a blob. A nil net.IP
// encodes NULL and NULL decodes to nil; an IPv4 address, in its 4-byte or
// 16-byte form, encodes as 4 bytes, and any other length than 4 or 16 fails.
// A decoded net.IP is a new 4- or 16-byte slice. AddrCodec maps
// netip.Addr, which does not allocate.
var IPCodec Codec[net.IP] = inetIPCodec{}

type inetIPCodec struct{}

// checkInetIP accepts inet, failing with IPCodec's type error.
func checkInetIP(t DataType) error {
	if t.Kind() != KindInet {
		return codecTypeError("IPCodec", []Kind{KindInet}, t)
	}
	return nil
}

func (inetIPCodec) CheckType(t DataType) error {
	perfCheckType()
	return checkInetIP(t)
}

func (inetIPCodec) Encode(w *ValueWriter, v net.IP) error {
	if err := checkInetIP(w.Type()); err != nil {
		return err
	}
	if v == nil {
		return w.Null()
	}
	addr, err := inetIPAddr(v)
	if err != nil {
		return err
	}
	return encodeInet(w, addr)
}

// inetIPAddr converts v to the netip.Addr AddrCodec encodes.
func inetIPAddr(v net.IP) (netip.Addr, error) {
	if v4 := v.To4(); v4 != nil {
		return netip.AddrFrom4([4]byte(v4)), nil
	}
	if len(v) != net.IPv6len {
		return netip.Addr{}, typeValidation("inet", "net.IP has %d bytes, not 4 or 16", len(v))
	}
	return netip.AddrFrom16([16]byte(v)), nil
}

func (c inetIPCodec) Decode(r ValueReader) (net.IP, error) {
	if err := checkInetIP(r.Type()); err != nil {
		return nil, err
	}
	if r.err == nil && r.state == CellNull {
		return nil, checkBytesAlive(r.Bytes())
	}
	addr, err := AddrCodec.Decode(r)
	if err != nil {
		return nil, err
	}
	return net.IP(addr.AsSlice()), nil
}

// DecodeNull returns nil.
func (c inetIPCodec) DecodeNull(t DataType) (net.IP, error) { return c.Decode(nullReader(t)) }

// Clone copies v, keeping nil.
func (inetIPCodec) Clone(v net.IP) net.IP {
	if v == nil {
		return nil
	}
	return append(net.IP{}, v...)
}

func (c inetIPCodec) compileValueDecoder(t DataType) (Decoder[net.IP], error) {
	if err := c.CheckType(t); err != nil {
		return nil, err
	}
	return c, nil
}

func (c inetIPCodec) fieldCodec() derived { return deriveCodec[net.IP](c) }

// StreamIP decodes inet into a newly allocated net.IP, as IPCodec
// does: NULL decodes to nil.
var StreamIP StreamDecoder[net.IP] = streamInetIPCodec{}

type streamInetIPCodec struct{}
type streamInetIPPlan struct {
	typ  DataType
	base CompiledStreamValue[netip.Addr]
}

func (streamInetIPCodec) Compile(t DataType) (CompiledStreamValue[net.IP], error) {
	p, err := StreamAddr.Compile(t)
	if err != nil {
		return nil, err
	}
	return streamInetIPPlan{typ: t, base: p}, nil
}
func (streamInetIPCodec) Reset(dst *net.IP) {
	if dst != nil {
		*dst = nil
	}
}
func (streamInetIPPlan) Reset(dst *net.IP) {
	if dst != nil {
		*dst = nil
	}
}
func (p streamInetIPPlan) DecodeInto(r *StreamValueReader, dst *net.IP) error {
	if dst == nil {
		return r.fail(typeValidation("destination", "nil net.IP destination"))
	}
	if err := r.check(); err != nil {
		return err
	}
	*dst = nil
	if r.state == CellNull {
		return r.RequireEnd()
	}
	var addr netip.Addr
	if err := p.base.DecodeInto(r, &addr); err != nil {
		return err
	}
	*dst = net.IP(addr.AsSlice())
	return nil
}
