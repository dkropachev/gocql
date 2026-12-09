// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"reflect"
	"sync"
	"sync/atomic"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/internal/binding"
	implCluster "github.com/scylladb/gocql/v2/internal/cluster"
	"github.com/scylladb/gocql/v2/internal/codec"
	"github.com/scylladb/gocql/v2/internal/cqltype"
	"github.com/scylladb/gocql/v2/internal/model"
	routing "github.com/scylladb/gocql/v2/internal/routing"
	"github.com/scylladb/gocql/v2/internal/schemafence"
	"github.com/scylladb/gocql/v2/internal/transport"
	routing2 "github.com/scylladb/gocql/v2/routing"
)

type PrepareOptions struct {
	privateStorage PrepareOptionsStorage
	HostID         cql.Option[cql.UUID]
}
type PreparedInfo struct {
	Keyspace, Table     string
	PartitionKeyIndexes []int
	StatementKind       cql.StatementKind
}
type InternalHostPrepared struct {
	InternalResult                 *model.ResultSchemaIdentity
	InternalEpoch                  schemafence.InternalPreparedSchemaStamp
	InternalId, InternalMetadataID []byte
	InternalColumns                cql.Columns
	InternalRevision               uint64
	InternalGeneration             uint64
	InternalMetadataChanged        bool
}
type InternalPreparedState struct {
	InternalSession      *implCluster.Core
	view                 atomic.Pointer[preparedView]
	preparing            map[cql.UUID]*hostPrepareFlight
	InternalDependencies *schemafence.InternalPreparedDependencies
	// tabletPlacement caches where the statement's table is placed in the
	// snapshot it last routed by: its tablet placement, or else its token
	// ranges.
	tabletPlacement                     routing.InternalPlacementCache
	InternalStatement, InternalKeyspace string
	partitioner                         string
	InternalParameters, InternalColumns cql.Columns
	InternalInitialEpoch                schemafence.InternalPreparedSchemaStamp
	InternalInfo                        PreparedInfo
	conflictEpoch                       atomic.Uint64
	InternalMu                          sync.RWMutex
	conflictMu                          sync.Mutex
	conflictDirty                       atomic.Bool
	conflictRefresh                     atomic.Bool
	InternalProtocol                    uint8
	// hasCounter reports a counter parameter, computed once from
	// InternalParameters.
	hasCounter bool
}
type hostPrepareFlight struct {
	err      error
	done     chan struct{}
	previous *InternalHostPrepared
	result   *InternalHostPrepared
	epoch    schemafence.InternalPreparedSchemaStamp
	started  uint64
	waiters  atomic.Int32
}
type Prepared[P, R any] struct {
	privateStorage PreparedStorage[P, R]
}
type Bound[R any] struct {
	privateStorage BoundStorage[R]
}

// preparedStatement contains the transport preparation and parameter plan shared
// by buffered and streaming preparation. Result decoding is selected separately.
type preparedStatement[P any] struct {
	state   *InternalPreparedState
	params  cql.CompiledParams[P]
	columns cql.Columns
	kind    cql.StatementKind
	// serverKind is the kind the server reported: OrdinaryStatement or
	// ConditionalStatement from a ScyllaDB that flags lightweight
	// transactions, UnknownStatement from one that does not.
	serverKind cql.StatementKind
	idempotent bool
	// counterUpdate is the statement's cql.Statement.WithCounterUpdate.
	counterUpdate bool
}

func prepareStatement[P, R any](ctx context.Context, s *implCluster.Core, statement *binding.Statement[P, R], options PrepareOptions) (preparedStatement[P], error) {
	var empty preparedStatement[P]
	if ctx == nil || s == nil {
		return empty, cqltype.TypeValidation("prepare", "nil context or session")
	}
	if err := transport.ContextError(ctx); err != nil {
		return empty, err
	}
	if s.Closed() {
		return empty, cqlerr.ErrClosed
	}
	if options.HostID.Set && options.HostID.Value.IsZero() {
		return empty, cqltype.TypeValidation("prepare host", "empty UUID")
	}
	if options.privateStorage.InternalConnection != nil && !implCluster.InternalConnectionOwnedBy(options.privateStorage.InternalConnection, s) {
		return empty, cqltype.TypeValidation("prepare connection", "connection belongs to another session")
	}
	if err := binding.ValidateStatement(statement); err != nil {
		return empty, err
	}
	rt := InternalRuntimeFor(s)
	keyspace := implCluster.SessionData(s).InternalCfg.Keyspace
	state, err := rt.prepareTyped(ctx, statement.CQL, keyspace, options)
	if err != nil {
		return empty, err
	}
	state.InternalMu.RLock()
	parameters, columns := state.InternalParameters, state.InternalColumns
	confirmedKind := state.InternalInfo.StatementKind
	state.InternalMu.RUnlock()
	plan, err := codec.CompileParams(statement.Params, parameters)
	if err != nil {
		return empty, err
	}
	// The server names a ? marker after its column, so a named mapping
	// would bind one field to two markers the statement never named alike.
	if !binding.InternalNamedMarkers(statement.CQL) {
		if err := codec.CheckRepeatedMarkers(statement.Params, parameters); err != nil {
			return empty, err
		}
	}
	// ValidateStatement resolved statement.Kind; a server that flags a
	// lightweight transaction, as ScyllaDB does, overrides an ordinary one.
	kind := statement.Kind
	if confirmedKind == cql.ConditionalStatement {
		kind = confirmedKind
	}
	if statement.SelectBuilt {
		check := binding.CheckSelectBuilt(statement.CQL, kind)
		if statement.Declared {
			check = binding.CheckSelectBuiltDeclared(kind)
		}
		if check != nil {
			return empty, check
		}
	}
	return preparedStatement[P]{state: state, params: plan, columns: columns, kind: kind, serverKind: confirmedKind, idempotent: statement.Idempotent, counterUpdate: statement.CounterUpdate}, nil
}

func Prepare[P, R any](ctx context.Context, s *implCluster.Core, statement binding.Statement[P, R], options PrepareOptions) (*Prepared[P, R], error) {
	given := statement
	prepared, err := prepareStatement(ctx, s, &statement, options)
	if err != nil {
		return nil, err
	}
	state, plan, columns := prepared.state, prepared.params, prepared.columns
	kind := prepared.kind
	var rows cql.CompiledRow[R]
	// Cassandra omits conditional result metadata from PREPARE. Conditional
	// statements therefore defer absent result shapes until EXECUTE, except
	// for a CASRows decoder's [applied] column, checked below;
	// actual metadata still selects and validates the plan before any row output.
	// A confirmed ordinary statement keeps eager zero-column validation.
	// ScyllaDB does return conditional result metadata; a conditional
	// statement's plan still compiles at EXECUTE when it does not fit here,
	// as on Cassandra, so Exec rejects it with a ValidationError instead of
	// Prepare failing on the [applied] column.
	if columns.Len() != 0 || kind == cql.OrdinaryStatement {
		rows, err = codec.CompileRow(statement.Rows, columns)
		if err != nil && kind != cql.ConditionalStatement {
			return nil, err
		}
	}
	// A CASRows decoder still needs the CAS shape, a leading boolean
	// [applied] column, wherever PREPARE already tells what EXECUTE returns:
	// metadata that is there, or a server that reports the statement is not
	// a lightweight transaction, whose result has no [applied] column at
	// all. Only the existing row's columns, which differ between outcomes,
	// wait for EXECUTE.
	if codec.ConditionalRows(statement.Rows) && (columns.Len() != 0 || prepared.serverKind == cql.OrdinaryStatement) {
		if _, err := codec.CompileRow(codec.CASApplied, columns); err != nil {
			return nil, err
		}
	}
	return func() *Prepared[P, R] {
		opaqueStorageValue := new(Prepared[P, R])
		opaqueStorageValue.privateStorage.kind = kind
		opaqueStorageValue.privateStorage.statement = &given
		opaqueStorageValue.privateStorage.idempotent = prepared.idempotent
		opaqueStorageValue.privateStorage.counterUpdate = prepared.counterUpdate
		opaqueStorageValue.privateStorage.InternalState = state
		opaqueStorageValue.privateStorage.params = plan
		opaqueStorageValue.privateStorage.rows = statement.Rows
		opaqueStorageValue.privateStorage.plans = &InternalResultPlanCache[R]{columns: columns, plan: rows}
		return opaqueStorageValue
	}(), nil
}

func (p *Prepared[P, R]) BindMarkers() cql.Columns {
	if p == nil || p.privateStorage.InternalState == nil {
		return cql.Columns{}
	}
	p.privateStorage.InternalState.InternalMu.RLock()
	defer p.privateStorage.InternalState.InternalMu.RUnlock()
	return p.privateStorage.InternalState.InternalParameters
}
func (p *Prepared[P, R]) Columns() cql.Columns {
	if p == nil || p.privateStorage.InternalState == nil {
		return cql.Columns{}
	}
	p.privateStorage.InternalState.InternalMu.RLock()
	defer p.privateStorage.InternalState.InternalMu.RUnlock()
	return p.privateStorage.InternalState.InternalColumns
}

// Statement returns a copy of the statement p was prepared from, or the zero
// statement when p has none.
func (p *Prepared[P, R]) Statement() cql.Statement[P, R] {
	if p == nil || p.privateStorage.statement == nil {
		return cql.Statement[P, R]{}
	}
	return binding.ToPublic(p.privateStorage.statement)
}

func (p *Prepared[P, R]) Info() PreparedInfo {
	if p == nil || p.privateStorage.InternalState == nil {
		return PreparedInfo{}
	}
	p.privateStorage.InternalState.InternalMu.RLock()
	defer p.privateStorage.InternalState.InternalMu.RUnlock()
	v := p.privateStorage.InternalState.InternalInfo
	v.StatementKind = p.privateStorage.kind
	v.PartitionKeyIndexes = append([]int(nil), v.PartitionKeyIndexes...)
	return v
}

// ServerKind returns the kind the server reported when it prepared p's
// statement: OrdinaryStatement or ConditionalStatement from a server that
// flags lightweight transactions, as ScyllaDB does, and UnknownStatement from
// one that does not, which leaves the kind to the driver.
func (p *Prepared[P, R]) ServerKind() cql.StatementKind {
	if p == nil || p.privateStorage.InternalState == nil {
		return cql.UnknownStatement
	}
	p.privateStorage.InternalState.InternalMu.RLock()
	defer p.privateStorage.InternalState.InternalMu.RUnlock()
	return p.privateStorage.InternalState.InternalInfo.StatementKind
}
func BindBorrowed[P, R any](p *Prepared[P, R], value P) (*Bound[R], error) {
	return bindPrepared(p, value, false)
}
func BindOwned[P, R any](p *Prepared[P, R], value P) (*Bound[R], error) {
	return bindPrepared(p, value, true)
}
func bindPrepared[P, R any](p *Prepared[P, R], value P, owned bool) (*Bound[R], error) {
	if p == nil || p.privateStorage.InternalState == nil {
		return nil, cqltype.TypeValidation("prepared", "nil handle")
	}
	p.privateStorage.InternalState.InternalMu.RLock()
	columns := p.privateStorage.InternalState.InternalParameters
	info := p.privateStorage.InternalState.InternalInfo
	statement, keyspace := p.privateStorage.InternalState.InternalStatement, p.privateStorage.InternalState.InternalKeyspace
	p.privateStorage.InternalState.InternalMu.RUnlock()
	allowUnset := true
	values, err := binding.InternalEncodeParameters(p.privateStorage.params, columns, value, owned, allowUnset)
	if err != nil {
		return nil, err
	}
	token, err := routing.InternalComputeRoutingToken(values.Cells, info.PartitionKeyIndexes, p.privateStorage.InternalState.InternalSession.CapturedRoutingPartitioner(p.privateStorage.InternalState.partitioner))
	if err != nil {
		return nil, err
	}
	return func() *Bound[R] {
		opaqueStorageValuex := new(Bound[R])
		opaqueStorageValuex.privateStorage.InternalRequest = InternalExecutionRequest{statement: statement, keyspace: keyspace, InternalSource: preparedSource{state: p.privateStorage.InternalState}, InternalValues: values, InternalOwner: InternalNewInputOwner(), routing: routing2.Info{Keyspace: info.Keyspace, Table: info.Table, Token: token, StatementKind: p.privateStorage.kind}, hasCounter: p.privateStorage.InternalState.hasCounter || p.privateStorage.counterUpdate, idempotent: p.privateStorage.idempotent}
		opaqueStorageValuex.privateStorage.InternalRows = p.privateStorage.rows
		opaqueStorageValuex.privateStorage.plans = p.privateStorage.plans
		return opaqueStorageValuex
	}(), nil
}
func BindUnpreparedBorrowed[P, R any](s binding.Statement[P, R], columns cql.Columns, value P) (*Bound[R], error) {
	return bindUnprepared(s, columns, value, false)
}
func BindUnpreparedOwned[P, R any](s binding.Statement[P, R], columns cql.Columns, value P) (*Bound[R], error) {
	return bindUnprepared(s, columns, value, true)
}
func bindUnprepared[P, R any](s binding.Statement[P, R], columns cql.Columns, value P, owned bool) (*Bound[R], error) {
	if err := binding.ValidateStatement(&s); err != nil {
		return nil, err
	}
	plan, err := codec.CompileParams(s.Params, columns)
	if err != nil {
		return nil, err
	}
	values, err := binding.InternalEncodeParameters(plan, columns, value, owned, true)
	if err != nil {
		return nil, err
	}
	kind := s.Kind
	return func() *Bound[R] {
		opaqueStorageValuexx := new(Bound[R])
		opaqueStorageValuexx.privateStorage.InternalRequest = InternalExecutionRequest{statement: s.CQL, InternalSource: cqlText{}, InternalValues: values, InternalOwner: InternalNewInputOwner(), routing: routing2.Info{StatementKind: kind}, hasCounter: s.CounterUpdate || hasCounterColumn(columns), idempotent: s.Idempotent}
		opaqueStorageValuexx.privateStorage.InternalRows = s.Rows
		opaqueStorageValuexx.privateStorage.plans = &InternalResultPlanCache[R]{}
		return opaqueStorageValuexx
	}(), nil
}

func (b *Bound[R]) Close() {
	if b != nil && b.privateStorage.InternalRequest.InternalOwner != nil {
		b.privateStorage.InternalRequest.InternalOwner.InternalClose()
	}
}
func (b *Bound[R]) Wait(ctx context.Context) error {
	if b == nil || b.privateStorage.InternalRequest.InternalOwner == nil {
		return cqltype.TypeValidation("binding", "nil binding")
	}
	if ctx == nil {
		return cqltype.TypeValidation("context", "nil context")
	}
	return b.privateStorage.InternalRequest.InternalOwner.InternalWait(ctx)
}
func (b *Bound[R]) Routing() routing2.Info {
	if b == nil {
		return routing2.Info{}
	}
	return b.privateStorage.InternalRequest.routing
}

type PrepareOptionsStorage struct {
	InternalConnection *transport.Conn
}

type PreparedStorage[P, R any] struct {
	params        cql.CompiledParams[P]
	rows          cql.RowDecoder[R]
	poolErr       error
	InternalState *InternalPreparedState
	plans         *InternalResultPlanCache[R]
	pool          *queryPool[P, R]
	// statement is the statement as Prepare was given it, nil for the
	// prepared half of a PreparedStream.
	statement *binding.Statement[P, R]
	// root is the Prepared a view made by With shares its pool with, nil
	// for a Prepared that owns its pool.
	root *Prepared[P, R]
	// defaults are the options of a view's calls made without options.
	defaults CompiledOptions
	// defaultsErr is why defaults cannot run the statement, as the
	// constructors that send nothing return it: a cql.ValidationError, not
	// wrapped. Every call of the view fails with it inside a not-executed
	// ExecutionError; see viewSpeculationError.
	defaultsErr error
	// layers caches call options laid over defaults.
	layers   layerCache
	poolOnce sync.Once
	// kind is the kind executions run as, resolved at Prepare.
	kind cql.StatementKind
	// idempotent is the statement's cql.Statement.Idempotent.
	idempotent bool
	// counterUpdate is the statement's cql.Statement.WithCounterUpdate: it makes
	// the statement a counter write whatever its prepare metadata shows.
	counterUpdate bool
}

// With returns a view of p that shares its preparation and its pool of
// queries, and whose calls use defaults laid over p's own defaults field by
// field: the options a call passes are laid over them the same way. On a
// Prepared that is not a view, p's defaults are zero, so the view's are
// defaults as they are. A view of a view whose DefaultsError is set keeps
// that error and ignores defaults.
func (p *Prepared[P, R]) With(defaults CompiledOptions) *Prepared[P, R] {
	if p == nil {
		return nil
	}
	root := p
	if p.privateStorage.root != nil {
		root = p.privateStorage.root
	}
	s := &p.privateStorage
	v := new(Prepared[P, R])
	v.privateStorage = PreparedStorage[P, R]{params: s.params, rows: s.rows, InternalState: s.InternalState, plans: s.plans, kind: s.kind, idempotent: s.idempotent, counterUpdate: s.counterUpdate, statement: s.statement, root: root, defaults: s.defaults}
	if s.defaultsErr != nil {
		v.privateStorage.defaultsErr = s.defaultsErr
		return v
	}
	layered, err := composeOptions(s.defaults, defaults)
	v.privateStorage.defaults = layered
	switch {
	case err != nil:
		v.privateStorage.defaultsErr = err
	case s.InternalState != nil:
		if err := defaults.sessionError(InternalRuntimeFor(s.InternalState.InternalSession)); err != nil {
			v.privateStorage.defaultsErr = err
			return v
		}
		v.privateStorage.defaultsErr = viewSpeculationError(s.InternalState.InternalSession, layered, s.kind, s.idempotent)
	}
	return v
}

// WithValues returns p.With of values compiled on p's session, as
// Session.CompileOptions compiles them. A values error, such as the public
// form's conversion failed with, or a compile error makes a view whose
// DefaultsError is that error, unless p's own DefaultsError is set, which
// the view keeps.
func (p *Prepared[P, R]) WithValues(values Options, err error) *Prepared[P, R] {
	if p == nil {
		return nil
	}
	var compiled CompiledOptions
	if err == nil && p.privateStorage.defaultsErr == nil {
		compiled, err = compileValues(p.privateStorage.InternalState, values)
	}
	if err == nil {
		return p.With(compiled)
	}
	v := p.With(CompiledOptions{})
	if v.privateStorage.defaultsErr == nil {
		v.privateStorage.defaultsErr = err
	}
	return v
}

// compileValues compiles values on the session of state, or without a
// session for the zero Prepared, whose calls fail anyway.
func compileValues(state *InternalPreparedState, values Options) (CompiledOptions, error) {
	if state == nil || state.InternalSession == nil {
		if reflect.ValueOf(&values).Elem().IsZero() {
			return CompiledOptions{}, nil
		}
		return NewCompiledOptions(nil, values)
	}
	return InternalCompileOptions(state.InternalSession, values)
}

// DefaultsError returns why the defaults given to With cannot run the
// statement, or nil: Worker and Routing return it as it is, and every call
// of the view fails with it inside a not-executed ExecutionError.
func (p *Prepared[P, R]) DefaultsError() error {
	if p == nil {
		return nil
	}
	return p.privateStorage.defaultsErr
}

// viewSpeculationError returns the cql.ValidationError of defaults whose
// execopt.Options.SpeculationPolicy names a policy for a statement of kind that cannot
// speculate: a conditional statement, or one not idempotent by the defaults'
// Idempotent, else the statement's, else the profile's. Speculation that
// comes from a profile is not checked: a profile serves many statements, and
// each execution reports its skip in cql.Result.SpeculationSkipped.
func viewSpeculationError(s *implCluster.Core, defaults CompiledOptions, kind cql.StatementKind, idempotent bool) error {
	if defaults.p == nil || defaults.values().Speculation == nil || s == nil {
		return nil
	}
	var scratch InternalResolvedOptions
	resolved := defaults.resolve(InternalRuntimeFor(s), &scratch)
	if resolved.InternalProfile.Speculation == nil { // retry.NoSpeculation
		return nil
	}
	if o := resolved.InternalOptions.Idempotent; o.Set {
		idempotent = o.Value
	} else if !idempotent {
		idempotent = resolved.InternalProfile.Idempotent && kind != cql.ConditionalStatement
	}
	if skip := speculationSkip(kind, idempotent); skip != cql.SpeculationNotSkipped {
		return cqltype.TypeValidation("speculation", "the statement cannot speculate: it is %v", skip)
	}
	return nil
}

// Defaults returns the options p's calls use when they are passed none: those
// given to With, or the zero CompiledOptions.
func (p *Prepared[P, R]) Defaults() CompiledOptions {
	if p == nil {
		return CompiledOptions{}
	}
	return p.privateStorage.defaults
}

// callOptions returns the options of a call passed options: those laid over
// p's defaults field by field, or p's defaults when they are zero.
func (p *Prepared[P, R]) callOptions(options CompiledOptions) (CompiledOptions, error) {
	if err := p.privateStorage.defaultsErr; err != nil {
		return CompiledOptions{}, notSent(err)
	}
	if options.p == nil {
		return p.privateStorage.defaults, nil
	}
	if p.privateStorage.defaults.p == nil {
		return options, nil
	}
	return p.privateStorage.layers.layered(p.privateStorage.defaults, options)
}

type BoundStorage[R any] struct {
	InternalRows    cql.RowDecoder[R]
	plans           *InternalResultPlanCache[R]
	rows            *rowsHolder[R] // a reusable query's iterator storage
	InternalRequest InternalExecutionRequest
}
