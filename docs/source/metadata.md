# Schema metadata

The session keeps the cluster's topology and schema in an immutable
`*metadata.Snapshot`. `Session.Metadata` returns the current one; the
session publishes a new one whenever the topology or the schema changes,
and leaves the snapshots it handed out as they were.

## Browsing the schema

A snapshot lists names without copying the schema, and its lookups return
the caller's private copy of one object:

```go
m := session.Metadata()
for _, name := range m.TableNames("app") { // sorted
	table, ok := m.Table("app", name)
	if !ok {
		continue
	}
	fmt.Println(name, len(table.Columns), "columns")
}
```

`KeyspaceNames`, `TableNames`, `ViewNames`, `TypeNames`, `IndexNames`,
`FunctionSignatures` and `AggregateSignatures` list a keyspace's objects.
`Table`, `View`, `Type`, `Index`, `Function` and `Aggregate` copy one of
them, `TableViews` and `TableIndexes` copy those of one table, `Replication`
copies a keyspace's replication alone, and `Keyspace` copies the whole
keyspace. `ColumnType` returns a column's `cql.DataType` with user-defined
types resolved, and `metadata.Keyspace.ParseType` parses any schema type of
a keyspace.

Functions and aggregates are overloaded, so they are keyed by signature, the
name and the argument types without the spaces outside quoted names, such
as `add(int,int)`. `Function(ks, name, argTypes...)` finds one overload,
whatever the spaces in the types, `Snapshot.FunctionsNamed(ks, name)` and
`metadata.Keyspace.FunctionsNamed` list them all (`AggregatesNamed` for
aggregates), and `metadata.Function.Signature` and
`metadata.Aggregate.Signature` return the key. `metadata.Signature(name,
argTypes...)` builds one, as from a function Schema event's `Object` and
`ArgumentTypes`, and `Snapshot.FunctionBySignature(ks, sig)` and
`AggregateBySignature` find the overload a signature, such as one
`FunctionSignatures` lists, names. `metadata.Keyspace.Equal` and
`SameSchema` match functions and aggregates by `Signature`, so a keyspace
built by hand under other keys compares as the driver's would.

`SameSchema` compares structure: it ignores table and view IDs and schema
versions, and the `Keyspace` field of every object, which names the keyspace
holding it, so the same table in keyspaces of other names matches.
`metadata.Diff(a, b, metadata.DiffOptions{})` lists what differs between two
keyspaces: each created, dropped or changed object, with the fields that
changed. `DiffOptions` leaves out the keyspace name (`IgnoreKeyspaceName`),
table and view options (`IgnoreOptions`) and raw extensions
(`IgnoreExtensions`):

```go
before, _ := session.Metadata().Keyspace("app") // kept from before the change
after, _ := session.Metadata().Keyspace("app")
for _, d := range metadata.Diff(before, after, metadata.DiffOptions{IgnoreOptions: true}) {
	fmt.Println(d.Op, d.ObjectKind, d.Object, d.Fields) // CHANGED TABLE events [Columns[body]]
}
```

`Snapshot.ParseType(ks, schemaType)` parses any schema type of a keyspace,
such as a field type of a user-defined type or a function argument type,
without copying the keyspace.

`Keyspace.ToCQL` and the `ToCQL` of each object build the statements that
recreate it; on ScyllaDB, `Keyspace.ServerCQL` returns the server's own
`DESCRIBE KEYSPACE` output.

## Names

Lookups take the server's internal names, as `system_schema` stores them.
An unquoted CQL identifier is folded to lower case and a quoted one keeps
its case, so a table created as `CREATE TABLE app.Events` is `events`, and
one created as `CREATE TABLE app."Events"` is `Events`. `metadata.Name`
converts a CQL identifier to its internal name, and `metadata.Ident` turns
an internal name back into an identifier, quoted only when it must be:

```go
table, ok := session.Metadata().Table("app", metadata.Name(`"Events"`)) // looks up Events
```

`config.Metadata.Keyspaces` and `event.Filter.Keyspace` take internal names
too. `config.Builder.Build` and `Session.Subscribe` reject a name
with a character no keyspace name has, anything but ASCII letters, digits
and underscores, such as a quoted identifier.

## Modes

`config.Metadata.Mode` chooses how much schema the session loads:

| Mode | Loads | Routing |
| --- | --- | --- |
| `metadata.ModeFull`, the default | every keyspace with its tables, views, types, functions, aggregates and indexes | token- and tablet-aware |
| `metadata.ModeReplication` | keyspaces and their replication, without what they hold | token-aware for vnode keyspaces; a tablet keyspace's tables are not routed to their replicas |
| `metadata.ModeNone` | no schema | by locality only |

`config.Metadata.Keyspaces` narrows the schema the session loads to some
keyspaces; `Build` adds the session keyspace (`WithKeyspace`) to a non-empty
list, so its tables still route to their replicas. A lookup that reports false therefore cannot by itself tell an
object that does not exist from one the session does not load.
`Snapshot.Coverage(ks)` tells how much of a keyspace the session loads,
whether or not it exists: `metadata.CoverageNone` under `ModeNone` or for a
keyspace `config.Metadata.Keyspaces` leaves out, `metadata.CoverageReplication`
under `ModeReplication`, and `metadata.CoverageFull` under `ModeFull`. Above
`CoverageNone`, `Snapshot.Replication(ks)` reports whether the keyspace
exists, and under `CoverageFull` a failed `Table` lookup in a keyspace that
exists means the table did not exist when the snapshot was taken:

```go
m := session.Metadata()
if m.Coverage("app") == metadata.CoverageFull {
	if _, ok := m.Replication("app"); !ok {
		// no such keyspace
	} else if _, ok := m.Table("app", "events"); !ok {
		// no such table
	}
}
```

## Snapshot versus live state

A snapshot is the session's view when it was published, not the cluster's
at the time it is read. Keep a snapshot for a set of lookups that must agree
with each other, and call `Session.Metadata` again for fresh state. Each
published snapshot has a larger `Generation`.

Some values are read when the snapshot is built and are not followed after:
`metadata.HostSnapshot.SchemaVersion` is the version a host reported with
the topology, stale after a schema change, and
`Session.AwaitSchemaAgreement` returns the version the hosts agree on now.

## Following changes

`Session.Subscribe` delivers events: schema changes, nodes joining, leaving,
going up or down, and the session's pools connecting or going down.
Subscribe first and read the snapshot after, so that no change falls between
the two:

```go
sub, err := session.Subscribe(event.Filter{Keyspace: "app", Kinds: []event.Kind{event.KindSchema}})
if err != nil {
	return err
}
defer sub.Close()
m := session.Metadata()
for e := range sub.All(ctx) {
	if e.Generation > m.Generation() {
		m = session.Metadata()
	}
	// m holds the change e reports, unless e.Incomplete.
}
```

The session publishes the snapshot that holds a change before it delivers
the change's event, so a snapshot whose `Generation` is at least the
event's already holds it.

An event is `Incomplete` when the refresh it triggered failed: no snapshot
holds its change yet. The session retries the refresh in the background and,
once it publishes the change, delivers a Schema event of the keyspace with
`event.ChangeSchemaComplete`, or a Topology event with
`event.ChangeTopologyComplete`; a snapshot of that event's `Generation`
holds what the incomplete events lacked.

A Schema event of a keyspace the session does not load, under
`metadata.ModeNone` or outside `config.Metadata.Keyspaces`, is delivered,
but no snapshot holds that keyspace.

### Overflow

`event.Filter.Capacity` is the subscription's queue length, 64 by default
and at most 65536. When the queue is full, the queued events are discarded
and one `event.KindOverflow` event takes their place, with
`event.ChangeResync`. The session also sends Overflow events of its own:
`event.ChangeControlResync` when it dropped server events it could not
process in time and after the control connection reconnected, since server
events sent while it was down are lost, and `event.ChangePublicationResync` when it failed to
publish a metadata change. Every subscription receives Overflow events,
whatever its filter. The subscription stays open; read `Session.Metadata`
again to catch up.

### Waiting for a condition

`Session.WaitMetadata` checks a predicate on the current snapshot and
checks it again after each publication, so a wait for a schema object
takes one call:

```go
m, err := session.WaitMetadata(ctx, func(m *metadata.Snapshot) bool {
	_, ok := m.Table("app", "events")
	return ok
})
```

Every publication wakes it, whether an event, a refresh, `RefreshPlacement`
or a tablet learned from a response published it. Publications that follow
each other quickly may wake it once; the predicate sees the latest
snapshot.

## Schema changes from this session

A statement that changes the schema, such as `CREATE TABLE`, waits as
`config.SchemaChange.Wait` chooses:

- `config.SchemaChangeWaitRefresh`, the default, waits for the nodes to
  agree on the schema, then reloads the changed keyspace, so the next
  `Session.Metadata` holds the change.
- `config.SchemaChangeWaitAgreement` waits for agreement alone; the change
  reaches the snapshot when its event arrives.
- `config.SchemaChangeWaitNone` waits for nothing. Call
  `Session.AwaitSchemaAgreement` before a statement that needs every node to
  know the change, such as a `CREATE TABLE` right after its `CREATE
  KEYSPACE`, and `WaitMetadata` before a lookup of the new object.

`config.SchemaChange.Hosts`, `Poll` and `Timeout` set which hosts agreement
waits for, how often it polls and how long it waits, for the statements and
for `AwaitSchemaAgreement` alike.

## Refreshing

The session follows schema and topology events on its own. To reload
without waiting for an event, such as after a schema change another client
made:

- `Session.RefreshSchema(ctx, keyspace)` reloads one keyspace's schema and
  publishes it, leaving the topology and the other keyspaces as they are.
  A keyspace the server does not hold is removed from the metadata and
  reported as an error that wraps `cqlerr.ErrNoKeyspace`.
- `Session.RefreshMetadata(ctx)` reloads the topology, the client routes and
  every keyspace the mode loads.

Both return the snapshot published once the refresh ended. A part that
fails to reload keeps its previous metadata and is reported as a
`*cqlerr.PartialRefreshError`.

A refresh that changes a keyspace's schema in the published snapshot
delivers a Schema event of the keyspace, so subscribers see changes no
server event reported: `event.ChangeDropped` with `metadata.ObjectKeyspace`
for a keyspace the refresh found dropped, `event.ChangeCreated` for one it
found new, and `event.ChangeSchemaRefreshed`, which names no object, for
one whose schema it found changed; `metadata.Diff` of the keyspace before
and after lists what changed. A server event of the same change may arrive
as well.

Every ring refresh, periodic, after a control reconnect or
`RefreshMetadata`'s, delivers a Topology event of each host it found added
(`event.ChangeNewNode`) or removed (`event.ChangeRemovedNode`), with the
host's ID, datacenter and rack, so a node change whose server event was lost
or turned off still arrives. A change that both a server event and a refresh
report is delivered once.
