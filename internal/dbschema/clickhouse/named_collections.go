package clickhouse

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"

	clickhousedriver "github.com/ClickHouse/clickhouse-go/v2"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chcollection"
	"ptah.run/internal/chsecret"
	"ptah.run/internal/chserversource"
	"ptah.run/internal/readscope"
)

// sqlSource is what system.named_collections calls a collection that a
// statement created, in the releases that have the column source.
const sqlSource = "SQL"

// readNamedCollections adds the named collections SQL statements created, and a
// coverage record for each a configuration file defines.
//
// The read asks for no value. The server answers with the keys and with a
// digest of each value under a salt of this read, which a declared value can be
// compared with and which tells nothing by itself. Measured on 24.10.4 and
// 26.12.12: a server that hides the values gives `[HIDDEN]` to every function of
// a query too, so the digest of that text says that the value is hidden.
//
// system.named_collections has the columns source and create_query in 26.12 and
// not in 24.10, and only create_query shows which keys are overridable. Without
// source nothing tells a collection of a configuration file from one a statement
// created, so the read describes each and records that it does not know, unless
// the run created it; see [noteUnknownOrigin]. The server lists a collection only to an account with SHOW NAMED COLLECTIONS on
// it and gives no error for the others, so an account without that privilege on
// every collection leaves the kind not inspected. It still describes the ones
// it sees.
func (r *Reader) readNamedCollections(ctx context.Context, schema *catalog.Database) error {
	knowledge, err := r.namedCollectionKnowledge(ctx)
	if err != nil {
		return err
	}
	rows, refused, err := r.listNamedCollections(ctx)
	if err != nil {
		return err
	}
	if refused {
		knowledge = uninspectedCollections("the account may not read system.named_collections")
	}
	var objects []schemaext.Object
	var unread []schemaext.SubjectCoverage
	for _, row := range rows {
		ref := chcollection.Ref(row.name)
		if row.source != sqlSource && row.source != "" {
			unread = append(unread, schemaext.SubjectCoverage{Kind: chcollection.Kind, Subject: ref, Knowledge: chcollection.Configured(row.source)})
			continue
		}
		if readscope.LeaveOut(ctx, ref) {
			continue
		}
		object, err := row.object()
		if err != nil {
			return fmt.Errorf("clickhouse: read named collection %q: %w", row.name, err)
		}
		objects = append(objects, object)
		if row.source == "" && !readscope.CreatedByRun(ctx, ref) {
			noteUnknownOrigin(schema, row.name)
		}
	}
	if knowledge.State != schemaext.Complete {
		schema.NotDescribed = schema.NotDescribed.With(coverage.Refused(chcollection.NotDescribed))
	}
	known, err := chcollection.Coverage(schemaext.Observed, knowledge, unread)
	if err != nil {
		return err
	}
	return addServerObjects(schema, objects, known)
}

// noteUnknownOrigin records that the server does not say what created the
// collection name. A document that creates it again is wrong for one a
// configuration file defines: on 24.10 a statement that changes or drops such a
// collection fails, with the codes 107 and 669.
func noteUnknownOrigin(schema *catalog.Database, name string) {
	schema.UnmodeledObjects = append(schema.UnmodeledObjects, catalog.UnmodeledObject{
		Kind: "named collection origin", Name: name, PropertyOf: string(chcollection.NotDescribed),
		Reason: "this release of ClickHouse does not show whether a statement created the collection or a configuration file of the server defines it, " +
			"and no statement changes one of a configuration file; leave such a collection out of the schema",
	})
}

// namedCollectionRow is one collection without its values.
type namedCollectionRow struct {
	name, source, createQuery string
	keys, digests             []string
	salt                      string
}

func (row namedCollectionRow) object() (schemaext.Object, error) {
	flags, shown := chserversource.CollectionFlags(row.createQuery)
	held := &chcollection.Observed{Items: make([]chcollection.Held, len(row.keys)), Flagless: !shown}
	for i, key := range row.keys {
		held.Items[i] = chcollection.NewHeld(key, flags[key], digestMatcher(row.salt, row.digests[i]))
	}
	return chcollection.ObservedObject(row.name, held)
}

// digestMatcher compares a text with the one whose salted digest the server
// computed.
func digestMatcher(salt, digest string) chcollection.Matcher {
	return func(text string) (same, known bool) {
		if digest == saltedDigest(salt, chsecret.Hidden) {
			return false, false
		}
		return digest == saltedDigest(salt, text), true
	}
}

func saltedDigest(salt, text string) string {
	sum := sha256.Sum256([]byte(salt + text))
	return hex.EncodeToString(sum[:])
}

// listNamedCollections lists the collections the account sees. refused reports
// an account that may not read the catalog.
func (r *Reader) listNamedCollections(ctx context.Context) (listed []namedCollectionRow, refused bool, err error) {
	source, createQuery := "''", "''"
	columns, err := r.namedCollectionColumns(ctx)
	if err != nil {
		return nil, false, err
	}
	if slices.Contains(columns, "source") {
		source = "toString(source)"
	}
	if slices.Contains(columns, "create_query") {
		createQuery = "create_query"
	}
	salt := rand.Text()
	rows, err := r.db.QueryContext(ctx, "SELECT name, "+source+", "+createQuery+", mapKeys(collection), "+
		"arrayMap(v -> lower(hex(SHA256(concat('"+salt+"', v)))), mapValues(collection)) FROM system.named_collections ORDER BY name")
	if isAccessDenied(err) {
		return nil, true, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("clickhouse: read system.named_collections: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		row := namedCollectionRow{salt: salt}
		if err := rows.Scan(&row.name, &row.source, &row.createQuery, &row.keys, &row.digests); err != nil {
			return nil, false, fmt.Errorf("clickhouse: read system.named_collections: %w", err)
		}
		listed = append(listed, row)
	}
	if err := rows.Err(); err != nil {
		return nil, false, fmt.Errorf("clickhouse: read system.named_collections: %w", err)
	}
	return listed, false, nil
}

// namedCollectionColumns are the columns of the catalog the server shows to the
// account.
func (r *Reader) namedCollectionColumns(ctx context.Context) ([]string, error) {
	rows, err := r.db.QueryContext(ctx, "SELECT name FROM system.columns WHERE database = 'system' AND table = 'named_collections'")
	if err != nil {
		return nil, fmt.Errorf("clickhouse: read the columns of system.named_collections: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var columns []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, fmt.Errorf("clickhouse: read the columns of system.named_collections: %w", err)
		}
		columns = append(columns, name)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("clickhouse: read the columns of system.named_collections: %w", err)
	}
	return columns, nil
}

// syntaxErrorCode is what the server answers for a statement its release does not
// have.
const syntaxErrorCode = 62

// namedCollectionKnowledge is complete for an account that sees every named
// collection of the server, which CHECK GRANT answers with the roles of the
// account and with what was revoked from it.
//
// ClickHouse 24.10 has no CHECK GRANT. There the list counts as whole: a
// declared collection the account does not see is planned as new, and the server
// refuses the statement by name, so nothing the account could not read is
// overwritten.
func (r *Reader) namedCollectionKnowledge(ctx context.Context) (schemaext.Knowledge, error) {
	var granted uint8
	err := r.db.QueryRowContext(ctx, "CHECK GRANT SHOW NAMED COLLECTIONS ON *").Scan(&granted)
	if exception, ok := errors.AsType[*clickhousedriver.Exception](err); ok && exception.Code == syntaxErrorCode {
		return schemaext.Knowledge{State: schemaext.Complete}, nil
	}
	if err != nil {
		return schemaext.Knowledge{}, fmt.Errorf("clickhouse: check the privilege SHOW NAMED COLLECTIONS: %w", err)
	}
	if granted == 0 {
		return uninspectedCollections("the account does not have SHOW NAMED COLLECTIONS on every named collection, and the server lists only the ones it may see"), nil
	}
	return schemaext.Knowledge{State: schemaext.Complete}, nil
}

func uninspectedCollections(reason string) schemaext.Knowledge {
	return schemaext.Knowledge{State: schemaext.Uninspected, Reason: reason}
}
