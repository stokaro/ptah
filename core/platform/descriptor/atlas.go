package descriptor

import (
	"fmt"
	"maps"
	"slices"
	"strings"
)

// Atlas states where an engine stands in the Atlas CLI contract ptah-compat
// implements: the names an Atlas dev URL gives the engine, and the parts of
// an Atlas HCL schema that belong to the engine alone. The values are measured
// on the pinned Atlas community binary. A new engine that wants a dev URL or
// an HCL attribute of its own on the compatibility surface states them here,
// and the packages that read them name no engine. The zero value is an engine
// no docker dev URL starts and whose HCL schema has nothing of its own.
type Atlas struct {
	// DockerImages are the names a docker://<name>/<tag>/<database> dev URL
	// gives the engine, such as "postgres" and "postgis" for PostgreSQL. They
	// are matched as written: the pinned community binary refuses
	// docker://POSTGRES/... as an unsupported image. A name belongs to one
	// dialect of a registry.
	DockerImages []string `json:"docker_images,omitempty"`
	// DockerImageExtension marks docker:// names supported only outside
	// strict CE mode. It leaves the docker+ drivers and schema contract intact.
	DockerImageExtension bool `json:"docker_image_extension,omitempty"`
	// DockerDatabaseExists checks a database name with one bound parameter
	// when the server lacks CREATE DATABASE IF NOT EXISTS.
	DockerDatabaseExists string `json:"docker_database_exists,omitempty"`
	// DockerDrivers are the drivers a docker+<driver>://_/<image> dev URL
	// names for the engine, of those the pinned community binary registers
	// after "docker+". It refuses every other driver as unknown. A driver
	// belongs to one dialect of a registry.
	DockerDrivers []string `json:"docker_drivers,omitempty"`
	// Extension reports that no Atlas edition has a driver for the engine, so
	// ptah-compat serves it only beyond the Atlas contract: strict
	// compatibility refuses its docker:// images, and a JSON schema inspection
	// warns about each property its document leaves out, since no Atlas
	// document of the engine exists whose shape the warnings depart from.
	Extension bool `json:"extension,omitempty"`
	// Schema is the schema Atlas names where the engine's URL and catalog
	// name none, such as SQLite's "main": the schema of the URL an Atlas
	// template prints, and of a table a JSON inspection reports. Empty names
	// none.
	Schema string `json:"schema,omitempty"`
	// CatalogForm is the form the pinned community binary's driver writes the
	// engine's planned statements in. The zero value says it has no driver for
	// the engine, so a plan keeps the planner's own statements.
	CatalogForm CatalogForm `json:"catalog_form,omitempty"`
	// HCL states the parts of an Atlas HCL schema that belong to the engine.
	HCL AtlasHCL `json:"hcl,omitzero"`
	// ChangeWords is the driver wording the pinned community binary names the
	// engine's changes in, in a migrate diff file's comments and a plan's
	// summary. The zero value is the PostgreSQL driver's wording.
	ChangeWords ChangeWords `json:"change_words,omitempty"`
	// CheckSpelling is the form the pinned community binary prints a desired
	// CHECK expression in when it plans a change against a dev database. The
	// zero value prints it as declared.
	CheckSpelling CheckSpelling `json:"check_spelling,omitempty"`
	// ModeExclusions are the attributes an atlas.hcl `mode "<engine>"` block
	// under `env.schema` sets for the engine alone, each with the exclude
	// selector a false value stands for. The pinned community binary accepts
	// such a block and acts on none of it, so an attribute listed here is one
	// Ptah carries out, and the selector names the engine's objects alone,
	// since the block applies to no other engine of the project. An attribute
	// is named once. The zero value lists none, and a labeled mode block for
	// the engine then sets nothing Ptah carries out.
	ModeExclusions []ModeExclusion `json:"mode_exclusions,omitempty"`
	// ModeManaged are the further attributes of such a block that turn on
	// objects Ptah manages on the engine without being asked, and that it
	// cannot leave out through the attribute. A diagnostic about an ignored
	// attribute does not call the objects of these unmanaged.
	ModeManaged []string `json:"mode_managed,omitempty"`
}

// ModeExclusion is one attribute of an atlas.hcl `mode "<engine>"` block that
// leaves objects out of the run when it is false.
type ModeExclusion struct {
	// Attribute is the attribute's name, such as "policies".
	Attribute string `json:"attribute"`
	// Exclude is the exclude selector a false value adds to the run's
	// exclusions, such as `*[type=row_policy]`.
	Exclude string `json:"exclude"`
}

// CheckSpelling names the form a compatibility plan writes a desired CHECK
// expression in. The pinned community binary creates the desired schema on
// the dev database and plans from what it reads back there, so on an engine
// whose server rewrites a CHECK, its plan carries the rewrite: MySQL and
// MariaDB quote each column name, and MySQL adds a character set to each
// string.
type CheckSpelling int

// Atlas numbers are part of the descriptor JSON. Keep each explicit.
const (
	// DeclaredCheckSpelling writes a CHECK as the desired schema declares it,
	// the zero value.
	DeclaredCheckSpelling CheckSpelling = 0
	// DevCheckSpelling writes a CHECK as the dev database reports it.
	DevCheckSpelling CheckSpelling = 1
	// DevCheckSpellingUnwrapped writes a CHECK as the dev database reports it,
	// without the pair of parentheses the server puts around the whole
	// expression.
	DevCheckSpellingUnwrapped CheckSpelling = 2
)

// ChangeWords names whose words the pinned community binary uses for an
// engine's changes. Its drivers word one change differently: the MySQL driver
// writes a schema's sentences in lower case and names a dropped database, and
// the SQLite driver names each step of a table rebuild and a column's own
// change. An engine with no driver of its own takes the zero value.
type ChangeWords int

const (
	// PostgresDriverChangeWords is the PostgreSQL driver's wording, the zero
	// value.
	PostgresDriverChangeWords ChangeWords = 0
	// MySQLDriverChangeWords is the MySQL driver's wording.
	MySQLDriverChangeWords ChangeWords = 1
	// SQLiteDriverChangeWords is the SQLite driver's wording.
	SQLiteDriverChangeWords ChangeWords = 2
)

// CatalogForm names the driver whose statements a compatibility plan follows
// for an engine. Each driver writes a schema the way a read of its catalog prints
// one: its spelling of a type, the keys inside CREATE TABLE, and the action a server
// reports for a foreign key that declares none.
type CatalogForm int

const (
	// NoCatalogForm says the community binary has no driver for the engine, the
	// zero value.
	NoCatalogForm CatalogForm = 0
	// PostgresCatalogForm is the PostgreSQL driver's form.
	PostgresCatalogForm CatalogForm = 1
	// MySQLCatalogForm is the MySQL driver's form on a server that reports NO
	// ACTION for a foreign key that declares no action.
	MySQLCatalogForm CatalogForm = 2
	// MariaDBCatalogForm is the MySQL driver's form on a server that reports
	// RESTRICT for a foreign key that declares no action.
	MariaDBCatalogForm CatalogForm = 3
	// SQLiteCatalogForm is the SQLite driver's form.
	SQLiteCatalogForm CatalogForm = 4
)

// AtlasHCL states the parts of an Atlas HCL schema that belong to one engine.
// internal/atlashcl and internal/atlashclrender read it. Every name uses the
// alphabet of [Dialect.Name], and a list names each once.
type AtlasHCL struct {
	// MergeTreeStorage maps sort, partition, settings, TTL and skip-index granularity
	// to the same storage properties as a platform block.
	MergeTreeStorage bool `json:"merge_tree_storage,omitempty"`
	// CheckEnforcement maps a check block's enforced attribute to SQL
	// CHECK enforcement. Targets that model disabled constraints use Disabled.
	CheckEnforcement bool `json:"check_enforcement,omitempty"`

	// TableProperties are the attributes of a table block the pinned
	// community binary reads from the engine's driver alone, such as MySQL's
	// charset and auto_increment. The HCL reader states each as a platform
	// property of every dialect that lists it, where the engine's owner reads
	// it, so two dialects of one family may list one attribute.
	TableProperties []string `json:"table_properties,omitempty"`
	// ColumnProperties are the attributes of a column block read the same
	// way, such as MySQL's on_update.
	ColumnProperties []string `json:"column_properties,omitempty"`
	// IndexProperties are the attributes of an index block read the same
	// way, such as the parser of a MySQL FULLTEXT index.
	IndexProperties []string `json:"index_properties,omitempty"`
	// RefusedBlocks are the top-level block types Ptah models and the pinned
	// community binary refuses in a whole document of the engine, such as
	// PostgreSQL's extension, policy and sequence. The compatibility surface
	// leaves each out of an inspection where nothing else in the document
	// names it. Empty refuses none.
	RefusedBlocks []string `json:"refused_blocks,omitempty"`
	// ColumnTypes are the column type names the pinned community binary
	// models as a bare HCL type expression for the engine, in lower case.
	// The HCL writer writes any other type as a sql() call. Empty means the
	// vocabulary is not measured, and every type is written as the model
	// holds it.
	ColumnTypes []string `json:"column_types,omitempty"`
	// TypeAliases maps bare HCL type names to their SQL spellings. Arguments
	// following the name are retained.
	TypeAliases map[string]string `json:"type_aliases,omitempty"`
	// StringTypeArguments means the HCL reader writes string literal
	// arguments of type constructors in SQL quoting.
	StringTypeArguments bool `json:"string_type_arguments,omitempty"`
	// IdentityDefaultsToAlways reports that an identity block without a
	// generated attribute declares GENERATED ALWAYS. The zero value means
	// GENERATED BY DEFAULT.
	IdentityDefaultsToAlways bool `json:"identity_defaults_to_always,omitempty"`
}

// validateAtlas checks the names of [Atlas] one descriptor can check alone.
// The registry checks that no two dialects claim one docker image or driver.
func (d Dialect) validateAtlas() error {
	aliasNames := slices.Sorted(maps.Keys(d.Atlas.HCL.TypeAliases))
	lists := []struct {
		kind  string
		names []string
	}{
		{"docker image", d.Atlas.DockerImages},
		{"docker driver", d.Atlas.DockerDrivers},
		{"HCL table property", d.Atlas.HCL.TableProperties},
		{"HCL column property", d.Atlas.HCL.ColumnProperties},
		{"HCL index property", d.Atlas.HCL.IndexProperties},
		{"refused HCL block", d.Atlas.HCL.RefusedBlocks},
		{"HCL column type", d.Atlas.HCL.ColumnTypes},
		{"HCL type alias", aliasNames},
		{"managed mode attribute", d.Atlas.ModeManaged},
	}
	attributes := make([]string, 0, len(d.Atlas.ModeExclusions))
	for _, exclusion := range d.Atlas.ModeExclusions {
		if strings.TrimSpace(exclusion.Exclude) == "" {
			return fmt.Errorf("%w: dialect %q: mode attribute %q names no exclude selector",
				ErrInvalidDescriptor, d.Name, exclusion.Attribute)
		}
		attributes = append(attributes, exclusion.Attribute)
	}
	lists = append(lists, struct {
		kind  string
		names []string
	}{"mode attribute", attributes})
	for _, list := range lists {
		if err := validNames(d.Name, list.kind, list.names); err != nil {
			return err
		}
	}
	for _, alias := range aliasNames {
		if strings.TrimSpace(d.Atlas.HCL.TypeAliases[alias]) == "" {
			return fmt.Errorf("%w: dialect %q: HCL type alias %q has no SQL spelling", ErrInvalidDescriptor, d.Name, alias)
		}
	}
	return nil
}
