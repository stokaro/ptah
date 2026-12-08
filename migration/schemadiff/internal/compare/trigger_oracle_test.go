package compare_test

import (
	"cmp"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/migration/schemadiff/internal/compare"
)

// oracleTrigger is one side's view of an Oracle trigger, reduced to the parts
// these tests vary.
type oracleTrigger struct {
	// event is the event list, UPDATE where empty.
	event    string
	when     string
	oldAlias string
	newAlias string
	disabled bool
	body     string
}

func (s oracleTrigger) declared() schemamodel.Trigger {
	return schemamodel.Trigger{
		Name: "TRG", Table: "A", Timing: "BEFORE", Event: cmp.Or(s.event, "UPDATE"), ForEach: "ROW",
		When: s.when, OldAlias: s.oldAlias, NewAlias: s.newAlias, Disabled: s.disabled, Body: s.body,
	}
}

func (s oracleTrigger) read() catalog.Trigger {
	return catalog.Trigger{
		Name: "TRG", Table: "A", Timing: "BEFORE", Event: cmp.Or(s.event, "UPDATE"), ForEach: "ROW",
		When: s.when, OldAlias: s.oldAlias, NewAlias: s.newAlias, Disabled: s.disabled, Body: s.body,
	}
}

// TestTriggerDefinitions_OracleSpelling_HappyPath holds a declaration against
// what USER_TRIGGERS reads back for it on 21.3 and 23.26.4: REFERENCING_NAMES
// in upper case, a quoted alias, and a default alias named by its row. None is
// a change.
func TestTriggerDefinitions_OracleSpelling_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		declared oracleTrigger
		read     oracleTrigger
	}{
		{
			name:     "aliases the server prints in upper case",
			declared: oracleTrigger{oldAlias: "o", newAlias: "n", body: "BEGIN NULL; END;"},
			read:     oracleTrigger{oldAlias: "O", newAlias: "N", body: "BEGIN NULL; END;"},
		},
		{
			name:     "a quoted alias in lower case, read back with its quotes",
			declared: oracleTrigger{newAlias: `"n"`, body: "BEGIN NULL; END;"},
			read:     oracleTrigger{newAlias: `"n"`, body: "BEGIN NULL; END;"},
		},
		{
			name:     "a quoted alias in upper case, which is the bare one",
			declared: oracleTrigger{newAlias: `"N"`, body: "BEGIN NULL; END;"},
			read:     oracleTrigger{newAlias: "N", body: "BEGIN NULL; END;"},
		},
		{
			name:     "a bare UPDATE OF column the server prints in upper case",
			declared: oracleTrigger{event: "UPDATE OF note", body: "BEGIN NULL; END;"},
			read:     oracleTrigger{event: "UPDATE OF NOTE", body: "BEGIN NULL; END;"},
		},
		{
			name:     "a quoted UPDATE OF column in lower case, read back with its quotes",
			declared: oracleTrigger{event: `UPDATE OF "note"`, body: "BEGIN NULL; END;"},
			read:     oracleTrigger{event: `UPDATE OF "note"`, body: "BEGIN NULL; END;"},
		},
		{
			name:     "a default alias written out",
			declared: oracleTrigger{newAlias: "NEW", body: "BEGIN NULL; END;"},
			read:     oracleTrigger{body: "BEGIN NULL; END;"},
		},
		{
			name:     "both disabled",
			declared: oracleTrigger{disabled: true, body: "BEGIN NULL; END;"},
			read:     oracleTrigger{disabled: true, body: "BEGIN NULL; END;"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := compare.TriggerDefinitions(test.declared.declared(), test.read.read(), platform.Oracle, identifier.ForDialect(platform.Oracle))
			c.Assert(diff.Changes, qt.HasLen, 0)
		})
	}
}

// TestTriggerDefinitions_OracleChanges names an alias change and a status
// change. Only a change that touches nothing but the status is one an ALTER
// TRIGGER makes in place; any other change replaces the trigger.
func TestTriggerDefinitions_OracleChanges(t *testing.T) {
	tests := []struct {
		name           string
		declared       oracleTrigger
		read           oracleTrigger
		want           map[string]string
		wantStatusOnly bool
	}{
		{
			name:     "an alias renamed",
			declared: oracleTrigger{oldAlias: "prev", body: "BEGIN NULL; END;"},
			read:     oracleTrigger{oldAlias: "O", body: "BEGIN NULL; END;"},
			want:     map[string]string{"aliases": "old=O new=NEW -> old=prev new=NEW"},
		},
		{
			name:     "a bare UPDATE OF column against the quoted one in lower case",
			declared: oracleTrigger{event: "UPDATE OF note", body: "BEGIN NULL; END;"},
			read:     oracleTrigger{event: `UPDATE OF "note"`, body: "BEGIN NULL; END;"},
			want:     map[string]string{"event": `UPDATE OF "note" -> UPDATE OF note`},
		},
		{
			name:     "a bare alias against the quoted one in lower case",
			declared: oracleTrigger{newAlias: "n", body: "BEGIN NULL; END;"},
			read:     oracleTrigger{newAlias: `"n"`, body: "BEGIN NULL; END;"},
			want:     map[string]string{"aliases": `old=OLD new="n" -> old=OLD new=n`},
		},
		{
			name:           "disabled",
			declared:       oracleTrigger{disabled: true, body: "BEGIN NULL; END;"},
			read:           oracleTrigger{body: "BEGIN NULL; END;"},
			want:           map[string]string{difftypes.TriggerStatusChange: "ENABLED -> DISABLED"},
			wantStatusOnly: true,
		},
		{
			name:           "enabled",
			declared:       oracleTrigger{body: "BEGIN NULL; END;"},
			read:           oracleTrigger{disabled: true, body: "BEGIN NULL; END;"},
			want:           map[string]string{difftypes.TriggerStatusChange: "DISABLED -> ENABLED"},
			wantStatusOnly: true,
		},
		{
			name:     "enabled with a new body",
			declared: oracleTrigger{body: "BEGIN :NEW.a := 1; END;"},
			read:     oracleTrigger{disabled: true, body: "BEGIN NULL; END;"},
			want: map[string]string{
				difftypes.TriggerStatusChange: "DISABLED -> ENABLED",
				"body":                        "BEGIN NULL; END; -> BEGIN :NEW.a := 1; END;",
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := compare.TriggerDefinitions(test.declared.declared(), test.read.read(), platform.Oracle, identifier.ForDialect(platform.Oracle))
			c.Assert(diff.Changes, qt.DeepEquals, test.want)
			c.Assert(diff.StatusOnly(), qt.Equals, test.wantStatusOnly)
		})
	}
}

// TestTriggersWithSemanticsAndConditions_OracleComparesTheCondition compares
// a WHEN condition on both Oracle lines, whose read takes it from
// USER_TRIGGERS.WHEN_CLAUSE as written: a changed condition replaces the
// trigger, and the same condition plans nothing.
func TestTriggersWithSemanticsAndConditions_OracleComparesTheCondition(t *testing.T) {
	tests := []struct {
		name      string
		caps      capability.Capabilities
		readWhen  string
		wantCount int
	}{
		{name: "23, the same condition", caps: capability.Oracle23(), readWhen: "n.a > 0", wantCount: 0},
		{name: "23, another condition", caps: capability.Oracle23(), readWhen: "n.a > 1", wantCount: 1},
		{name: "21, another condition", caps: capability.Oracle21(), readWhen: "n.a > 1", wantCount: 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			declared := oracleTrigger{when: "n.a > 0", newAlias: "n", body: "BEGIN NULL; END;"}
			read := oracleTrigger{when: test.readWhen, newAlias: "N", body: "BEGIN NULL; END;"}
			desired := &schemamodel.Database{Triggers: []schemamodel.Trigger{declared.declared()}}
			database := &catalog.Database{Triggers: []catalog.Trigger{read.read()}}
			diff := &difftypes.SchemaDiff{}

			compare.TriggersWithSemanticsAndConditions(desired, database, diff, platform.Oracle,
				identifier.ForDialect(platform.Oracle), nil, test.caps)

			c.Assert(diff.TriggersModified, qt.HasLen, test.wantCount)
		})
	}
}
