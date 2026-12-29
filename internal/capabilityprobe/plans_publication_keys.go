package capabilityprobe

import (
	"context"

	"ptah.run/core/platform/capability"
)

// withPublicationKeys adds the questions a publication plan is refused on:
// whether a logical replication publication can publish every table of a
// schema, and whether it takes publish_generated_columns.
//
// A schema publication can prevent writes to tables without a replica
// identity. Restrict its scope to the run even if cleanup is interrupted.
func withPublicationKeys(p plan) plan {
	p.experiments = append(p.experiments,
		publicationExperiment(capability.PublicationSchemas, "_pbs", func(ns string) string {
			return " FOR TABLES IN SCHEMA " + ns
		}),
		publicationExperiment(capability.PublicationGeneratedColumns, "_pgc", func(string) string {
			return " WITH (publish_generated_columns = stored)"
		}),
	)
	return p
}

func publicationExperiment(key capability.Capability, suffix string, clause func(string) string) experiment {
	return experiment{
		decides: []capability.Capability{key},
		decide: func(ctx context.Context, s *session) (verdicts, []Attempt) {
			name := s.namespace + suffix
			attempt := s.exec(ctx, "CREATE PUBLICATION "+name+clause(s.namespace))
			if attempt.Accepted {
				s.serverObjects = append(s.serverObjects, "DROP PUBLICATION IF EXISTS "+name)
			}
			return verdicts{key: annotated(attempt.Accepted, "")}, []Attempt{attempt}
		},
	}
}
