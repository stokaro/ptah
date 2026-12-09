package capabilityprobe

import (
	"context"

	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
)

// withWorkloadKeys declares the keys about YDB's resource pools, backup
// collections and streaming queries. Each names an object only YDB has, and
// SQL Server's Resource Governor has a `CREATE RESOURCE POOL` of its own,
// which creates a server-wide object a probe has no business making.
func withWorkloadKeys(p plan) plan {
	if p.undecided == nil {
		p.undecided = make(map[capability.Capability]string)
	}
	p.undecided[capability.ResourcePools] = "the key names whether Ptah plans YDB's resource pools and " +
		"classifiers, which only the YDB provider does; this engine's own workload objects, such as SQL " +
		"Server's Resource Governor pools, are another thing and outlive any namespace a probe makes"
	p.undecided[capability.BackupCollections] = "the key names a YDB backup collection, which Ptah models on " +
		"no engine"
	p.undecided[capability.StreamingQueries] = "the key names a YDB streaming query; only the YDB provider renders and reads this object family"
	return p
}

// withWorkloadEntities adds the question whether the server holds
// ClickHouse's workload entities. ClickHouse is asked by creating and
// dropping a workload. Every other engine has no statement for the object:
// SQL Server's CREATE WORKLOAD GROUP and MySQL's CREATE RESOURCE GROUP create
// other server-wide objects, so an answer there would be to a different
// question.
func withWorkloadEntities(p plan, dialect string) plan {
	if dialect == platform.ClickHouse {
		p.experiments = append(p.experiments, clickHouseWorkloadEntities())
		return p
	}
	if p.undecided == nil {
		p.undecided = make(map[capability.Capability]string)
	}
	p.undecided[capability.WorkloadEntities] = "the key names ClickHouse's resources and workloads; this " +
		"engine has no statement for them, and its own workload or resource groups are other server-wide " +
		"objects"
	return p
}

// clickHouseWorkloadEntities decides capability.WorkloadEntities by creating a
// workload and dropping it again. Measured on 24.10.4.191, CREATE WORKLOAD is
// a syntax error; 24.11.5, 25.8.33 and 26.11.9 accept both statements.
//
// A workload belongs to the whole server, so its name is the run's namespace,
// which no other run shares, and a drop the server refuses is recorded for
// the teardown rather than left behind.
func clickHouseWorkloadEntities() experiment {
	return experiment{
		decides: []capability.Capability{capability.WorkloadEntities},
		decide: func(ctx context.Context, s *session) (verdicts, []Attempt) {
			name := s.namespace + "_wl"
			created := s.exec(ctx, "CREATE WORKLOAD "+name)
			if !created.Accepted {
				return verdicts{capability.WorkloadEntities: decided(false)}, []Attempt{created}
			}
			dropped := s.exec(ctx, "DROP WORKLOAD "+name)
			if !dropped.Accepted {
				s.serverObjects = append(s.serverObjects, "DROP WORKLOAD IF EXISTS "+name)
			}
			return verdicts{capability.WorkloadEntities: decided(dropped.Accepted)}, []Attempt{created, dropped}
		},
	}
}
