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
			does, ran, leftover := createAndDropWorkload(s.namespace+"_wl", func(statement string) Attempt {
				return s.exec(ctx, statement)
			})
			if leftover != "" {
				s.serverObjects = append(s.serverObjects, leftover)
			}
			return verdicts{capability.WorkloadEntities: decided(does)}, ran
		},
	}
}

// createAndDropWorkload creates the workload name and drops it through exec.
// It reports whether the server accepted both statements, the attempts made,
// and the statement the teardown runs when the server created the workload
// and refused to drop it, empty otherwise.
func createAndDropWorkload(name string, exec func(statement string) Attempt) (does bool, ran []Attempt, leftover string) {
	created := exec("CREATE WORKLOAD " + name)
	if !created.Accepted {
		return false, []Attempt{created}, ""
	}
	dropped := exec("DROP WORKLOAD " + name)
	if !dropped.Accepted {
		return false, []Attempt{created, dropped}, "DROP WORKLOAD IF EXISTS " + name
	}
	return true, []Attempt{created, dropped}, ""
}
