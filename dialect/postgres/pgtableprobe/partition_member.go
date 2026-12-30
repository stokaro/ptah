package pgtableprobe

import (
	"context"
	"database/sql"
	"fmt"
	"slices"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/postgres/pgtable"
	"ptah.run/internal/probetext"
	"ptah.run/internal/sqlident"
)

// PartitionMemberService normalizes the declared bound of a partition the database
// holds. PostgreSQL stores a bound as values of the parent's key types and prints
// them back in its own spelling, so `'2026-01-01'` on a timestamptz key reads as
// `'2026-01-01 00:00:00+00'`. The service creates temporary copies of the parent
// and of the partition, reads pg_get_expr, then rolls back. A bound on a timestamptz
// key reads in the session's time zone, as the inspection that reads the live bound
// does. Its zero value is concurrent-safe.
type PartitionMemberService struct{}

// NormalizeFacets returns independent declarations with fresh normalization facts.
// Missing sessions, unavailable transactions and refused declarations leave no fact.
// Provider errors and cancellation discard the whole result.
func (PartitionMemberService) NormalizeFacets(ctx context.Context, request schemaext.FacetNormalizationRequest) (schemaext.FacetNormalizationResult, error) {
	if ctx == nil {
		return schemaext.FacetNormalizationResult{}, fmt.Errorf("%w: partition bound normalization requires a context", schemaext.ErrInvalidValue)
	}
	if err := ctx.Err(); err != nil {
		return schemaext.FacetNormalizationResult{}, err
	}
	if !pgtable.SupportsPartition(request.Target) {
		return schemaext.FacetNormalizationResult{}, fmt.Errorf("%w: partition bound normalization on %q", ptaherr.ErrUnsupportedDialect, request.Target)
	}
	result := schemaext.FacetNormalizationResult{Complete: true, Desired: request.Desired}
	result.Desired.Records = slices.Clone(request.Desired.Records)
	jobs, err := partitionJobs(ctx, request, result.Desired.Records)
	if err != nil {
		return schemaext.FacetNormalizationResult{}, err
	}
	if err := probeBounds(ctx, request, jobs); err != nil {
		return schemaext.FacetNormalizationResult{}, err
	}
	for _, group := range jobs {
		for _, job := range group {
			if job.value.Normalized != nil {
				record := &result.Desired.Records[job.index]
				record.Values, err = record.Values.Replace(job.value)
				if err != nil {
					return schemaext.FacetNormalizationResult{}, err
				}
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return schemaext.FacetNormalizationResult{}, err
	}
	return result, nil
}

// YSQL can retain a temporary child after ROLLBACK TO SAVEPOINT. A full
// rollback removes it. Reuse a parent only on engines that undo temporary
// table creation at a savepoint.
func probeBounds(ctx context.Context, request schemaext.FacetNormalizationRequest, jobs [][]boundJob) error {
	if len(jobs) == 0 {
		return nil
	}
	d, ok := platform.Lookup(request.Target)
	if ok && d.Comparison.BatchExpressionProbes {
		return probeTransaction(ctx, request.Session, jobs)
	}
	for _, group := range jobs {
		for i := range group {
			if err := probeTransaction(ctx, request.Session, [][]boundJob{group[i : i+1]}); err != nil {
				return err
			}
		}
	}
	return nil
}

func probeTransaction(ctx context.Context, session schemaext.ProbeSession, jobs [][]boundJob) error {
	_, err := session.WithRolledBackTransaction(ctx, "normalize table partition bound", func(ctx context.Context, tx *sql.Tx) error {
		for _, group := range jobs {
			if err := probeGroup(ctx, tx, group, len(jobs)); err != nil {
				return err
			}
		}
		return nil
	})
	return err
}

type boundJob struct {
	index   int
	subject objectidentity.ID
	bound   string
	value   *pgtable.DesiredPartitionMember
}

func partitionJobs(ctx context.Context, request schemaext.FacetNormalizationRequest, records []schemaext.FacetRecord) ([][]boundJob, error) {
	held := make(map[objectidentity.Key]bool, len(request.Owners))
	for _, owner := range request.Owners {
		held[owner.Subject.Key()] = owner.Current && owner.Desired
	}
	current := make(map[objectidentity.Key]string)
	for _, record := range request.Current.Records {
		member, found, err := pgtable.PartitionMemberOf(record.Values)
		if err != nil {
			return nil, err
		}
		if found {
			current[record.Subject.Key()] = pgtable.PartitionBoundKey(member.Bound)
		}
	}
	var groups [][]boundJob
	parents := make(map[[2]string]int)
	for i, record := range request.Desired.Records {
		value, found, err := schemaext.FacetAs[*pgtable.DesiredPartitionMember](record.Values, pgtable.PartitionMemberKind)
		if err != nil {
			return nil, err
		}
		if !found {
			continue
		}
		if record.Subject.Kind != objectidentity.KindTable {
			return nil, fmt.Errorf("%w: partition bound normalization requires a table", schemaext.ErrInvalidValue)
		}
		if err := pgtable.ValidateDesiredPartitionMember(value); err != nil {
			return nil, err
		}
		cloned := &pgtable.DesiredPartitionMember{PartitionMember: value.PartitionMember}
		records[i].Values, err = record.Values.Replace(cloned)
		if err != nil {
			return nil, err
		}
		if !held[record.Subject.Key()] || request.Session == nil || current[record.Subject.Key()] == pgtable.PartitionBoundKey(value.Bound) {
			continue
		}
		bound, err := pgtable.ParsePartitionBound(value.Bound)
		if err != nil {
			return nil, err
		}
		if refusal := probetext.Fragment(request.Target, bound); refusal != nil {
			probetext.Warn(ctx, record.Subject.String(), "partition bound of "+record.Subject.Path(), refusal)
			continue
		}
		if !constantBound(bound) {
			probetext.Warn(ctx, record.Subject.String(), "partition bound of "+record.Subject.Path(), errEvaluatedBound)
			continue
		}
		key := [2]string{value.ParentSchema, value.Parent}
		pos, ok := parents[key]
		if !ok {
			pos = len(groups)
			parents[key] = pos
			groups = append(groups, nil)
		}
		groups[pos] = append(groups[pos], boundJob{index: i, subject: record.Subject, bound: bound, value: cloned})
	}
	return groups, nil
}

// Roll back the temporary child after each attempt. A later bound can overlap
// it, and an invalid bound leaves PostgreSQL in a failed transaction.
func probeGroup(ctx context.Context, tx *sql.Tx, group []boundJob, groupCount int) error {
	if groupCount > 1 {
		if _, err := tx.ExecContext(ctx, "SAVEPOINT ptah_bound_parent"); err != nil {
			return err
		}
	}
	if err := probeParent(ctx, tx, group); err != nil {
		return err
	}
	if groupCount > 1 {
		return resetBound(ctx, tx, "ptah_bound_parent")
	}
	return nil
}

func resetBound(ctx context.Context, tx *sql.Tx, point string) error {
	if _, err := tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT "+point); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, "RELEASE SAVEPOINT "+point)
	return err
}

func probeParent(ctx context.Context, tx *sql.Tx, group []boundJob) error {
	member := group[0].value
	parent := sqlident.Qualified(platform.Postgres, member.ParentSchema, member.Parent)
	var key sql.NullString
	if err := tx.QueryRowContext(ctx, "SELECT pg_get_partkeydef($1::regclass)", parent).Scan(&key); err != nil || !key.Valid {
		return ctx.Err()
	}
	// #nosec G202 -- Parent is quoted and the server supplies its partition key.
	statement := "CREATE TABLE pg_temp.ptah_partition_bound_parent (LIKE " + parent + ") PARTITION BY " + key.String
	if err := probetext.Exec(ctx, tx, statement); err != nil {
		for _, job := range group {
			probetext.WarnRefused(ctx, job.subject.String(), "partition bound of "+job.subject.Path(), err)
		}
		return ctx.Err()
	}
	for _, job := range group {
		if len(group) > 1 {
			if _, err := tx.ExecContext(ctx, "SAVEPOINT ptah_bound_child"); err != nil {
				return err
			}
		}
		if err := probeChild(ctx, tx, job); err != nil {
			return err
		}
		if len(group) > 1 {
			if err := resetBound(ctx, tx, "ptah_bound_child"); err != nil {
				return err
			}
		}
	}
	return nil
}

func probeChild(ctx context.Context, tx *sql.Tx, job boundJob) error {
	// #nosec G202 -- The owner parsed one constant bound and checked the fragment.
	statement := "CREATE TABLE pg_temp.ptah_partition_bound_probe PARTITION OF pg_temp.ptah_partition_bound_parent " + job.bound + "\n"
	if err := probetext.Exec(ctx, tx, statement); err != nil {
		probetext.WarnRefused(ctx, job.subject.String(), "partition bound of "+job.subject.Path(), err)
		return ctx.Err()
	}
	var definition sql.NullString
	if err := tx.QueryRowContext(ctx, "SELECT pg_get_expr(relpartbound, oid) FROM pg_class WHERE oid = 'pg_temp.ptah_partition_bound_probe'::regclass").Scan(&definition); err != nil {
		return err
	}
	if definition.Valid && definition.String != "" {
		job.value.Normalized = &pgtable.NormalizedPartitionBound{SourceKey: pgtable.PartitionBoundKey(job.value.Bound), Key: pgtable.PartitionBoundKey(definition.String)}
	}
	return ctx.Err()
}
