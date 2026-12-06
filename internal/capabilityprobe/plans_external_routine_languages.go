package capabilityprobe

import (
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
)

// withExternalRoutineLanguages adds the question whether a server stores a
// routine written in a language other than SQL, in MySQL's spelling: a
// function in JavaScript.
//
// MySQL is asked the statement and decided by what information_schema.ROUTINES
// records, since the community image stores the routine and has no component
// to run one. Every other engine but Oracle is asked the same spelling, which
// each refuses, MariaDB with Error 1064, so a refusal is a measured answer.
// Oracle declares the key instead: there a routine in JavaScript is an MLE
// module of its own grammar, which a migration file carries as a statement and
// no routine of Ptah's model renders, so a refusal of MySQL's spelling there
// would answer a different question.
func withExternalRoutineLanguages(p plan, dialect string) plan {
	const create = "CREATE FUNCTION fjs(x INT) RETURNS INT DETERMINISTIC LANGUAGE JAVASCRIPT AS 'return x + 1'"
	switch dialect {
	case platform.MySQL:
		p.experiments = append(p.experiments, recordedExperiment(capability.ExternalRoutineLanguages, nil, create,
			"SELECT COUNT(*) FROM information_schema.ROUTINES "+
				"WHERE ROUTINE_SCHEMA = DATABASE() AND ROUTINE_NAME = 'fjs' AND EXTERNAL_LANGUAGE = 'JAVASCRIPT'"))
	case platform.Oracle:
		if p.undecided == nil {
			p.undecided = make(map[capability.Capability]string)
		}
		p.undecided[capability.ExternalRoutineLanguages] = "the key names the languages of the MySQL routine " +
			"grammar; on this server a routine in JavaScript is an MLE module of its own grammar, which no " +
			"routine of Ptah's model renders, so a refusal of MySQL's spelling would answer a different question"
	default:
		p.experiments = append(p.experiments, acceptance(capability.ExternalRoutineLanguages, nil, create))
	}
	return p
}
