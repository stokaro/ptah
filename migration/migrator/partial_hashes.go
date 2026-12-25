package migrator

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"sync"

	"ptah.run/core/sqlutil"
	"ptah.run/internal/migrationsplit"
)

// partialHashPrefix is the tag Atlas puts on every digest it records, the same
// one atlas.sum uses.
const partialHashPrefix = "h1:"

// nativeDirtyChecksumPrefix distinguishes a dirty native revision's committed
// prefix digest from the full migration checksum stored by clean revisions.
// The encoded value remains within the existing VARCHAR(64) checksum column:
// "partial:" plus Atlas's h1-prefixed SHA-256 digest is 55 bytes.
const nativeDirtyChecksumPrefix = "partial:"

// atlasPartialHashes returns the value the `partial_hashes` column takes for a
// migration that stopped after applied statements out of total.
//
// The column records one digest per applied statement, and each digest covers
// every statement up to and including that one: entry i is over
// S1 ‖ S2 ‖ … ‖ Si+1, concatenated with no separator. That is what lets a
// resume verify the statements already applied are the same statements in the
// same order, rather than merely the same count.
//
// Each Sk is the statement's SOURCE text, from its first meaningful token
// through its terminating semicolon, verbatim. Not the executor's normalized
// form: measured against the pinned Atlas community binary v1.3.0,
//
//	CREATE TABLE q (id int)
//	;
//
// hashes as "CREATE TABLE q (id int)\n;" and not as "CREATE TABLE q (id int);".
// Comments preceding a statement are excluded. See stokaro/ptah#1196.
//
// A null is returned for anything that is not a partial application, which is
// what that binary writes: nothing applied has no prefix to record, and a clean
// success has nothing to resume.
func (m *Migrator) atlasPartialHashes(body migrationsplit.Body, applied, total int) any {
	hashes, ok := atlasPartialHashValues(m.prefixHashes(body, applied), total)
	if !ok {
		return m.atlasNullJSONValue()
	}
	return m.atlasPartialHashesJSON(hashes)
}

// atlasDirtyPartialHashes preserves enough metadata to validate a later
// resume. Atlas-compatible clean up completion still writes null, while a
// Ptah-owned dirty down row keeps its cumulative prefix even when the whole
// down body committed and a later safety check prevented finalization.
func (m *Migrator) atlasDirtyPartialHashes(
	body migrationsplit.Body,
	direction MigrationDirection,
	applied,
	total int,
) any {
	if direction == MigrationDirectionUp {
		return m.atlasPartialHashes(body, applied, total)
	}
	hashes := m.prefixHashes(body, applied)
	if hashes == nil {
		return m.atlasNullJSONValue()
	}
	return m.atlasPartialHashesJSON(hashes)
}

// atlasPartialHashesJSON encodes hashes for the row. A list too long for the
// write that carries it is recorded as null ([recordedHashesLimit]): a retry
// then goes on only where the whole file is the one that failed, as for any
// row with no partial_hashes.
func (m *Migrator) atlasPartialHashesJSON(hashes []string) any {
	encoded, err := json.Marshal(hashes)
	if err == nil && !recordsHashes(m.revisionTable(), encoded) {
		return m.atlasNullJSONValue()
	}
	if err != nil {
		// json.Marshal of []string cannot fail; falling back to the null keeps
		// the failure-recording path from turning a migration failure into a
		// second, unrelated one.
		return m.atlasNullJSONValue()
	}
	return m.atlasJSONValue(string(encoded))
}

// atlasPartialHashValues returns hashes, the digests of the statements that
// ran, where they are a part of a body of total statements, and reports false
// where they are none or the whole body: Atlas writes null for both.
func atlasPartialHashValues(hashes []string, total int) ([]string, bool) {
	if len(hashes) == 0 || len(hashes) >= total {
		return nil, false
	}
	return hashes, true
}

// prefixHashes returns the digest chain of body through applied, the whole body
// included when applied is its last statement. Atlas writes null for a clean
// full application, but native dirty rows need the full-prefix form when
// statement execution finished and a later safety check blocked completion. It
// is nil where nothing was applied and where the statements cannot be
// recovered.
func (m *Migrator) prefixHashes(body migrationsplit.Body, applied int) []string {
	if applied <= 0 {
		// Nothing needs the body split.
		return nil
	}
	return firstHashes(m.bodyHashes.chain(body, m.grammar()), applied)
}

// firstHashes returns the first applied digests of chain, or nil where chain
// does not hold that many.
func firstHashes(chain []string, applied int) []string {
	if applied <= 0 {
		return nil
	}
	if len(chain) < applied {
		// The executor counted more statements than the source split finds.
		// Recording a prefix shorter than the one that ran would tell a resume
		// that fewer statements are committed than really are, so the honest
		// answer is the null the column already carried.
		return nil
	}
	return chain[:applied:applied]
}

// bodyHashes keeps the digest chain of the body that is running. Every record
// of a statement carries the digest of the statements before it, and the chain
// needs the whole body split, so a body of 3000 statements would be split 3000
// times. A nil value keeps nothing.
type bodyHashes struct {
	mu      sync.Mutex
	body    migrationsplit.Body
	dialect string
	hashes  []string
}

// chain returns the digests of every prefix of body, which grammar splits. The
// caller must not change them.
func (b *bodyHashes) chain(body migrationsplit.Body, grammar bodyGrammar) []string {
	if b == nil {
		return hashChain(grammar.sourceStatements(body))
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.hashes) == 0 || b.dialect != grammar.dialect || b.body != body {
		b.body, b.dialect, b.hashes = body, grammar.dialect, hashChain(grammar.sourceStatements(body))
	}
	return b.hashes
}

// hashChain returns one digest for each statement, over the text of that
// statement and all before it.
func hashChain(statements []sqlutil.SourceStatement) []string {
	hashes := make([]string, 0, len(statements))
	digest := sha256.New()
	for _, statement := range statements {
		digest.Write([]byte(statement.Text))
		hashes = append(hashes, partialHashPrefix+base64.StdEncoding.EncodeToString(digest.Sum(nil)))
	}
	return hashes
}

func parseNativeDirtyChecksum(value string) (string, bool, error) {
	digest, ok := strings.CutPrefix(value, nativeDirtyChecksumPrefix)
	if !ok {
		return "", false, nil
	}
	if err := validatePartialHash(digest); err != nil {
		return "", true, err
	}
	return digest, true, nil
}

func parseAtlasPartialHashes(value any) ([]string, error) {
	var raw string
	switch typed := value.(type) {
	case nil:
		return nil, nil
	case string:
		raw = typed
	case []byte:
		raw = string(typed)
	default:
		return nil, fmt.Errorf("unsupported Atlas partial_hashes value %T", value)
	}
	raw = strings.TrimSpace(raw)
	if raw == "" || raw == atlasNullJSON {
		return nil, nil
	}
	var hashes []string
	if err := json.Unmarshal([]byte(raw), &hashes); err != nil {
		return nil, fmt.Errorf("invalid Atlas partial_hashes: %w", err)
	}
	for _, hash := range hashes {
		if err := validatePartialHash(hash); err != nil {
			return nil, fmt.Errorf("invalid Atlas partial_hashes entry: %w", err)
		}
	}
	return hashes, nil
}

func validatePartialHash(value string) error {
	encoded, ok := strings.CutPrefix(value, partialHashPrefix)
	if !ok {
		return fmt.Errorf("digest %q is missing the %q prefix", value, partialHashPrefix)
	}
	digest, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return fmt.Errorf("digest %q is not valid base64: %w", value, err)
	}
	if len(digest) != sha256.Size {
		return fmt.Errorf("digest %q decodes to %d bytes, expected %d", value, len(digest), sha256.Size)
	}
	return nil
}
