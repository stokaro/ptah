package compare

import (
	"slices"
	"strings"

	"ptah.run/internal/lexer"
)

// qualifyViewColumns is body, a normalized view body, with each column it
// names without a relation written with the relation that holds it, as a
// server that rewrites view expressions stores it, where dialect's descriptor
// states [descriptor.Comparison.ViewExpressionsRewritten]. Any other dialect,
// and a comparison that knows no declared columns, gets body unchanged.
//
// MySQL 26.10 and MariaDB 12.3 store `WITH c AS (SELECT id FROM t) SELECT
// c.id FROM c JOIN t ON t.id = c.id` as with c as (select t.id AS id from t)
// select c.id ..., every column with its relation. The comparison keeps a
// qualifier the declaration writes anywhere in the body ([keptQualifiers]), so
// a declaration that writes t.id in one query block and id in another reads as
// another query than the stored body. Qualified here on both sides, the two
// read alike.
//
// A column is qualified as the server resolves it: by the one relation of its
// own query block that holds it, and where none does, by one of the block that
// holds the block, outward. It is left as written where that cannot be read
// for certain: two relations of a block hold it, as the two sides of a USING
// list do; a relation's columns are not declared, as those of a common table
// expression, a derived table without a column list or a table of another
// database without an alias are not; or the select list of the block gives an
// expression the same name, which GROUP BY, HAVING or ORDER BY may read
// instead.
//
// Each USING list is written as the ON condition the server stores, which
// after another join names the column of the relation on the left that gives
// it; see [queryBlocks.joinUsing].
func qualifyViewColumns(body, dialect string, columns relationColumns) string {
	if columns == nil || !comparisonOf(dialect).ViewExpressionsRewritten {
		return body
	}
	tokens := viewTokens(body, dialect)
	blocks := readQueryBlocks(body, tokens, columns)
	edits := blocks.edits
	for i := range tokens {
		if !blocks.bareColumn(tokens, i) {
			continue
		}
		if qualifier, ok := blocks.resolve(blocks.of[i], strings.ToLower(tokens[i].Value)); ok {
			edits = append(edits, bodyEdit{start: tokens[i].Start, end: tokens[i].Start, text: qualifier + "."})
		}
	}
	return applyEdits(body, edits)
}

// viewQueryBlock is one query block of a view body: the block that holds it,
// the relations of its FROM clause, the names its select list gives, and the
// relation that gives each column its FROM clause holds, "" where two give
// it. opaque says a column cannot be read here: the clause holds a USING list
// this cannot place, whose right relation gives nothing. A NATURAL join needs
// no such mark: a column both sides hold is given twice, so it is not read,
// and any other column is given once, by the side that holds it. union says
// the block is a branch of a UNION, EXCEPT or INTERSECT.
type viewQueryBlock struct {
	parent    int
	relations []blockRelation
	given     []givenName
	provided  map[string]string
	opaque    bool
	union     bool
}

// givenName is a name the select list of a query block gives an expression:
// the name in lower case, the index of its token, and the tokens of the
// expression.
type givenName struct {
	name       string
	at         int
	expression tokenRange
}

// gives reports whether the select list of block gives the name name.
func (q queryBlocks) gives(block int, name string) bool {
	return slices.ContainsFunc(q.blocks[block].given, func(given givenName) bool { return given.name == name })
}

// blockRelation is one relation of a FROM clause: the name a column of it is
// qualified with, and its declared columns in lower case, with known false
// where they are not declared.
type blockRelation struct {
	qualifier string
	columns   []string
	known     bool
}

// queryBlocks are the query blocks of a body. For each token it records the
// block that holds it, how many parentheses of that block are open around it,
// and whether it names something other than a column: a relation, an alias, a
// common table expression, a window, or a name of a USING list or of a
// derived table's column list.
//
// edits write each USING list as the ON condition the server stores; see
// [queryBlocks.joinUsing].
type queryBlocks struct {
	blocks []viewQueryBlock
	of     []int
	depth  []int
	named  []bool
	edits  []bodyEdit
}

// readQueryBlocks reads the query blocks of body. The top of the body is
// block 0. A subquery is a block of its own, and so is each branch a UNION,
// EXCEPT or INTERSECT adds at a block's own level. The parentheses of a
// subquery belong to the block that holds it.
func readQueryBlocks(body string, tokens []lexer.Token, columns relationColumns) queryBlocks {
	q := queryBlocks{
		blocks: []viewQueryBlock{{parent: -1}},
		of:     make([]int, len(tokens)),
		depth:  make([]int, len(tokens)),
		named:  make([]bool, len(tokens)),
	}
	type frame struct{ block, depth int }
	stack := []frame{{}}
	for i := range tokens {
		top := stack[len(stack)-1]
		q.of[i], q.depth[i] = top.block, top.depth
		switch {
		case isOperator(tokens, i, "(") && isWord(tokens, i+1, "select", "with"):
			q.blocks = append(q.blocks, viewQueryBlock{parent: top.block})
			stack = append(stack, frame{block: len(q.blocks) - 1})
		case isOperator(tokens, i, "("):
			stack = append(stack, frame{block: top.block, depth: top.depth + 1})
		case isOperator(tokens, i, ")") && len(stack) > 1:
			stack = stack[:len(stack)-1]
			q.of[i], q.depth[i] = stack[len(stack)-1].block, stack[len(stack)-1].depth
		case top.depth == 0 && isWord(tokens, i, "union", "except", "intersect"):
			q.blocks[top.block].union = true
			q.blocks = append(q.blocks, viewQueryBlock{parent: q.blocks[top.block].parent, union: true})
			stack[len(stack)-1].block = len(q.blocks) - 1
		}
	}
	ctes := q.readCommonTableExpressions(tokens)
	for block := range q.blocks {
		q.readBlock(body, tokens, block, columns, ctes)
	}
	return q
}

// readCommonTableExpressions marks the names and column lists of the common
// table expressions each WITH clause defines, and answers their names in
// lower case.
func (q *queryBlocks) readCommonTableExpressions(tokens []lexer.Token) []string {
	var names []string
	for i := range tokens {
		if !isWord(tokens, i, "with") {
			continue
		}
		next := i + 1
		if isWord(tokens, next, "recursive") {
			next++
		}
		for isName(tokens, next) {
			q.named[next] = true
			names = append(names, strings.ToLower(tokens[next].Value))
			after := q.markList(tokens, next+1)
			if !isWord(tokens, after, "as") || !isOperator(tokens, after+1, "(") {
				break
			}
			closing := matchingParenthesis(tokens, after+1)
			if closing < 0 || !isOperator(tokens, closing+1, ",") {
				break
			}
			next = closing + 2
		}
	}
	return names
}

// markList marks the names of a list in parentheses at index, and answers the
// index after it: index itself where no list opens there.
func (q *queryBlocks) markList(tokens []lexer.Token, index int) int {
	if !isOperator(tokens, index, "(") {
		return index
	}
	closing := matchingParenthesis(tokens, index)
	if closing < 0 {
		return index
	}
	for j := index; j <= closing; j++ {
		q.named[j] = true
	}
	return closing + 1
}

// readBlock reads the select list, the FROM clause and the windows of block.
func (q *queryBlocks) readBlock(body string, tokens []lexer.Token, block int, columns relationColumns, ctes []string) {
	low, high := q.blockRange(block)
	if low < 0 {
		return
	}
	selectAt, fromAt := q.readClauses(tokens, block, low, high)
	if selectAt < 0 {
		return
	}
	end := fromAt
	if end < 0 {
		end = high
	}
	items, _ := selectItems(tokens, selectAt, end)
	for _, item := range items {
		if name, ok := aliasOf(body, tokens, item); ok {
			q.blocks[block].given = append(q.blocks[block].given, givenName{
				name:       strings.ToLower(name.value),
				at:         name.to - 1,
				expression: tokenRange{start: name.start, end: name.from},
			})
			q.named[name.to-1] = true
		}
	}
	if fromAt >= 0 {
		q.readFrom(body, tokens, block, fromAt+1, high, columns, ctes)
	}
}

// blockRange answers the index of the first token of block and the index
// after its last, or -1 for both where it has none.
func (q *queryBlocks) blockRange(block int) (low, high int) {
	low, high = -1, -1
	for i, of := range q.of {
		if of == block {
			high = i + 1
			if low < 0 {
				low = i
			}
		}
	}
	return low, high
}

// readClauses answers the index of the SELECT and the FROM of block from low
// to before high, -1 where there is none, and marks the names its windows and
// the ORDER BY of a set operation read.
func (q *queryBlocks) readClauses(tokens []lexer.Token, block, low, high int) (selectAt, fromAt int) {
	selectAt, fromAt = -1, -1
	for i := low; i < high; i++ {
		switch {
		case q.of[i] != block:
		case isWord(tokens, i, "over"):
			q.markWindowRead(tokens, i)
		case q.depth[i] != 0:
		case selectAt < 0 && isWord(tokens, i, "select"):
			selectAt = i
		case selectAt >= 0 && fromAt < 0 && isWord(tokens, i, "from"):
			fromAt = i
		case isWord(tokens, i, "window"):
			q.markWindows(tokens, i+1)
		case q.blocks[block].union && (isWord(tokens, i, "order") && isWord(tokens, i+1, "by") || isWord(tokens, i, "limit")):
			q.markSetOrder(block, i, high)
		}
	}
	return selectAt, fromAt
}

// markSetOrder marks the names of block from index to high: the ORDER BY or
// LIMIT that ends the last branch of a set operation orders the whole result,
// and reads the names of its columns, which both servers store without a
// relation: `... UNION ALL SELECT id FROM u ORDER BY id` is stored with order
// by id.
func (q *queryBlocks) markSetOrder(block, index, high int) {
	for j := index; j < high; j++ {
		if q.of[j] == block {
			q.named[j] = true
		}
	}
}

// markWindows marks the names a WINDOW clause from index defines.
func (q *queryBlocks) markWindows(tokens []lexer.Token, index int) {
	for isName(tokens, index) && isWord(tokens, index+1, "as") && isOperator(tokens, index+2, "(") {
		q.named[index] = true
		closing := matchingParenthesis(tokens, index+2)
		if closing < 0 || !isOperator(tokens, closing+1, ",") {
			return
		}
		index = closing + 2
	}
}

// markWindowRead marks the window an OVER at index reads by name, bare or
// first in its parentheses.
func (q *queryBlocks) markWindowRead(tokens []lexer.Token, index int) {
	name := index + 1
	if isOperator(tokens, name, "(") {
		name++
		if isWord(tokens, name, "partition", "order", "rows", "range", "groups") {
			return
		}
	}
	if isName(tokens, name) {
		q.named[name] = true
	}
}

// fromChain is the relations of a FROM clause from FROM or a comma that
// separates relations to the next: each joined to everything before it, as a
// comma binds looser than JOIN. pending is the relation read last, whose ON
// or USING has not been read yet, and right says its join is a RIGHT JOIN.
// A group of joins in parentheses is read as part of the chain, so a USING
// list inside one whose column a relation before the group holds too is not
// placed.
type fromChain struct {
	provided map[string]string
	pending  *blockRelation
	right    bool
}

// commit adds the columns of the pending relation to those the chain gives,
// each a second relation also gives marked "".
func (c *fromChain) commit() {
	if c.pending == nil {
		return
	}
	for _, column := range c.pending.columns {
		if _, twice := c.provided[column]; twice {
			c.provided[column] = ""
			continue
		}
		c.provided[column] = c.pending.qualifier
	}
	c.pending = nil
}

// endChain adds what chain gives to what the FROM clause of block gives, and
// starts chain over.
func (q *queryBlocks) endChain(block int, chain *fromChain) {
	chain.commit()
	provided := q.blocks[block].provided
	for column, qualifier := range chain.provided {
		if _, twice := provided[column]; twice {
			qualifier = ""
		}
		provided[column] = qualifier
	}
	*chain = fromChain{provided: make(map[string]string)}
}

// readFrom reads the relations of the FROM clause of block from index, up to
// high or a word that starts another clause at the block's own level. A
// relation follows FROM, a join keyword, or a comma outside an ON condition.
func (q *queryBlocks) readFrom(body string, tokens []lexer.Token, block, index, high int, columns relationColumns, ctes []string) {
	q.blocks[block].provided = make(map[string]string)
	chain := fromChain{provided: make(map[string]string)}
	defer q.endChain(block, &chain)
	expectRelation, onDepth := true, -1
	for i := index; i < high; i++ {
		if q.of[i] != block {
			continue
		}
		switch {
		case q.endsFrom(tokens, i):
			return
		case isWord(tokens, i, "using"):
			end := q.markList(tokens, i+1)
			q.joinUsing(body, tokens, block, &chain, i, end)
			i = end - 1
		case isWord(tokens, i, "on"):
			chain.commit()
			expectRelation, onDepth = false, q.depth[i]
		case isWord(tokens, i, "join", "straight_join"):
			chain.commit()
			chain.right = isWord(tokens, i-1, "right") || isWord(tokens, i-1, "outer") && isWord(tokens, i-2, "right")
			expectRelation, onDepth = true, -1
		case isOperator(tokens, i, ","):
			if onDepth < 0 || q.depth[i] <= onDepth {
				q.endChain(block, &chain)
				expectRelation, onDepth = true, -1
			}
		case isOperator(tokens, i, ")"):
			if q.depth[i] < onDepth {
				onDepth = -1
			}
		case expectRelation && opensQuery(tokens, i):
			var relation blockRelation
			i, relation = q.readDerived(tokens, i)
			q.addRelation(block, &chain, relation)
			expectRelation = false
		case expectRelation && isName(tokens, i) && !isWord(tokens, i, "lateral"):
			var relation blockRelation
			i, relation = q.readRelation(tokens, i, columns, ctes)
			q.addRelation(block, &chain, relation)
			expectRelation = false
		}
	}
}

// endsFrom reports whether the token at index starts a clause after the FROM
// clause of its block.
func (q *queryBlocks) endsFrom(tokens []lexer.Token, index int) bool {
	return q.depth[index] == 0 && isWord(tokens, index, "where", "group", "having", "order", "limit", "window", "union",
		"except", "intersect", "for", "lock", "into")
}

// opensQuery reports whether the token at index is a parenthesis that opens a
// query.
func opensQuery(tokens []lexer.Token, index int) bool {
	return isOperator(tokens, index, "(") && isWord(tokens, index+1, "select", "with")
}

// addRelation adds relation to the relations of block and makes it the one
// chain reads next.
func (q *queryBlocks) addRelation(block int, chain *fromChain, relation blockRelation) {
	chain.commit()
	q.blocks[block].relations = append(q.blocks[block].relations, relation)
	chain.pending = &relation
}

// joinUsing reads the USING list from at to before end as the join of the
// pending relation of chain to the relations before it, and writes the list
// as the ON condition the server stores.
//
// The column of the left side is the one relation there that gives it: MySQL
// 26.10 and MariaDB 12.3 store `t JOIN u ON u.id = t.id JOIN w USING (b)`,
// where only u holds b, as ... join w on u.b = w.b, and `t JOIN u USING (id)
// JOIN w USING (id)` as ... join w on t.id = w.id, since the first USING
// list gives id from t. A RIGHT JOIN's list gives the column of its right
// relation instead, so `t RIGHT JOIN u USING (id) JOIN w USING (id)` is stored
// with u.id = w.id. Where a side cannot be read, the block is opaque and the
// list is left as written.
func (q *queryBlocks) joinUsing(body string, tokens []lexer.Token, block int, chain *fromChain, at, end int) {
	right := chain.pending
	chain.pending = nil
	if right == nil || !right.known || end <= at+1 {
		q.blocks[block].opaque = true
		return
	}
	listed := usingColumns(body, tokens[at+2:end-1])
	conditions := make([]string, 0, len(listed))
	names := make([]string, 0, len(listed))
	for _, column := range listed {
		name := strings.ToLower(column)
		left := chain.provided[name]
		if left == "" || !slices.Contains(right.columns, name) {
			q.blocks[block].opaque = true
			return
		}
		conditions = append(conditions, left+"."+column+" = "+right.qualifier+"."+column)
		names = append(names, name)
	}
	q.edits = append(q.edits, bodyEdit{start: tokens[at].Start, end: tokens[end-1].End, text: "on " + strings.Join(conditions, " and ")})
	for _, column := range right.columns {
		_, given := chain.provided[column]
		switch {
		case slices.Contains(names, column) && chain.right:
			chain.provided[column] = right.qualifier
		case slices.Contains(names, column):
		case given:
			chain.provided[column] = ""
		default:
			chain.provided[column] = right.qualifier
		}
	}
}

// readDerived reads the derived table whose query opens at index, and answers
// the index of its last token, its alias or its column list, and the
// relation. Its columns are those of the list, and not declared without one.
func (q *queryBlocks) readDerived(tokens []lexer.Token, index int) (int, blockRelation) {
	closing := matchingParenthesis(tokens, index)
	if closing < 0 {
		return index, blockRelation{}
	}
	alias := closing + 1
	if isWord(tokens, alias, "as") {
		alias++
	}
	if !isName(tokens, alias) || relationFollows(tokens, alias) {
		return closing, blockRelation{}
	}
	q.named[alias] = true
	relation := blockRelation{qualifier: strings.ToLower(tokens[alias].Value)}
	end := q.markList(tokens, alias+1)
	if end > alias+1 {
		for j := alias + 2; j < end-1; j++ {
			if isName(tokens, j) {
				relation.columns = append(relation.columns, strings.ToLower(tokens[j].Value))
			}
		}
		relation.known = true
	}
	return end - 1, relation
}

// readRelation reads the relation named at index and its alias, and answers
// the index of its last token and the relation. The columns of a common table
// expression, and of a relation another database qualifies without an alias,
// are not declared here.
func (q *queryBlocks) readRelation(tokens []lexer.Token, index int, columns relationColumns, ctes []string) (int, blockRelation) {
	end := index + 1
	for isOperator(tokens, end, ".") && isName(tokens, end+1) {
		end += 2
	}
	var name strings.Builder
	for j := index; j < end; j++ {
		q.named[j] = true
		name.WriteString(strings.ToLower(tokens[j].Value))
	}
	relation := blockRelation{qualifier: strings.ToLower(tokens[end-1].Value)}
	if !slices.Contains(ctes, name.String()) {
		relation.columns, relation.known = columns(name.String())
	}
	alias := end
	if isWord(tokens, alias, "as") {
		alias++
	}
	last := end - 1
	switch {
	case isName(tokens, alias) && !relationFollows(tokens, alias):
		q.named[alias] = true
		relation.qualifier = strings.ToLower(tokens[alias].Value)
		last = alias
	case end-index > 1:
		relation.known = false
	}
	return last, relation
}

// relationFollows reports whether the word at index, in the place of a
// relation's alias, starts what follows the relation instead.
func relationFollows(tokens []lexer.Token, index int) bool {
	return isWord(tokens, index, "natural", "straight_join", "group", "order", "having", "limit", "union", "except",
		"intersect", "window", "for", "lock", "into", "use", "force", "ignore", "partition", "full", "outer", "join")
}

// columnKeywords are words a normalized body writes without quotes that are
// never read as a column here: a column named like one of them is left as
// written.
var columnKeywords = []string{
	"and", "or", "xor", "not", "is", "null", "true", "false", "unknown", "in", "between", "like", "regexp", "rlike",
	"escape", "case", "when", "then", "else", "end", "distinct", "all", "any", "some", "exists", "by", "asc", "desc",
	"interval", "with", "recursive", "over", "rows", "range", "groups", "preceding", "following", "current", "row",
	"unbounded", "div", "mod", "binary", "collate", "charset", "char", "character", "set", "separator", "lateral",
	"natural", "outer", "full",
	"both", "leading", "trailing", "default", "share", "update", "of",
	"nowait", "skip", "locked", "dual", "signed", "unsigned", "decimal", "nchar", "values",
}

// viewGrammarWord recognizes contextual keywords. In SELECT x.id, date,
// a declared column named date still needs its table qualifier.
func viewGrammarWord(tokens []lexer.Token, i int) bool {
	switch {
	case isWord(tokens, i, "date", "time", "timestamp"):
		return i+1 < len(tokens) && tokens[i+1].Type == lexer.TokenString
	case isWord(tokens, i, "offset"):
		return isWord(tokens, i-2, "limit")
	case isWord(tokens, i, "year", "quarter", "month", "week", "day", "hour", "minute", "second", "microsecond"):
		if isOperator(tokens, i-1, "(") && isWord(tokens, i-2, "extract", "timestampadd", "timestampdiff") {
			return true
		}
		// An interval unit follows the value. The value itself may also
		// be a column named day, as in INTERVAL day DAY.
		if i < 2 || isWord(tokens, i-1, "interval") {
			return false
		}
		for j, depth := i-1, 0; j >= 0; j-- {
			switch {
			case isOperator(tokens, j, ")"):
				depth++
			case isOperator(tokens, j, "("):
				if depth == 0 {
					return false
				}
				depth--
			case depth != 0:
			case isWord(tokens, j, "interval"):
				return true
			case isOperator(tokens, j, ",") || isWord(tokens, j, "select", "from", "where", "and", "or", "order", "group", "on"):
				return false
			}
		}
	}
	return false
}

// bareColumn reports whether the token at index may name a column without a
// relation: a name no dot touches, that calls nothing, that no AS makes an
// alias, that is no number and no keyword, and that names no relation,
// alias, window or list.
func (q queryBlocks) bareColumn(tokens []lexer.Token, index int) bool {
	if q.named[index] || !isName(tokens, index) || isOperator(tokens, index-1, ".") || isOperator(tokens, index+1, ".") ||
		isOperator(tokens, index+1, "(") || isWord(tokens, index-1, "as") || isWord(tokens, index, columnKeywords...) || viewGrammarWord(tokens, index) {
		return false
	}
	value := tokens[index].Value
	return value != "" && (value[0] < '0' || value[0] > '9')
}

// resolve answers the qualifier of the relation that gives the column named
// name to a reference in block: the one relation of the block's FROM clause
// that gives it, a USING list counted as giving it from one side, or failing
// that the one of the block that holds the block, outward. It answers false
// where a block reached is opaque or holds a relation whose columns are not
// declared, where two relations of a block give the column, and where the
// select list of the reference's own block gives an expression the name.
func (q queryBlocks) resolve(block int, name string) (string, bool) {
	if q.gives(block, name) {
		return "", false
	}
	for current := block; current >= 0; current = q.blocks[current].parent {
		reached := q.blocks[current]
		if reached.opaque || slices.ContainsFunc(reached.relations, func(relation blockRelation) bool { return !relation.known }) {
			return "", false
		}
		if qualifier, ok := reached.provided[name]; ok {
			return qualifier, qualifier != ""
		}
	}
	return "", false
}

// bindingQualifiers answers the start of each qualifier of body, a
// normalized view body, that decides which column the reference it stands in
// reads. Where dialect's descriptor does not state
// [descriptor.Comparison.ViewExpressionsRewritten], it answers none.
//
// The first is a qualifier that names no relation of the query block it
// stands in and a relation of a block that holds that block: an outer
// reference, as a correlated subquery reads a column of the row around it.
// MySQL 26.10 and MariaDB 12.3 store `SELECT (SELECT COUNT(*) FROM u WHERE
// u.k = t.b) FROM t` with `t`.`b`, and `... WHERE u.k = b` with `u`.`b`, as a
// bare column is read from the block's own relations first. Taken off the
// stored body, t.b reads as the declared b, and two views that count other
// rows compare equal; kept, a declared bare b is read by
// [qualifyViewColumns], which qualifies it as the server does.
//
// The second is a qualifier of a column whose name the select list of its
// block gives another expression, where a bare name reads that expression
// first; see [aliasReading.readsSelectAlias]. Both servers store `SELECT a
// AS k FROM t ORDER BY t.k` with order by `t`.`k`, the column, and `...
// ORDER BY k` with order by `t`.`a`, the expression k names. Taken off, t.k
// reads as the declared k, and two views in another order compare equal.
func bindingQualifiers(body, dialect string) map[int]bool {
	comparison := comparisonOf(dialect)
	if !comparison.ViewExpressionsRewritten {
		return nil
	}
	tokens := viewTokens(body, dialect)
	blocks := readQueryBlocks(body, tokens, func(string) ([]string, bool) { return nil, false })
	reading := aliasReading{contexts: aliasContexts(tokens), windowOrder: comparison.WindowOrderReadsSelectAliases}
	binding := make(map[int]bool)
	for i := range tokens {
		if blocks.named[i] || !isName(tokens, i) || !isOperator(tokens, i+1, ".") || isOperator(tokens, i-1, ".") {
			continue
		}
		qualifier := strings.ToLower(unquotedName(tokens[i].Value))
		if blocks.readsOuter(blocks.of[i], qualifier) || reading.readsSelectAlias(tokens, i) && blocks.hides(tokens, i, qualifier) {
			binding[tokens[i].Start] = true
		}
	}
	return binding
}

// readsOuter reports whether qualifier names no relation of block and a
// relation of a block that holds it.
func (q queryBlocks) readsOuter(block int, qualifier string) bool {
	names := func(block int) bool {
		return slices.ContainsFunc(q.blocks[block].relations, func(relation blockRelation) bool {
			return relation.qualifier == qualifier
		})
	}
	if names(block) {
		return false
	}
	for current := q.blocks[block].parent; current >= 0; current = q.blocks[current].parent {
		if names(current) {
			return true
		}
	}
	return false
}

// hides reports whether the select list of the block of the column written
// at index with qualifier, its name two tokens on, gives that name to an
// expression other than the column itself, so that the name alone reads the
// expression.
func (q queryBlocks) hides(tokens []lexer.Token, index int, qualifier string) bool {
	if !isName(tokens, index+2) {
		return false
	}
	name := strings.ToLower(unquotedName(tokens[index+2].Value))
	column := qualifier + " . " + name
	return slices.ContainsFunc(q.blocks[q.of[index]].given, func(given givenName) bool {
		return given.name == name && spelling(tokens, given.expression) != column
	})
}

// spelling is the tokens of span in lower case without quotes, one space
// apart, without the parentheses around all of them.
func spelling(tokens []lexer.Token, span tokenRange) string {
	for isOperator(tokens, span.start, "(") && matchingParenthesis(tokens, span.start) == span.end-1 {
		span = tokenRange{start: span.start + 1, end: span.end - 1}
	}
	words := make([]string, 0, span.end-span.start)
	for i := span.start; i < span.end; i++ {
		words = append(words, strings.ToLower(unquotedName(tokens[i].Value)))
	}
	return strings.Join(words, " ")
}

// orderByGivenNames is body, a canonical view body, with each whole item of
// an ORDER BY that reads a name the select list of its query block gives
// written as that name, where dialect's descriptor states
// [descriptor.Comparison.ViewExpressionsRewritten]. It reads the ORDER BY of
// a block, and that of a window where the descriptor states
// [descriptor.Comparison.WindowOrderReadsSelectAliases], the places a bare
// name reads a given name before a column ([aliasReading.readsSelectAlias]); see
// [orderNames.of] for the name an item reads. The ORDER BY of a whole
// UNION reads the names of its result and is left as written.
//
// Both servers store an ORDER BY item that names an expression of the select
// list with the expression: `SELECT a AS k FROM t ORDER BY k` as ... order by
// `t`.`a`, MySQL inside a derived table or beside GROUP BY with `k`. The two
// order alike, and written as the name on both sides they compare alike.
func orderByGivenNames(body, dialect string) string {
	comparison := comparisonOf(dialect)
	if !comparison.ViewExpressionsRewritten || !strings.Contains(body, "order by") {
		return body
	}
	tokens := viewTokens(body, dialect)
	blocks := readQueryBlocks(body, tokens, func(string) ([]string, bool) { return nil, false })
	reading := aliasReading{contexts: aliasContexts(tokens), windowOrder: comparison.WindowOrderReadsSelectAliases}
	names := make(map[int]orderNames)
	var edits []bodyEdit
	for i := 1; i < len(tokens); i++ {
		if blocks.named[i] || !isWord(tokens, i-1, "by") && !isOperator(tokens, i-1, ",") || !reading.orders(i-1) {
			continue
		}
		block := blocks.of[i]
		if _, read := names[block]; !read {
			names[block] = blocks.orderNames(tokens, block)
		}
		item := tokenRange{start: i, end: orderItemEnd(tokens, i)}
		if name, ok := names[block].of(spelling(tokens, item)); ok {
			edits = append(edits, bodyEdit{start: tokens[item.start].Start, end: tokens[item.end-1].End, text: name})
		}
	}
	return applyEdits(body, edits)
}

// orderNames is what an ORDER BY item of one query block reads among the
// names its select list gives: for each given name, and for the spelling of
// each expression given a name, the first name given to that expression,
// spelled as the select list writes it. It is read once for a block, so a
// body of n select items and n ORDER BY items spells each expression once
// rather than n times.
type orderNames struct {
	names       map[string]string
	expressions map[string]string
}

// orderNames reads the [orderNames] of block.
func (q queryBlocks) orderNames(tokens []lexer.Token, block int) orderNames {
	given := q.blocks[block].given
	spelled := make([]string, len(given))
	names := orderNames{names: make(map[string]string, len(given)), expressions: make(map[string]string, len(given))}
	for i, name := range given {
		spelled[i] = spelling(tokens, name.expression)
		if _, ok := names.expressions[spelled[i]]; !ok {
			names.expressions[spelled[i]] = tokens[name.at].Value
		}
	}
	for i, name := range given {
		if _, ok := names.names[name.name]; !ok {
			names.names[name.name] = names.expressions[spelled[i]]
		}
	}
	return names
}

// of answers the name an ORDER BY item that spells written reads: the first
// name given to the expression a given name names, where the item is one, in
// parentheses or not, and otherwise the first name given to the expression
// the item spells. Both servers read ORDER BY (k) beside a AS k as the name.
// A given name reads its own expression before a column, so `a` beside
// `a AS id, s AS a` reads s. Two names given one expression order alike, and
// both servers store `SELECT a AS k, a AS m FROM t ORDER BY m` with order by
// `t`.`a`, so m, k and a all read k there.
func (n orderNames) of(written string) (string, bool) {
	if name, ok := n.names[written]; ok {
		return name, true
	}
	name, ok := n.expressions[written]
	return name, ok
}

// orderItemEnd answers the index after the ORDER BY item that starts at
// start: the comma, direction, LIMIT or frame that ends it, the parenthesis
// that closes the level it stands in, or the end of the body.
func orderItemEnd(tokens []lexer.Token, start int) int {
	depth := 0
	for i := start; i < len(tokens); i++ {
		switch {
		case isOperator(tokens, i, "("):
			depth++
		case isOperator(tokens, i, ")"):
			if depth == 0 {
				return i
			}
			depth--
		case depth == 0 && (isOperator(tokens, i, ",") || isWord(tokens, i, "asc", "desc", "limit", "rows", "range", "groups")):
			return i
		}
	}
	return len(tokens)
}

// aliasContext says where a token stands, as far as a name there may read a
// name the select list of its query block gives before a column.
type aliasContext uint8

const (
	// aliasNone is any other place: a bare name reads a column.
	aliasNone aliasContext = iota
	// aliasHaving is the HAVING of a block, outside the arguments of an
	// aggregate: a bare name anywhere reads a given name first.
	aliasHaving
	// aliasOrder is the level of a block's ORDER BY: a bare name that is a
	// whole item reads a given name first.
	aliasOrder
	// aliasWindowOrder is the level of the ORDER BY of a window: a bare name
	// that is a whole item reads a given name first where
	// [descriptor.Comparison.WindowOrderReadsSelectAliases] says so.
	aliasWindowOrder
)

// aggregateFunctions are the calls whose arguments HAVING reads as columns:
// MySQL 26.10 and MariaDB 12.3 store HAVING MAX(k) > 1 beside a AS k with
// max(`t`.`k`), and HAVING ABS(k) > 1 with abs(`k`), the given name.
var aggregateFunctions = []string{
	"avg", "bit_and", "bit_or", "bit_xor", "count", "group_concat", "json_arrayagg", "json_objectagg", "max", "min",
	"std", "stddev", "stddev_pop", "stddev_samp", "sum", "var_pop", "var_samp", "variance",
}

// aliasContexts answers the [aliasContext] of each token. A parenthesis
// belongs to the level around it. A subquery starts a level of its own, and
// so does a window; the arguments of an aggregate stand in no context, and any
// other parentheses in HAVING keep it.
func aliasContexts(tokens []lexer.Token) []aliasContext {
	type level struct {
		block, window bool
		context       aliasContext
	}
	contexts := make([]aliasContext, len(tokens))
	stack := []level{{block: true}}
	for i := range tokens {
		top := &stack[len(stack)-1]
		switch {
		case isOperator(tokens, i, "("):
			contexts[i] = top.context
			inner := level{}
			switch {
			case isWord(tokens, i+1, "select", "with"):
				inner.block = true
			case isWord(tokens, i-1, "over"):
				inner.window = true
			case top.context == aliasHaving && !isWord(tokens, i-1, aggregateFunctions...):
				inner.context = aliasHaving
			}
			stack = append(stack, inner)
			continue
		case isOperator(tokens, i, ")") && len(stack) > 1:
			stack = stack[:len(stack)-1]
			contexts[i] = stack[len(stack)-1].context
			continue
		case top.block && isWord(tokens, i, "having"):
			top.context = aliasHaving
		case (top.block || top.window) && isWord(tokens, i, "order") && isWord(tokens, i+1, "by"):
			top.context = aliasOrder
			if top.window {
				top.context = aliasWindowOrder
			}
		case top.block && isWord(tokens, i, "select", "from", "where", "group", "limit", "window", "union", "except", "intersect"),
			top.window && isWord(tokens, i, "partition", "rows", "range", "groups"):
			top.context = aliasNone
		}
		contexts[i] = top.context
	}
	return contexts
}

// aliasReading is where a bare name of a body reads a name the select list
// of its block gives before a column: the [aliasContext] of each token, and
// whether the ORDER BY of a window reads such a name, as
// [descriptor.Comparison.WindowOrderReadsSelectAliases] states.
type aliasReading struct {
	contexts    []aliasContext
	windowOrder bool
}

// orders reports whether the token at index stands at the level of an ORDER
// BY whose whole items read a given name before a column.
func (r aliasReading) orders(index int) bool {
	context := r.contexts[index]
	return context == aliasOrder || r.windowOrder && context == aliasWindowOrder
}

// readsSelectAlias reports whether the column written at index with a
// qualifier, its name two tokens on, stands where the name alone reads a name
// the select list of its block gives before a column: anywhere in the
// block's HAVING outside the arguments of an aggregate, and as a whole item of
// an ORDER BY that [aliasReading.orders] reads. Measured on MySQL 26.10 and
// MariaDB 12.3, ORDER BY k and ORDER BY (k) beside a AS k are stored with
// `t`.`a`, ORDER BY k IS NULL and ORDER BY k + 1 with `t`.`k`, and ORDER BY
// (t.k) without the parentheses.
func (r aliasReading) readsSelectAlias(tokens []lexer.Token, index int) bool {
	if r.contexts[index] == aliasHaving {
		return true
	}
	before, after := index-1, index+3
	if before < 0 || !isWord(tokens, before, "by") && !isOperator(tokens, before, ",") || !r.orders(before) {
		return false
	}
	return after >= len(tokens) || isOperator(tokens, after, ",") || isOperator(tokens, after, ")") ||
		isWord(tokens, after, "asc", "desc", "limit", "rows", "range", "groups")
}
