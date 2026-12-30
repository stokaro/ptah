package parser

import (
	"fmt"
	"strconv"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/schemaext"
	"ptah.run/internal/tableref"
)

func (p *Parser) nextTableWord(word string) bool {
	scan := *p.lexer
	token := nextSignificantToken(&scan)
	return token.MatchIdentifierValue(word)
}
func (p *Parser) modeWords(words ...string) error {
	for _, w := range words {
		if !p.current.MatchIdentifierValue(w) && !p.current.MatchOperatorValue(w) {
			return fmt.Errorf("expected %s in SQL Server table clause", w)
		}
		p.advance()
		p.skipWhitespace()
	}
	return nil
}
func (p *Parser) readRowBoundary(column *ast.ColumnNode) error {
	p.advance()
	p.skipWhitespace()
	if !p.current.MatchIdentifierValue("START") && !p.current.MatchIdentifierValue("END") {
		return fmt.Errorf("GENERATED ALWAYS AS ROW expects START or END")
	}
	column.GeneratedKind = "ROW_" + strings.ToUpper(p.current.Value)
	p.advance()
	p.skipWhitespace()
	if p.current.MatchIdentifierValue("HIDDEN") {
		column.GeneratedKind += " HIDDEN"
		p.advance()
		p.skipWhitespace()
	}
	column.Nullable = false
	return nil
}
func settleRowBoundaries(table *ast.CreateTableNode) error {
	var period *schemaext.SystemPeriod
	if table.Mode != nil {
		period = table.Mode.Period
	}
	var start, end bool
	for _, col := range table.Columns {
		kind, hidden := strings.CutSuffix(col.GeneratedKind, " HIDDEN")
		if kind != "ROW_START" && kind != "ROW_END" {
			continue
		}
		switch {
		case period != nil && kind == "ROW_START" && period.Start == col.Name && !start:
			start = true
			period.HiddenStart = hidden
		case period != nil && kind == "ROW_END" && period.End == col.Name && !end:
			end = true
			period.HiddenEnd = hidden
		default:
			return fmt.Errorf("generated column %s does not match PERIOD FOR SYSTEM_TIME", col.Name)
		}
		col.GeneratedKind = ""
	}
	if period != nil && (!start || !end) {
		return fmt.Errorf("PERIOD FOR SYSTEM_TIME on %s requires ROW START and ROW END columns", table.Name)
	}
	return nil
}
func (p *Parser) readSystemPeriod(table *ast.CreateTableNode) error {
	if table.Mode != nil && table.Mode.Period != nil {
		return fmt.Errorf("duplicate PERIOD FOR SYSTEM_TIME on %s", table.Name)
	}
	if err := p.modeWords("PERIOD", "FOR", "SYSTEM_TIME", "("); err != nil {
		return err
	}
	start, err := p.parseQualifiedIdentifier("period start")
	if err != nil {
		return err
	}
	p.skipWhitespace()
	if err := p.modeWords(","); err != nil {
		return err
	}
	end, err := p.parseQualifiedIdentifier("period end")
	if err != nil {
		return err
	}
	p.skipWhitespace()
	if err := p.modeWords(")"); err != nil {
		return err
	}
	table.Mode = &schemaext.TableMode{Period: &schemaext.SystemPeriod{Start: start, End: end}}
	return nil
}
func (p *Parser) storageSuffix() bool {
	if !p.current.MatchIdentifierValue("WITH") {
		return false
	}
	scan := *p.lexer
	opening := nextSignificantToken(&scan)
	first := nextSignificantToken(&scan)
	return opening.MatchOperatorValue("(") && (first.MatchIdentifierValue("MEMORY_OPTIMIZED") || first.MatchIdentifierValue("SYSTEM_VERSIONING"))
}

func (p *Parser) readTableMode(table *ast.CreateTableNode) (bool, error) {
	graph := p.current.MatchIdentifierValue("AS") && (p.nextTableWord("NODE") || p.nextTableWord("EDGE"))
	if !graph && !p.storageSuffix() {
		return false, nil
	}
	if table.Mode == nil {
		table.Mode = &schemaext.TableMode{}
	}
	if graph {
		p.advance()
		p.skipWhitespace()
		if table.Mode.Graph != "" {
			return true, fmt.Errorf("duplicate graph clause on %s", table.Name)
		}
		table.Mode.Graph = strings.ToUpper(p.current.Value)
		p.advance()
		p.skipWhitespace()
		return true, nil
	}
	if err := p.modeWords("WITH", "("); err != nil {
		return true, err
	}
	for {
		switch {
		case p.current.MatchIdentifierValue("MEMORY_OPTIMIZED"):
			if err := p.memoryMode(table.Mode); err != nil {
				return true, err
			}
		case p.current.MatchIdentifierValue("SYSTEM_VERSIONING"):
			if err := p.versioningOptions(table.Mode.Period); err != nil {
				return true, err
			}
		default:
			return true, fmt.Errorf("unsupported SQL Server table option %s", p.current.Value)
		}
		if !p.current.MatchOperatorValue(",") {
			break
		}
		p.advance()
		p.skipWhitespace()
	}
	return true, p.modeWords(")")
}
func (p *Parser) memoryMode(mode *schemaext.TableMode) error {
	if mode.MemoryOptimized {
		return fmt.Errorf("duplicate MEMORY_OPTIMIZED option")
	}
	if err := p.modeWords("MEMORY_OPTIMIZED", "="); err != nil {
		return err
	}
	if p.current.MatchIdentifierValue("OFF") {
		p.advance()
		p.skipWhitespace()
	} else {
		if err := p.modeWords("ON"); err != nil {
			return err
		}
		mode.MemoryOptimized = true
	}
	return nil
}

func (p *Parser) versioningOptions(period *schemaext.SystemPeriod) error {
	if period == nil || period.Versioned {
		return fmt.Errorf("SYSTEM_VERSIONING requires a unique PERIOD FOR SYSTEM_TIME")
	}
	if err := p.modeWords("SYSTEM_VERSIONING", "=", "ON"); err != nil {
		return err
	}
	period.Versioned = true
	if !p.current.MatchOperatorValue("(") {
		return nil
	}
	p.advance()
	p.skipWhitespace()
	for {
		switch {
		case p.current.MatchIdentifierValue("HISTORY_TABLE") && period.HistoryTable == "":
			if err := p.modeWords("HISTORY_TABLE", "="); err != nil {
				return err
			}
			name, err := p.parseQualifiedIdentifier("history table")
			if err != nil {
				return err
			}
			ref, ok := tableref.Parse(name)
			if !ok {
				return fmt.Errorf("invalid history table %q", name)
			}
			period.HistorySchema, period.HistoryTable = ref.Schema, ref.Name
			p.skipWhitespace()
		case p.current.MatchIdentifierValue("HISTORY_RETENTION_PERIOD") && period.Unit == "":
			if err := p.historyRetention(period); err != nil {
				return err
			}
		default:
			return fmt.Errorf("unsupported or duplicate SYSTEM_VERSIONING option %s", p.current.Value)
		}
		if !p.current.MatchOperatorValue(",") {
			break
		}
		p.advance()
		p.skipWhitespace()
	}
	return p.modeWords(")")
}

func (p *Parser) historyRetention(period *schemaext.SystemPeriod) error {
	if err := p.modeWords("HISTORY_RETENTION_PERIOD", "="); err != nil {
		return err
	}
	if p.current.MatchIdentifierValue("INFINITE") {
		p.advance()
		p.skipWhitespace()
		return nil
	}
	n, err := strconv.Atoi(p.current.Value)
	if err != nil || n <= 0 {
		return fmt.Errorf("HISTORY_RETENTION_PERIOD requires a positive integer or INFINITE")
	}
	period.Retention = n
	p.advance()
	p.skipWhitespace()
	period.Unit = strings.TrimSuffix(strings.ToUpper(p.current.Value), "S")
	p.advance()
	p.skipWhitespace()
	return nil
}
