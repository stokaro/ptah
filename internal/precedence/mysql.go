package precedence

import "strings"

// mysqlCast reads the forms that SHOW CREATE TABLE uses to spell DATE,
// TIME and functional key parts. Keep the requested length and ARRAY.
func (r *reader) mysqlCast() (operation, bool) {
	value, ok := r.expression(0)
	if !ok || !r.consumeWord("AS") {
		return operation{}, false
	}
	switch {
	case r.consumeWord("DATE"):
		return atomOperation("date(" + value.text + ")"), r.consume(kindClose)
	case r.consumeWord("TIME"):
		return atomOperation("time(" + value.text + ")"), r.consume(kindClose)
	}
	typ, ok := r.peek()
	if !ok || typ.kind != kindWord {
		return operation{}, false
	}
	r.pos++
	name := strings.ToLower(typ.text)
	if name != "char" && name != "unsigned" && name != "signed" {
		return operation{}, false
	}
	if r.consume(kindOpen) {
		size, ok := r.mysqlCastSize()
		if !ok {
			return operation{}, false
		}
		name += "(" + size + ")"
	}
	// The driver connects with utf8mb4. MySQL prints it for an omitted
	// character set, even inside a CAST in a functional key.
	if r.consumeWord("CHARSET") || r.consumeWord("CHARACTER") && r.consumeWord("SET") {
		charset, ok := r.peek()
		if !ok || charset.kind != kindWord {
			return operation{}, false
		}
		r.pos++
		name += " charset " + strings.ToLower(charset.text)
	} else if r.declared && strings.HasPrefix(name, "char(") {
		name += " charset utf8mb4"
	}
	if r.consumeWord("ARRAY") {
		name += " array"
	}
	return atomOperation("cast(" + value.text + " as " + name + ")"), r.consume(kindClose)
}

// MySQL writes the default RETURNING clause even when a declaration omits it.
func (r *reader) mysqlJSONValue() (operation, bool) {
	value, ok := r.expression(0)
	if !ok || !r.consume(kindComma) {
		return operation{}, false
	}
	path, ok := r.expression(0)
	if !ok {
		return operation{}, false
	}
	if r.consumeWord("RETURNING") {
		if !r.consumeWord("CHAR") || !r.consume(kindOpen) {
			return operation{}, false
		}
		n, ok := r.peek()
		if !ok || n.kind != kindLiteral || n.text != "512" {
			return operation{}, false
		}
		r.pos++
		if !r.consume(kindClose) {
			return operation{}, false
		}
	}
	return atomOperation("json_value(" + value.text + ", " + path.text + ")"), r.consume(kindClose)
}

func (r *reader) mysqlPosition() (operation, bool) {
	needle, ok := r.expression(r.table.membership + 1)
	if !ok || !r.consumeWord("IN") {
		return operation{}, false
	}
	value, ok := r.expression(0)
	return atomOperation("locate(" + needle.text + ", " + value.text + ")"), ok && r.consume(kindClose)
}

func (r *reader) mysqlTrim() (operation, bool) {
	side := strings.ToLower(r.tokens[r.pos].text)
	r.pos++
	chars, ok := r.expression(0)
	if !ok || !r.consumeWord("FROM") {
		return operation{}, false
	}
	value, ok := r.expression(0)
	return atomOperation("trim(" + side + " " + chars.text + " from " + value.text + ")"), ok && r.consume(kindClose)
}

// mysqlCastSize reads the length and closing parenthesis of a cast type.
func (r *reader) mysqlCastSize() (string, bool) {
	size, ok := r.peek()
	if !ok || size.kind != kindLiteral || !allDigits(size.text) {
		return "", false
	}
	r.pos++
	return size.text, r.consume(kindClose)
}
