package sourceguard

// OutsideQuotes blanks the backticked and quoted spans in one comment line,
// keeping its length so a match still reports a column a reader can count to,
// and returns the delimiter a span left open for the next line ("" when none).
func OutsideQuotes(line, open string) (blanked, stillOpen string) {
	out := make([]byte, 0, len(line))
	for index := 0; index < len(line); index++ {
		char := line[index : index+1]
		switch {
		case open != "":
			if line[index] == '\n' {
				out = append(out, '\n')
			} else {
				out = append(out, ' ')
			}
			if char == open {
				open = ""
			}
		case char == "`" || char == `"`:
			out = append(out, ' ')
			open = char
		default:
			out = append(out, line[index])
		}
	}
	return string(out), open
}
