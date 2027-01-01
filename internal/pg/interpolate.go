package pg

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

// timeLiteralLayout is RFC3339Nano in UTC; PostgreSQL parses it as timestamptz.
const timeLiteralLayout = "2006-01-02T15:04:05.999999999Z07:00"

// interpolate substitutes $1..$n placeholders in sql with SQL literals rendered
// from args (client-side, in the style of libpq's PQexecParams with
// paramFormats=0, but resolved before the query leaves the process).
//
// The scanner skips single-quoted strings (handling ” and E'...' backslash
// escapes), double-quoted identifiers, dollar-quoted strings, line comments
// (-- ...) and nested block comments (/* ... */), so placeholders inside
// those regions are never substituted. A '$' not followed by digits and not
// opening a dollar-quote (e.g. "$foo") is left untouched.
func interpolate(sql string, args ...any) (string, error) {
	if strings.IndexByte(sql, 0) >= 0 {
		return "", errors.New("pg: SQL text contains a NUL byte")
	}
	// Fast path: nothing to substitute or scan for.
	if len(args) == 0 && strings.IndexByte(sql, '$') < 0 {
		return sql, nil
	}

	used := make([]bool, len(args))
	var b strings.Builder
	b.Grow(len(sql) + 16*len(args))

	i := 0
	for i < len(sql) {
		switch ch := sql[i]; {
		case ch == '\'':
			j := scanSingleQuoted(sql, i)
			b.WriteString(sql[i:j])
			i = j

		case ch == '"':
			j := scanDoubleQuoted(sql, i)
			b.WriteString(sql[i:j])
			i = j

		case ch == '-' && i+1 < len(sql) && sql[i+1] == '-':
			j := i + 2
			for j < len(sql) && sql[j] != '\n' {
				j++
			}
			b.WriteString(sql[i:j])
			i = j

		case ch == '/' && i+1 < len(sql) && sql[i+1] == '*':
			// PostgreSQL block comments nest.
			depth := 1
			j := i + 2
			for j < len(sql) && depth > 0 {
				switch {
				case sql[j] == '/' && j+1 < len(sql) && sql[j+1] == '*':
					depth++
					j += 2
				case sql[j] == '*' && j+1 < len(sql) && sql[j+1] == '/':
					depth--
					j += 2
				default:
					j++
				}
			}
			b.WriteString(sql[i:j])
			i = j

		case ch == '$' && i+1 < len(sql) && isDigit(sql[i+1]):
			j := i + 1
			n := 0
			overflow := false
			for j < len(sql) && isDigit(sql[j]) {
				if n > 1_000_000_000 {
					overflow = true
				} else {
					n = n*10 + int(sql[j]-'0')
				}
				j++
			}
			if sql[i+1] == '0' {
				// $0 and zero-padded forms such as $01 are rejected rather
				// than silently treated as parameter 0 / 1.
				return "", fmt.Errorf("pg: placeholder $%s is invalid: parameter numbers start at $1 without leading zeros", sql[i+1:j])
			}
			if overflow || n < 1 || n > len(args) {
				return "", fmt.Errorf("pg: placeholder $%s is out of range: have %d argument(s)", sql[i+1:j], len(args))
			}
			lit, err := formatArg(args[n-1], n)
			if err != nil {
				return "", err
			}
			used[n-1] = true
			b.WriteString(lit)
			i = j

		case ch == '$':
			if tag, ok := dollarTag(sql, i); ok {
				delim := "$" + tag + "$"
				rest := sql[i+len(delim):]
				if end := strings.Index(rest, delim); end >= 0 {
					j := i + len(delim) + end + len(delim)
					b.WriteString(sql[i:j])
					i = j
					continue
				}
				// Unterminated dollar-quote: leave everything after it
				// untouched; the server will reject the statement.
				b.WriteString(sql[i:])
				i = len(sql)
				continue
			}
			b.WriteByte(ch)
			i++

		default:
			b.WriteByte(ch)
			i++
		}
	}

	for idx, u := range used {
		if !u {
			return "", fmt.Errorf("pg: argument %d is not referenced by any placeholder (have %d argument(s))", idx+1, len(args))
		}
	}
	return b.String(), nil
}

func isDigit(c byte) bool { return c >= '0' && c <= '9' }

// isIdentByte reports whether c can be part of an unquoted identifier or a
// numeric literal (used to decide whether a 'E' before a quote starts an
// escape string constant).
func isIdentByte(c byte) bool {
	return c == '_' || c == '$' || c >= 0x80 ||
		(c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
}

// scanSingleQuoted returns the index just past the single-quoted string that
// starts at sql[i] == '\”. It understands ” escapes, and backslash escapes
// when the quote is introduced by E/e (E'...'). An unterminated string consumes
// the rest of the input.
func scanSingleQuoted(sql string, i int) int {
	escape := false
	if i > 0 && (sql[i-1] == 'e' || sql[i-1] == 'E') {
		// e'...' is an escape string only when the 'e' is not itself part of
		// an identifier (e.g. "name" or "table.e").
		if i == 1 || !isIdentByte(sql[i-2]) {
			escape = true
		}
	}
	j := i + 1
	for j < len(sql) {
		switch sql[j] {
		case '\\':
			if escape {
				j += 2
				continue
			}
			j++
		case '\'':
			if j+1 < len(sql) && sql[j+1] == '\'' {
				j += 2
				continue
			}
			return j + 1
		default:
			j++
		}
	}
	return len(sql)
}

// scanDoubleQuoted returns the index just past the double-quoted identifier
// starting at sql[i] == '"', handling "" escapes.
func scanDoubleQuoted(sql string, i int) int {
	j := i + 1
	for j < len(sql) {
		if sql[j] == '"' {
			if j+1 < len(sql) && sql[j+1] == '"' {
				j += 2
				continue
			}
			return j + 1
		}
		j++
	}
	return len(sql)
}

// dollarTag checks whether sql[i:] starts with a dollar-quote delimiter and
// returns its tag (which is empty for "$$"). A delimiter is "$tag$" where tag
// is empty or starts with a letter/underscore and continues with
// letters/digits/underscores.
func dollarTag(sql string, i int) (string, bool) {
	j := i + 1
	if j >= len(sql) {
		return "", false
	}
	if sql[j] == '$' {
		return "", true
	}
	start := j
	if sql[j] == '_' || (sql[j] >= 'a' && sql[j] <= 'z') || (sql[j] >= 'A' && sql[j] <= 'Z') || sql[j] >= 0x80 {
		j++
		for j < len(sql) && (sql[j] == '_' || (sql[j] >= 'a' && sql[j] <= 'z') || (sql[j] >= 'A' && sql[j] <= 'Z') || (sql[j] >= '0' && sql[j] <= '9') || sql[j] >= 0x80) {
			j++
		}
	}
	if j < len(sql) && sql[j] == '$' && j > start {
		return sql[start:j], true
	}
	return "", false
}

// formatArg renders one argument as a SQL literal. pos is the 1-based
// placeholder number, used only in error messages.
func formatArg(v any, pos int) (string, error) {
	switch x := v.(type) {
	case nil:
		return "NULL", nil
	case string:
		return quoteText(x, pos, "string")
	case *string:
		if x == nil {
			return "NULL", nil
		}
		return quoteText(*x, pos, "*string")
	case []byte:
		return quoteText(string(x), pos, "[]byte")
	case int:
		return strconv.FormatInt(int64(x), 10), nil
	case int8:
		return strconv.FormatInt(int64(x), 10), nil
	case int16:
		return strconv.FormatInt(int64(x), 10), nil
	case int32:
		return strconv.FormatInt(int64(x), 10), nil
	case int64:
		return strconv.FormatInt(x, 10), nil
	case uint:
		return strconv.FormatUint(uint64(x), 10), nil
	case uint8:
		return strconv.FormatUint(uint64(x), 10), nil
	case uint16:
		return strconv.FormatUint(uint64(x), 10), nil
	case uint32:
		return strconv.FormatUint(uint64(x), 10), nil
	case uint64:
		return strconv.FormatUint(x, 10), nil
	case float32:
		f := float64(x)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return "", fmt.Errorf("pg: argument %d: float32 value %v is not finite", pos, x)
		}
		return strconv.FormatFloat(f, 'g', -1, 32), nil
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return "", fmt.Errorf("pg: argument %d: float64 value %v is not finite", pos, x)
		}
		return strconv.FormatFloat(x, 'g', -1, 64), nil
	case bool:
		if x {
			return "TRUE", nil
		}
		return "FALSE", nil
	case time.Time:
		return "'" + x.UTC().Format(timeLiteralLayout) + "'", nil
	default:
		return "", fmt.Errorf("pg: argument %d: unsupported type %T", pos, v)
	}
}

// quoteText renders s as an escape string literal E'...' in which backslashes
// and single quotes are escaped. NUL bytes cannot be represented in a
// PostgreSQL text value and are rejected.
func quoteText(s string, pos int, kind string) (string, error) {
	if strings.IndexByte(s, 0) >= 0 {
		return "", fmt.Errorf("pg: argument %d: NUL byte not allowed in %s value", pos, kind)
	}
	var b strings.Builder
	b.Grow(len(s) + 4)
	b.WriteString("E'")
	for i := 0; i < len(s); i++ {
		switch c := s[i]; c {
		case '\\':
			b.WriteString(`\\`)
		case '\'':
			b.WriteString("''")
		default:
			b.WriteByte(c)
		}
	}
	b.WriteByte('\'')
	return b.String(), nil
}

// parseCommandTag extracts the row count from a CommandComplete tag:
// "INSERT 0 1" -> 1, "UPDATE 3" -> 3, "DELETE 0" -> 0. Tags without a trailing
// count (e.g. "CREATE TABLE", "BEGIN") yield 0.
func parseCommandTag(tag string) int64 {
	i := strings.LastIndexByte(tag, ' ')
	if i <= 0 || i == len(tag)-1 {
		return 0
	}
	field := tag[i+1:]
	for k := 0; k < len(field); k++ {
		if !isDigit(field[k]) {
			return 0
		}
	}
	n, err := strconv.ParseInt(field, 10, 64)
	if err != nil {
		return 0
	}
	return n
}
