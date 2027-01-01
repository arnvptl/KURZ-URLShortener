package pg

import (
	"math"
	"strings"
	"testing"
	"time"
)

func mustInterpolate(t *testing.T, sql string, args ...any) string {
	t.Helper()
	got, err := interpolate(sql, args...)
	if err != nil {
		t.Fatalf("interpolate(%q, %v): unexpected error: %v", sql, args, err)
	}
	return got
}

func TestInterpolateNoPlaceholders(t *testing.T) {
	for _, sql := range []string{
		"SELECT 1",
		"SELECT 'hello'",
		"SELECT $foo FROM t",
		"SELECT 1 -- trailing comment",
		"",
	} {
		if got := mustInterpolate(t, sql); got != sql {
			t.Errorf("interpolate(%q) = %q, want unchanged", sql, got)
		}
	}
}

func TestInterpolateBasicOrdering(t *testing.T) {
	got := mustInterpolate(t, "SELECT $1, $2, $3, $1", "a", 42, true)
	want := "SELECT E'a', 42, TRUE, E'a'"
	if got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
}

func TestInterpolateStringEscaping(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"plain", "E'plain'"},
		{"O'Reilly", "E'O''Reilly'"},
		{`a\b`, `E'a\\b'`},
		{`\'; DROP TABLE users; --`, `E'\\''; DROP TABLE users; --'`},
		{"''", "E''''''"},
		{`\`, `E'\\'`},
		{"'; DELETE FROM urls; --", "E'''; DELETE FROM urls; --'"},
		{"line1\nline2\ttab", "E'line1\nline2\ttab'"},
		{"héllo 世界 🚀", "E'héllo 世界 🚀'"},
		{"", "E''"},
	}
	for _, tc := range cases {
		got := mustInterpolate(t, "SELECT $1", tc.in)
		if got != "SELECT "+tc.want {
			t.Errorf("interpolate(%q) = %s, want SELECT %s", tc.in, got, tc.want)
		}
	}
}

func TestInterpolatePlaceholdersInsideLiteralsIgnored(t *testing.T) {
	cases := []struct {
		name string
		sql  string
		args []any
		want string
	}{
		{
			name: "single-quoted string",
			sql:  "SELECT '$1', $1",
			args: []any{"x"},
			want: "SELECT '$1', E'x'",
		},
		{
			name: "single-quoted with doubled quote",
			sql:  "SELECT 'it''s $1', $1",
			args: []any{"x"},
			want: "SELECT 'it''s $1', E'x'",
		},
		{
			name: "double-quoted identifier",
			sql:  `SELECT "$1" FROM t WHERE a = $1`,
			args: []any{"x"},
			want: `SELECT "$1" FROM t WHERE a = E'x'`,
		},
		{
			name: "double-quoted identifier with doubled quote",
			sql:  `SELECT "we""ird $1" FROM t WHERE a = $1`,
			args: []any{"x"},
			want: `SELECT "we""ird $1" FROM t WHERE a = E'x'`,
		},
		{
			name: "E-string with backslash-escaped quote",
			sql:  `SELECT E'it\'s $1', $1`,
			args: []any{"v"},
			want: `SELECT E'it\'s $1', E'v'`,
		},
		{
			name: "E-string ends after escaped backslash",
			sql:  `SELECT E'a\\', $1`,
			args: []any{7},
			want: `SELECT E'a\\', 7`,
		},
		{
			// The escaped quote keeps the first "$1" inside the string, so
			// only the second one is substituted.
			name: "E-string hides placeholder after escaped quote",
			sql:  `SELECT E'a\', $1' , $1`,
			args: []any{"x"},
			want: `SELECT E'a\', $1' , E'x'`,
		},
		{
			name: "standard string treats backslash literally",
			sql:  `SELECT 'a\', $1`,
			args: []any{7},
			want: `SELECT 'a\', 7`,
		},
		{
			name: "lowercase e-string",
			sql:  `SELECT e'x\' $1', $1`,
			args: []any{"y"},
			want: `SELECT e'x\' $1', E'y'`,
		},
		{
			name: "dollar quoted",
			sql:  "SELECT $$ $1 $$, $1",
			args: []any{"x"},
			want: "SELECT $$ $1 $$, E'x'",
		},
		{
			name: "tagged dollar quoted",
			sql:  "SELECT $tag$ $1 $$ $2 $tag$, $1",
			args: []any{"x"},
			want: "SELECT $tag$ $1 $$ $2 $tag$, E'x'",
		},
		{
			name: "dollar quoted tag starting with digit is not a dollar quote",
			sql:  "SELECT $1$",
			args: []any{5},
			want: "SELECT 5$",
		},
		{
			name: "line comment",
			sql:  "SELECT 1 -- $1\n, $1",
			args: []any{"x"},
			want: "SELECT 1 -- $1\n, E'x'",
		},
		{
			name: "line comment at end of input",
			sql:  "SELECT 1 -- $1",
			args: nil,
			want: "SELECT 1 -- $1",
		},
		{
			name: "nested block comment",
			sql:  "SELECT /* $1 /* nested $2 */ still $1 */ $1",
			args: []any{"x"},
			want: "SELECT /* $1 /* nested $2 */ still $1 */ E'x'",
		},
		{
			name: "placeholder adjacent to punctuation",
			sql:  "SELECT ($1::int), ARRAY[$1,$1]",
			args: []any{4},
			want: "SELECT (4::int), ARRAY[4,4]",
		},
		{
			name: "dollar not followed by digits or tag",
			sql:  "SELECT $, $foo, $1",
			args: []any{"x"},
			want: "SELECT $, $foo, E'x'",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := mustInterpolate(t, tc.sql, tc.args...)
			if got != tc.want {
				t.Errorf("got  %q\nwant %q", got, tc.want)
			}
		})
	}
}

func TestInterpolateUnterminatedRegions(t *testing.T) {
	// Unterminated string / identifier / comment / dollar-quote: the rest of
	// the input is copied verbatim (the server will reject the statement).
	cases := []string{
		"SELECT 'unterminated $1",
		`SELECT "unterminated $1`,
		"SELECT /* unterminated $1",
		"SELECT $$ unterminated $1",
		"SELECT $tag$ unterminated $1",
	}
	for _, sql := range cases {
		if got := mustInterpolate(t, sql); got != sql {
			t.Errorf("interpolate(%q) = %q, want unchanged", sql, got)
		}
		// With an argument present, the unused argument is reported.
		if _, err := interpolate(sql, "x"); err == nil {
			t.Errorf("interpolate(%q, arg): expected unused-argument error", sql)
		}
	}
}

func TestInterpolatePlaceholderIndexParsing(t *testing.T) {
	args10 := []any{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}

	// $10 must be read as argument 10, not argument 1 followed by "0".
	// All ten arguments are referenced so the unused-argument check passes.
	got := mustInterpolate(t, "SELECT $10, $1, $2, $3, $4, $5, $6, $7, $8, $9", args10...)
	if got != "SELECT 10, 1, 2, 3, 4, 5, 6, 7, 8, 9" {
		t.Errorf("got %q, want %q", got, "SELECT 10, 1, 2, 3, 4, 5, 6, 7, 8, 9")
	}

	// Using all ten arguments in reverse order.
	got = mustInterpolate(t, "SELECT $10,$9,$8,$7,$6,$5,$4,$3,$2,$1", args10...)
	if got != "SELECT 10,9,8,7,6,5,4,3,2,1" {
		t.Errorf("got %q", got)
	}

	// With only one argument, $10 is out of range (never silently $1 + "0").
	_, err := interpolate("SELECT $10", 1)
	if err == nil || !strings.Contains(err.Error(), "$10") || !strings.Contains(err.Error(), "out of range") {
		t.Errorf("interpolate($10, one arg) error = %v, want out-of-range mentioning $10", err)
	}

	// $0, zero-padded indexes and huge indexes are rejected.
	for _, sql := range []string{"SELECT $0", "SELECT $01", "SELECT $99999999999999999999999999"} {
		if _, err := interpolate(sql, 1); err == nil {
			t.Errorf("interpolate(%q, 1): expected error", sql)
		}
	}
	if got := mustInterpolate(t, "SELECT $1", 1); got != "SELECT 1" {
		t.Errorf("interpolate($1, 1) = %q, want %q", got, "SELECT 1")
	}
}

func TestInterpolateArgumentCountMismatch(t *testing.T) {
	cases := []struct {
		name string
		sql  string
		args []any
		want string
	}{
		{"missing arg", "SELECT $1, $2", []any{1}, "$2"},
		{"missing all args", "SELECT $1", nil, "$1"},
		{"extra arg", "SELECT $1", []any{1, 2}, "argument 2"},
		{"unreferenced middle arg", "SELECT $2", []any{1, 2}, "argument 1"},
		{"unreferenced lower args with $10", "SELECT $10", []any{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, "argument 1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := interpolate(tc.sql, tc.args...)
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error = %q, want substring %q", err, tc.want)
			}
		})
	}
}

func TestInterpolateNULRejected(t *testing.T) {
	s := "a\x00b"
	sptr := s
	cases := []struct {
		name string
		sql  string
		args []any
		want string
	}{
		{"string", "SELECT $1", []any{s}, "NUL"},
		{"string pointer", "SELECT $1", []any{&sptr}, "NUL"},
		{"bytes", "SELECT $1", []any{[]byte{0x41, 0x00, 0x42}}, "NUL"},
		{"sql text", "SELECT '\x00'", nil, "SQL text contains a NUL"},
		{"sql text with args", "SELECT '\x00', $1", []any{1}, "SQL text contains a NUL"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := interpolate(tc.sql, tc.args...)
			if err == nil {
				t.Fatal("expected error, got nil")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error = %q, want substring %q", err, tc.want)
			}
		})
	}
}

func intPtr(i int) *int { return &i }

func TestInterpolateArgumentTypes(t *testing.T) {
	str := "hi"
	var nilStr *string
	ts := time.Date(2024, 3, 5, 6, 7, 8, 123456789, time.FixedZone("X", 3600))
	tsWhole := time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)

	cases := []struct {
		name string
		arg  any
		want string
	}{
		{"nil", nil, "NULL"},
		{"string", "abc", "E'abc'"},
		{"string pointer", &str, "E'hi'"},
		{"nil string pointer", nilStr, "NULL"},
		{"bytes", []byte("abc"), "E'abc'"},
		{"empty bytes", []byte{}, "E''"},
		{"nil bytes", []byte(nil), "E''"},
		{"bytes with quote", []byte(`a'b\c`), `E'a''b\\c'`},
		{"int", int(-5), "-5"},
		{"int8", int8(-128), "-128"},
		{"int16", int16(32767), "32767"},
		{"int32", int32(-2147483648), "-2147483648"},
		{"int64", int64(9223372036854775807), "9223372036854775807"},
		{"uint", uint(5), "5"},
		{"uint8", uint8(255), "255"},
		{"uint16", uint16(65535), "65535"},
		{"uint32", uint32(4294967295), "4294967295"},
		{"uint64 max", uint64(18446744073709551615), "18446744073709551615"},
		{"float32", float32(1.5), "1.5"},
		{"float32 third", float32(0.1), "0.1"},
		{"float64", float64(3.141592653589793), "3.141592653589793"},
		{"float64 integral", float64(1e20), "1e+20"},
		{"bool true", true, "TRUE"},
		{"bool false", false, "FALSE"},
		{"time in non-UTC zone", ts, "'2024-03-05T05:07:08.123456789Z'"},
		{"time whole seconds", tsWhole, "'2024-01-02T03:04:05Z'"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := mustInterpolate(t, "SELECT $1", tc.arg)
			if got != "SELECT "+tc.want {
				t.Errorf("arg %#v: got %q, want %q", tc.arg, got, "SELECT "+tc.want)
			}
		})
	}
}

func TestInterpolateRejectsBadArguments(t *testing.T) {
	nan := math.NaN()
	inf := math.Inf(1)
	negInf := math.Inf(-1)
	cases := []struct {
		name string
		arg  any
		want string
	}{
		{"float64 NaN", nan, "not finite"},
		{"float64 +Inf", inf, "not finite"},
		{"float64 -Inf", negInf, "not finite"},
		{"float32 NaN", float32(math.NaN()), "not finite"},
		{"float32 +Inf", float32(math.Inf(1)), "not finite"},
		{"struct", struct{}{}, "unsupported type"},
		{"slice", []int{1, 2}, "unsupported type"},
		{"map", map[string]string{}, "unsupported type"},
		{"int pointer", intPtr(4), "unsupported type"},
		{"bool pointer", new(bool), "unsupported type"},
		{"uintptr", uintptr(1), "unsupported type"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := interpolate("SELECT $1", tc.arg)
			if err == nil {
				t.Fatalf("expected error for %T", tc.arg)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error = %q, want substring %q", err, tc.want)
			}
			if !strings.Contains(err.Error(), "argument 1") {
				t.Errorf("error = %q, want mention of argument 1", err)
			}
		})
	}
}

func TestInterpolateUnsupportedArgPosition(t *testing.T) {
	_, err := interpolate("SELECT $1, $2", 1, struct{}{})
	if err == nil || !strings.Contains(err.Error(), "argument 2") {
		t.Errorf("error = %v, want mention of argument 2", err)
	}
}

func TestParseCommandTag(t *testing.T) {
	cases := []struct {
		tag  string
		want int64
	}{
		{"INSERT 0 1", 1},
		{"INSERT 0 25", 25},
		{"UPDATE 3", 3},
		{"DELETE 0", 0},
		{"DELETE 17", 17},
		{"SELECT 5", 5},
		{"SELECT 0", 0},
		{"MERGE 2", 2},
		{"MOVE 1", 1},
		{"FETCH 4", 4},
		{"COPY 9", 9},
		{"CREATE TABLE", 0},
		{"DROP TABLE", 0},
		{"BEGIN", 0},
		{"COMMIT", 0},
		{"ROLLBACK", 0},
		{"SET", 0},
		{"TRUNCATE TABLE", 0},
		{"", 0},
		{"UPDATE", 0},
		{"UPDATE ", 0},
		{"UPDATE -1", 0},
		{"UPDATE 12x", 0},
		{"UPDATE 99999999999999999999999999", 0},
	}
	for _, tc := range cases {
		if got := parseCommandTag(tc.tag); got != tc.want {
			t.Errorf("parseCommandTag(%q) = %d, want %d", tc.tag, got, tc.want)
		}
	}
}
