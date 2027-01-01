package redisclient

import (
	"bufio"
	"errors"
	"io"
	"math"
	"reflect"
	"strings"
	"testing"
)

func TestEncodeCommand(t *testing.T) {
	tests := []struct {
		name    string
		args    []any
		want    string
		wantErr bool
	}{
		{
			name: "strings",
			args: []any{"SET", "key", "value"},
			want: "*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n",
		},
		{
			name: "byte slices including binary",
			args: []any{[]byte("GET"), []byte("bin\x00key\r\n")},
			want: "*2\r\n$3\r\nGET\r\n$9\r\nbin\x00key\r\n\r\n",
		},
		{
			name: "empty string and nil bytes",
			args: []any{"", []byte(nil)},
			want: "*2\r\n$0\r\n\r\n$0\r\n\r\n",
		},
		{
			name: "signed integers",
			args: []any{int(1), int8(-2), int16(3), int32(-4), int64(5)},
			want: "*5\r\n$1\r\n1\r\n$2\r\n-2\r\n$1\r\n3\r\n$2\r\n-4\r\n$1\r\n5\r\n",
		},
		{
			name: "unsigned integers",
			args: []any{uint(1), uint8(2), uint16(3), uint32(4), uint64(math.MaxUint64)},
			want: "*5\r\n$1\r\n1\r\n$1\r\n2\r\n$1\r\n3\r\n$1\r\n4\r\n$20\r\n18446744073709551615\r\n",
		},
		{
			name: "floats avoid exponent notation",
			args: []any{float64(1), float64(1000000), float64(2.5), float32(0.1), float64(-0.25), float64(1e21)},
			want: "*6\r\n$1\r\n1\r\n$7\r\n1000000\r\n$3\r\n2.5\r\n$3\r\n0.1\r\n$5\r\n-0.25\r\n$22\r\n1000000000000000000000\r\n",
		},
		{
			name: "bools",
			args: []any{true, false},
			want: "*2\r\n$1\r\n1\r\n$1\r\n0\r\n",
		},
		{name: "no arguments", args: nil, wantErr: true},
		{name: "nil argument", args: []any{"GET", nil}, wantErr: true},
		{name: "unsupported struct", args: []any{struct{}{}}, wantErr: true},
		{name: "unsupported slice", args: []any{[]int{1, 2}}, wantErr: true},
		{name: "unsupported map", args: []any{map[string]string{}}, wantErr: true},
		{name: "typed nil pointer", args: []any{(*int)(nil)}, wantErr: true},
		{name: "NaN float64", args: []any{math.NaN()}, wantErr: true},
		{name: "Inf float64", args: []any{math.Inf(1)}, wantErr: true},
		{name: "NaN float32", args: []any{float32(math.NaN())}, wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := encodeCommand(tc.args)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("encodeCommand(%#v) = %q, want error", tc.args, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("encodeCommand(%#v): %v", tc.args, err)
			}
			if string(got) != tc.want {
				t.Fatalf("encodeCommand(%#v) = %q, want %q", tc.args, got, tc.want)
			}
		})
	}
}

func TestReadReply(t *testing.T) {
	long := strings.Repeat("x", bulkAllocThreshold+100)
	tests := []struct {
		name  string
		input string
		want  any
	}{
		{"simple string", "+OK\r\n", "OK"},
		{"empty simple string", "+\r\n", ""},
		{"integer", ":42\r\n", int64(42)},
		{"negative integer", ":-7\r\n", int64(-7)},
		{"bulk string", "$5\r\nhello\r\n", "hello"},
		{"empty bulk string", "$0\r\n\r\n", ""},
		{"bulk with embedded CRLF and NUL", "$5\r\na\r\n\x00b\r\n", "a\r\n\x00b"},
		{"large bulk string", "$" + itoa(len(long)) + "\r\n" + long + "\r\n", long},
		{"nil bulk", "$-1\r\n", nil},
		{"nil array", "*-1\r\n", nil},
		{"empty array", "*0\r\n", []any{}},
		{
			"nested arrays",
			"*4\r\n$1\r\na\r\n:2\r\n*2\r\n$1\r\nb\r\n$-1\r\n*0\r\n",
			[]any{"a", int64(2), []any{"b", nil}, []any{}},
		},
		{"array of arrays", "*2\r\n*1\r\n:1\r\n*2\r\n+OK\r\n$1\r\nz\r\n", []any{[]any{int64(1)}, []any{"OK", "z"}}},
		{"error element inside array", "*2\r\n-ERR boom\r\n:1\r\n", []any{&Error{Msg: "ERR boom"}, int64(1)}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := bufio.NewReader(strings.NewReader(tc.input))
			got, err := readReply(r, 0)
			if err != nil {
				t.Fatalf("readReply(%q): %v", tc.input, err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("readReply(%q) = %#v, want %#v", tc.input, got, tc.want)
			}
		})
	}
}

func TestReadReplyErrorElementKeepsStreamInSync(t *testing.T) {
	r := bufio.NewReader(strings.NewReader("*2\r\n-ERR boom\r\n:5\r\n+AFTER\r\n"))
	got, err := readReply(r, 0)
	if err != nil {
		t.Fatalf("first readReply: %v", err)
	}
	want := []any{&Error{Msg: "ERR boom"}, int64(5)}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("first reply = %#v, want %#v", got, want)
	}
	next, err := readReply(r, 0)
	if err != nil {
		t.Fatalf("second readReply: %v", err)
	}
	if next != "AFTER" {
		t.Fatalf("second reply = %#v, want %q", next, "AFTER")
	}
}

func TestReadReplyTopLevelError(t *testing.T) {
	r := bufio.NewReader(strings.NewReader("-ERR something bad\r\n"))
	got, err := readReply(r, 0)
	if got != nil {
		t.Fatalf("value = %#v, want nil", got)
	}
	var respErr *Error
	if !errors.As(err, &respErr) {
		t.Fatalf("err = %#v (%T), want *Error", err, err)
	}
	if respErr.Msg != "ERR something bad" {
		t.Fatalf("Msg = %q, want %q", respErr.Msg, "ERR something bad")
	}
}

func TestReadReplyMalformed(t *testing.T) {
	tests := []struct {
		name  string
		input string
	}{
		{"empty input", ""},
		{"empty line", "\r\n"},
		{"LF only", "+OK\n"},
		{"CR only", "+OK\r"},
		{"unterminated line", "+OK"},
		{"unknown prefix", "?nope\r\n"},
		{"bad integer", ":12x\r\n"},
		{"empty integer", ":\r\n"},
		{"integer overflow", ":99999999999999999999\r\n"},
		{"negative bulk length", "$-2\r\n"},
		{"bad bulk length", "$abc\r\n"},
		{"empty bulk length", "$\r\n"},
		{"oversized bulk length", "$100000000\r\n"},
		{"bulk length overflow", "$99999999999999999999\r\n"},
		{"truncated bulk body", "$10\r\nshort"},
		{"truncated bulk terminator", "$3\r\nabc"},
		{"bad bulk terminator", "$3\r\nabcXY"},
		{"negative array length", "*-2\r\n"},
		{"bad array length", "*x\r\n"},
		{"oversized array length", "*2000000\r\n"},
		{"array length overflow", "*99999999999999999999\r\n"},
		{"truncated array", "*3\r\n:1\r\n:2\r\n"},
		{"truncated nested array", "*1\r\n*2\r\n:1\r\n"},
		{"deep nesting", strings.Repeat("*1\r\n", maxReplyDepth+20) + ":1\r\n"},
		{"overlong line", "+" + strings.Repeat("a", maxLineSize+10) + "\r\n"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := bufio.NewReader(strings.NewReader(tc.input))
			got, err := readReply(r, 0)
			if err == nil {
				t.Fatalf("readReply(%q) = %#v, want error", tc.input, got)
			}
			var respErr *Error
			if errors.As(err, &respErr) {
				t.Fatalf("readReply(%q) error = %v, want protocol/IO error, not *Error", tc.input, err)
			}
		})
	}
}

func TestReadReplyTruncatedAtExactBoundary(t *testing.T) {
	// A bulk body that is complete but missing its trailing CRLF must fail.
	r := bufio.NewReader(strings.NewReader("$3\r\nabc"))
	if _, err := readReply(r, 0); err == nil {
		t.Fatal("readReply succeeded without trailing CRLF, want error")
	} else if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("err = %v, want io.ErrUnexpectedEOF", err)
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}
