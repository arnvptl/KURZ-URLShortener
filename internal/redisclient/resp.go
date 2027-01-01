package redisclient

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
)

const (
	// maxLineSize bounds a single RESP line (simple strings, error strings,
	// integers and bulk/array length headers).
	maxLineSize = 64 << 10
	// maxBulkSize bounds the length of a single bulk string (64 MiB).
	maxBulkSize = 64 << 20
	// maxArrayLen bounds the number of elements in a single array reply.
	maxArrayLen = 1 << 20
	// maxReplyDepth bounds array nesting so hostile input cannot exhaust the stack.
	maxReplyDepth = 128
	// bulkAllocThreshold is the largest declared bulk length for which the
	// payload buffer is allocated up front. Larger payloads grow as bytes
	// actually arrive, so a bogus length header cannot trigger a huge allocation.
	bulkAllocThreshold = 64 << 10
	// arrayCapHint caps the initial capacity allocated for an array reply.
	arrayCapHint = 1024
)

func protoErr(format string, args ...any) error {
	return fmt.Errorf("protocol error: "+format, args...)
}

// encodeCommand encodes args as a RESP2 array of bulk strings.
func encodeCommand(args []any) ([]byte, error) {
	if len(args) == 0 {
		return nil, errors.New("redisclient: command requires at least one argument")
	}

	buf := make([]byte, 0, 64)
	buf = append(buf, '*')
	buf = strconv.AppendInt(buf, int64(len(args)), 10)
	buf = append(buf, '\r', '\n')

	var scratch [64]byte
	for i, arg := range args {
		switch v := arg.(type) {
		case string:
			buf = appendBulkHeader(buf, len(v))
			buf = append(buf, v...)
			buf = append(buf, '\r', '\n')
			continue
		case []byte:
			buf = appendBulkHeader(buf, len(v))
			buf = append(buf, v...)
			buf = append(buf, '\r', '\n')
			continue
		}

		var raw []byte
		switch v := arg.(type) {
		case int:
			raw = strconv.AppendInt(scratch[:0], int64(v), 10)
		case int8:
			raw = strconv.AppendInt(scratch[:0], int64(v), 10)
		case int16:
			raw = strconv.AppendInt(scratch[:0], int64(v), 10)
		case int32:
			raw = strconv.AppendInt(scratch[:0], int64(v), 10)
		case int64:
			raw = strconv.AppendInt(scratch[:0], v, 10)
		case uint:
			raw = strconv.AppendUint(scratch[:0], uint64(v), 10)
		case uint8:
			raw = strconv.AppendUint(scratch[:0], uint64(v), 10)
		case uint16:
			raw = strconv.AppendUint(scratch[:0], uint64(v), 10)
		case uint32:
			raw = strconv.AppendUint(scratch[:0], uint64(v), 10)
		case uint64:
			raw = strconv.AppendUint(scratch[:0], v, 10)
		case float32:
			f := float64(v)
			if math.IsNaN(f) || math.IsInf(f, 0) {
				return nil, fmt.Errorf("redisclient: unsupported non-finite float argument at position %d", i)
			}
			// 'f' with precision -1 yields the shortest decimal that parses
			// back to v and never switches to exponent notation.
			raw = strconv.AppendFloat(scratch[:0], f, 'f', -1, 32)
		case float64:
			if math.IsNaN(v) || math.IsInf(v, 0) {
				return nil, fmt.Errorf("redisclient: unsupported non-finite float argument at position %d", i)
			}
			raw = strconv.AppendFloat(scratch[:0], v, 'f', -1, 64)
		case bool:
			if v {
				raw = append(scratch[:0], '1')
			} else {
				raw = append(scratch[:0], '0')
			}
		default:
			return nil, fmt.Errorf("redisclient: unsupported argument type %T at position %d", arg, i)
		}

		buf = appendBulkHeader(buf, len(raw))
		buf = append(buf, raw...)
		buf = append(buf, '\r', '\n')
	}
	return buf, nil
}

func appendBulkHeader(buf []byte, n int) []byte {
	buf = append(buf, '$')
	buf = strconv.AppendInt(buf, int64(n), 10)
	return append(buf, '\r', '\n')
}

// readReply decodes one RESP2 reply from r. Array nesting deeper than
// maxReplyDepth is rejected. Error replies ("-") are returned as *Error,
// including when they appear as elements of an array; all other failures are
// plain protocol or I/O errors.
func readReply(r *bufio.Reader, depth int) (any, error) {
	if depth > maxReplyDepth {
		return nil, protoErr("reply nesting exceeds %d levels", maxReplyDepth)
	}
	line, err := readLine(r, maxLineSize)
	if err != nil {
		return nil, err
	}
	if len(line) == 0 {
		return nil, protoErr("empty reply line")
	}

	prefix, payload := line[0], line[1:]
	switch prefix {
	case '+':
		return string(payload), nil
	case '-':
		return nil, &Error{Msg: string(payload)}
	case ':':
		n, err := parseInt(payload)
		if err != nil {
			return nil, protoErr("invalid integer reply %q", payload)
		}
		return n, nil
	case '$':
		n, err := parseInt(payload)
		if err != nil {
			return nil, protoErr("invalid bulk length %q", payload)
		}
		switch {
		case n == -1:
			return nil, nil
		case n < 0 || n > maxBulkSize:
			return nil, protoErr("bulk length %d out of range", n)
		}
		return readBulk(r, n)
	case '*':
		n, err := parseInt(payload)
		if err != nil {
			return nil, protoErr("invalid array length %q", payload)
		}
		switch {
		case n == -1:
			return nil, nil
		case n < 0 || n > maxArrayLen:
			return nil, protoErr("array length %d out of range", n)
		}
		hint := int(n)
		if hint > arrayCapHint {
			hint = arrayCapHint
		}
		arr := make([]any, 0, hint)
		for i := int64(0); i < n; i++ {
			elem, rerr := readReply(r, depth+1)
			if rerr != nil {
				if respErr, ok := rerr.(*Error); ok {
					arr = append(arr, respErr)
					continue
				}
				return nil, rerr
			}
			arr = append(arr, elem)
		}
		return arr, nil
	default:
		return nil, protoErr("unknown reply type %q", prefix)
	}
}

// readLine reads one CRLF-terminated line (without the terminator) of at most
// max bytes. It never buffers more than max bytes.
func readLine(r *bufio.Reader, max int) ([]byte, error) {
	var line []byte
	for {
		frag, err := r.ReadSlice('\n')
		if len(line)+len(frag) > max {
			return nil, protoErr("line exceeds %d bytes", max)
		}
		if err == nil {
			line = append(line, frag...)
			break
		}
		if err != bufio.ErrBufferFull {
			if err == io.EOF && len(line)+len(frag) > 0 {
				return nil, io.ErrUnexpectedEOF
			}
			return nil, err
		}
		line = append(line, frag...)
	}
	if len(line) < 2 || line[len(line)-2] != '\r' {
		return nil, protoErr("line is not CRLF terminated")
	}
	return line[:len(line)-2], nil
}

// readBulk reads a bulk string payload of n bytes followed by CRLF.
func readBulk(r *bufio.Reader, n int64) (any, error) {
	var data []byte
	if n <= bulkAllocThreshold {
		data = make([]byte, n)
		if _, err := io.ReadFull(r, data); err != nil {
			return nil, noEOF(err)
		}
	} else {
		var b bytes.Buffer
		b.Grow(bulkAllocThreshold)
		if _, err := io.CopyN(&b, r, n); err != nil {
			return nil, noEOF(err)
		}
		data = b.Bytes()
	}
	var term [2]byte
	if _, err := io.ReadFull(r, term[:]); err != nil {
		return nil, noEOF(err)
	}
	if term[0] != '\r' || term[1] != '\n' {
		return nil, protoErr("bulk string is not CRLF terminated")
	}
	return string(data), nil
}

// noEOF converts a clean io.EOF in the middle of a reply into
// io.ErrUnexpectedEOF so callers can distinguish truncation from an idle close.
func noEOF(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

func parseInt(b []byte) (int64, error) {
	if len(b) == 0 {
		return 0, errors.New("empty integer")
	}
	return strconv.ParseInt(string(b), 10, 64)
}
