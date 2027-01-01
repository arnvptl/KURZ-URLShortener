package pg

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"time"
)

const (
	protocolVersion30 = 196608 // 3.0

	// maxMessageSize bounds a single backend message so a corrupt or hostile
	// length prefix cannot make us allocate unbounded memory.
	maxMessageSize = 64 << 20

	authOK                = 0
	authCleartextPassword = 3
	authMD5Password       = 5
	authSASL              = 10
	authSASLContinue      = 11
	authSASLFinal         = 12
)

// protocolError marks a malformed or unexpected message from the server.
type protocolError struct{ msg string }

func (e *protocolError) Error() string { return "pg: protocol error: " + e.msg }

func protoError(msg string) error { return &protocolError{msg: msg} }

// wrapConnErr wraps a connection-level error, preferring the context's error
// when the failure was caused by cancellation or a deadline.
func wrapConnErr(ctx context.Context, what string, err error) error {
	if cerr := ctx.Err(); cerr != nil {
		return fmt.Errorf("pg: %s: %w", what, cerr)
	}
	var pe *protocolError
	if errors.As(err, &pe) {
		return pe
	}
	return fmt.Errorf("pg: %s: %w", what, err)
}

// conn is one PostgreSQL backend connection. It is owned by at most one
// goroutine at a time (checked out from the pool), so it needs no locking.
type conn struct {
	nc     net.Conn
	br     *bufio.Reader
	wbuf   []byte // reusable frontend message buffer
	reused bool   // true if the connection has completed at least one op
}

// writeFull writes all of p, reporting how many bytes reached the socket.
func writeFull(w io.Writer, p []byte) (int, error) {
	written := 0
	for written < len(p) {
		n, err := w.Write(p[written:])
		written += n
		if err != nil {
			return written, err
		}
		if n == 0 {
			return written, io.ErrShortWrite
		}
	}
	return written, nil
}

// beginIO arms the connection deadline for ctx and arranges for ctx
// cancellation (even without a deadline) to interrupt blocked I/O by expiring
// the deadline. The returned function must be called when the operation ends;
// it waits for any in-flight cancellation callback and clears the deadline.
func (c *conn) beginIO(ctx context.Context) (end func()) {
	if dl, ok := ctx.Deadline(); ok {
		_ = c.nc.SetDeadline(dl)
	}
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(done)
		_ = c.nc.SetDeadline(time.Unix(1, 0))
	})
	return func() {
		if !stop() {
			<-done
		}
		_ = c.nc.SetDeadline(time.Time{})
	}
}

// writeMsg writes one frontend message: type byte, int32 length (including
// itself), then the payload parts. It returns the number of bytes written and
// the total message size.
func (c *conn) writeMsg(typ byte, parts ...[]byte) (written, total int, err error) {
	msg := c.wbuf[:0]
	msg = append(msg, typ, 0, 0, 0, 0)
	for _, p := range parts {
		msg = append(msg, p...)
	}
	binary.BigEndian.PutUint32(msg[1:5], uint32(len(msg)-1))
	c.wbuf = msg
	written, err = writeFull(c.nc, msg)
	return written, len(msg), err
}

// writeQuery writes a Simple Query ('Q') message with a NUL-terminated SQL
// string.
func (c *conn) writeQuery(sql string) (written, total int, err error) {
	msg := c.wbuf[:0]
	msg = append(msg, 'Q', 0, 0, 0, 0)
	msg = append(msg, sql...)
	msg = append(msg, 0)
	binary.BigEndian.PutUint32(msg[1:5], uint32(len(msg)-1))
	c.wbuf = msg
	written, err = writeFull(c.nc, msg)
	return written, len(msg), err
}

// readMessage reads one backend message. The returned body is freshly
// allocated (or nil for empty bodies).
func (c *conn) readMessage() (typ byte, body []byte, err error) {
	var hdr [5]byte
	if _, err := io.ReadFull(c.br, hdr[:]); err != nil {
		return 0, nil, err
	}
	length := int32(binary.BigEndian.Uint32(hdr[1:]))
	if length < 4 || length > maxMessageSize {
		return 0, nil, protoError(fmt.Sprintf("invalid message length %d for message %q", length, hdr[0]))
	}
	n := int(length) - 4
	if n == 0 {
		return hdr[0], nil, nil
	}
	body = make([]byte, n)
	if _, err := io.ReadFull(c.br, body); err != nil {
		return 0, nil, err
	}
	return hdr[0], body, nil
}

// buildStartupMessage builds a protocol 3.0 StartupMessage.
func buildStartupMessage(cfg *dsnConfig) []byte {
	params := [][2]string{
		{"user", cfg.user},
		{"database", cfg.database},
		{"client_encoding", "UTF8"},
		{"application_name", cfg.appName},
	}
	buf := make([]byte, 0, 64+len(cfg.user)+len(cfg.database)+len(cfg.appName))
	buf = append(buf, 0, 0, 0, 0) // length placeholder
	buf = binary.BigEndian.AppendUint32(buf, protocolVersion30)
	for _, kv := range params {
		buf = append(buf, kv[0]...)
		buf = append(buf, 0)
		buf = append(buf, kv[1]...)
		buf = append(buf, 0)
	}
	buf = append(buf, 0)
	binary.BigEndian.PutUint32(buf[0:4], uint32(len(buf)))
	return buf
}

// startup performs the startup handshake: StartupMessage followed by the
// authentication exchange up to ReadyForQuery.
func (c *conn) startup(ctx context.Context, cfg *dsnConfig) error {
	end := c.beginIO(ctx)
	defer end()

	if _, err := writeFull(c.nc, buildStartupMessage(cfg)); err != nil {
		return wrapConnErr(ctx, "startup", err)
	}
	return c.authenticate(ctx, cfg)
}

// authenticate drives the Authentication* exchange and consumes
// ParameterStatus / BackendKeyData / NoticeResponse messages until
// ReadyForQuery. Server errors are returned as *Error.
func (c *conn) authenticate(ctx context.Context, cfg *dsnConfig) error {
	var scram *scramClient
	for {
		typ, body, err := c.readMessage()
		if err != nil {
			return wrapConnErr(ctx, "authentication", err)
		}
		switch typ {
		case 'R':
			if len(body) < 4 {
				return protoError("authentication message too short")
			}
			code := binary.BigEndian.Uint32(body[:4])
			rest := body[4:]
			switch code {
			case authOK:
				// AuthenticationOk; ReadyForQuery follows.

			case authCleartextPassword:
				if err := c.sendPassword(cfg.password); err != nil {
					return wrapConnErr(ctx, "send password", err)
				}

			case authMD5Password:
				if len(rest) != 4 {
					return protoError("invalid MD5 authentication salt")
				}
				if err := c.sendPassword(md5AuthResponse(cfg.user, cfg.password, rest)); err != nil {
					return wrapConnErr(ctx, "send MD5 password", err)
				}

			case authSASL:
				mechs := parseCStringList(rest)
				if !containsString(mechs, "SCRAM-SHA-256") {
					if containsString(mechs, "SCRAM-SHA-256-PLUS") {
						return errors.New("pg: server requires SCRAM-SHA-256-PLUS (channel binding), which is not supported")
					}
					return fmt.Errorf("pg: server offered unsupported SASL mechanisms %v (need SCRAM-SHA-256)", mechs)
				}
				nonce, err := randomNonce()
				if err != nil {
					return err
				}
				scram = newSCRAMClient("", cfg.password, nonce)
				if err := c.sendSASLInitialResponse("SCRAM-SHA-256", scram.clientFirst()); err != nil {
					return wrapConnErr(ctx, "send SASL initial response", err)
				}

			case authSASLContinue:
				if scram == nil {
					return protoError("unexpected SASLContinue message")
				}
				final, err := scram.handleServerFirst(string(rest))
				if err != nil {
					return fmt.Errorf("pg: SCRAM-SHA-256: %w", err)
				}
				if _, _, err := c.writeMsg('p', []byte(final)); err != nil {
					return wrapConnErr(ctx, "send SASL response", err)
				}

			case authSASLFinal:
				if scram == nil {
					return protoError("unexpected SASLFinal message")
				}
				if err := scram.verifyServerFinal(string(rest)); err != nil {
					return fmt.Errorf("pg: SCRAM-SHA-256: %w", err)
				}

			default:
				return fmt.Errorf("pg: unsupported authentication method (code %d)", code)
			}

		case 'S', 'K', 'N', 'A':
			// ParameterStatus, BackendKeyData, NoticeResponse,
			// NotificationResponse: ignored.

		case 'E':
			return parseErrorResponse(body)

		case 'Z':
			if len(body) != 1 {
				return protoError("invalid ReadyForQuery message")
			}
			return nil

		default:
			return protoError(fmt.Sprintf("unexpected message %q during startup", typ))
		}
	}
}

func (c *conn) sendPassword(password string) error {
	pw := []byte(password)
	msg := c.wbuf[:0]
	msg = append(msg, 'p', 0, 0, 0, 0)
	msg = append(msg, pw...)
	msg = append(msg, 0)
	binary.BigEndian.PutUint32(msg[1:5], uint32(len(msg)-1))
	c.wbuf = msg
	_, err := writeFull(c.nc, msg)
	return err
}

func (c *conn) sendSASLInitialResponse(mechanism, initial string) error {
	msg := c.wbuf[:0]
	msg = append(msg, 'p', 0, 0, 0, 0)
	msg = append(msg, mechanism...)
	msg = append(msg, 0)
	msg = binary.BigEndian.AppendUint32(msg, uint32(len(initial)))
	msg = append(msg, initial...)
	binary.BigEndian.PutUint32(msg[1:5], uint32(len(msg)-1))
	c.wbuf = msg
	_, err := writeFull(c.nc, msg)
	return err
}

// parseCStringList parses a sequence of NUL-terminated strings terminated by
// an empty string (e.g. the SASL mechanism list).
func parseCStringList(b []byte) []string {
	var out []string
	for len(b) > 0 {
		idx := bytes.IndexByte(b, 0)
		if idx < 0 {
			out = append(out, string(b))
			break
		}
		if idx == 0 {
			break
		}
		out = append(out, string(b[:idx]))
		b = b[idx+1:]
	}
	return out
}

func containsString(list []string, want string) bool {
	for _, s := range list {
		if s == want {
			return true
		}
	}
	return false
}

// parseErrorResponse parses an ErrorResponse body into *Error. It prefers the
// non-localized severity ('V') over the localized one ('S').
func parseErrorResponse(body []byte) *Error {
	e := &Error{}
	var severityNonLocalized string
	for len(body) > 0 {
		field := body[0]
		body = body[1:]
		if field == 0 {
			break
		}
		var val string
		if idx := bytes.IndexByte(body, 0); idx >= 0 {
			val = string(body[:idx])
			body = body[idx+1:]
		} else {
			val = string(body)
			body = nil
		}
		switch field {
		case 'S':
			e.Severity = val
		case 'V':
			severityNonLocalized = val
		case 'C':
			e.Code = val
		case 'M':
			e.Message = val
		case 'D':
			e.Detail = val
		}
	}
	if severityNonLocalized != "" {
		e.Severity = severityNonLocalized
	}
	return e
}

func readCString(b []byte) (val string, rest []byte, ok bool) {
	idx := bytes.IndexByte(b, 0)
	if idx < 0 {
		return "", nil, false
	}
	return string(b[:idx]), b[idx+1:], true
}

func parseRowDescription(body []byte) ([]string, error) {
	if len(body) < 2 {
		return nil, protoError("short RowDescription message")
	}
	n := int(int16(binary.BigEndian.Uint16(body[:2])))
	body = body[2:]
	if n < 0 {
		return nil, protoError("negative column count in RowDescription")
	}
	cols := make([]string, 0, n)
	for i := 0; i < n; i++ {
		name, rest, ok := readCString(body)
		if !ok {
			return nil, protoError("truncated RowDescription message")
		}
		// table OID (4) + column attnum (2) + type OID (4) + type size (2)
		// + type modifier (4) + format code (2) = 18 bytes per column.
		if len(rest) < 18 {
			return nil, protoError("truncated RowDescription message")
		}
		body = rest[18:]
		cols = append(cols, name)
	}
	if len(body) != 0 {
		return nil, protoError("trailing bytes in RowDescription message")
	}
	return cols, nil
}

func parseDataRow(body []byte) ([]any, error) {
	if len(body) < 2 {
		return nil, protoError("short DataRow message")
	}
	n := int(int16(binary.BigEndian.Uint16(body[:2])))
	body = body[2:]
	if n < 0 {
		return nil, protoError("negative column count in DataRow")
	}
	row := make([]any, n)
	for i := 0; i < n; i++ {
		if len(body) < 4 {
			return nil, protoError("truncated DataRow message")
		}
		ln := int32(binary.BigEndian.Uint32(body[:4]))
		body = body[4:]
		if ln == -1 {
			row[i] = nil // SQL NULL
			continue
		}
		if ln < 0 || int64(ln) > int64(len(body)) {
			return nil, protoError("invalid column length in DataRow")
		}
		row[i] = string(body[:ln])
		body = body[ln:]
	}
	if len(body) != 0 {
		return nil, protoError("trailing bytes in DataRow message")
	}
	return row, nil
}

// queryResult is the outcome of one Simple Query round trip.
type queryResult struct {
	columns      []string
	rows         [][]any
	tag          string
	rowsAffected int64
}

// simpleQuery sends sql using the Simple Query protocol and reads messages
// until ReadyForQuery.
//
// Return values:
//   - healthy: the connection is still in a known-good state and may be
//     returned to the pool (true for success and for server-reported errors).
//   - retryable: the failure happened while sending the Query message on a
//     reused connection, before the server could have executed anything; the
//     caller may discard this connection and retry once on a fresh one.
func (c *conn) simpleQuery(ctx context.Context, sql string, collectRows bool) (res queryResult, healthy, retryable bool, err error) {
	end := c.beginIO(ctx)
	defer end()

	written, total, werr := c.writeQuery(sql)
	if werr != nil {
		// A partially written Query message cannot be executed by the server
		// (it is still waiting for the remainder), so retrying on a fresh
		// connection is safe. A write that failed only after every byte was
		// handed to the kernel is treated as ambiguous and is not retried.
		retryable = c.reused && written < total && ctx.Err() == nil
		return queryResult{}, false, retryable, wrapConnErr(ctx, "send query", werr)
	}

	var (
		gotRowDesc bool
		active     bool // currently inside the first result set
		pgErr      *Error
	)
	for {
		typ, body, rerr := c.readMessage()
		if rerr != nil {
			return queryResult{}, false, false, wrapConnErr(ctx, "read query response", rerr)
		}
		switch typ {
		case 'T': // RowDescription
			cols, perr := parseRowDescription(body)
			if perr != nil {
				return queryResult{}, false, false, perr
			}
			if !gotRowDesc {
				gotRowDesc = true
				active = true
				res.columns = cols
			} else {
				// Multiple result sets: keep the first RowDescription and its
				// DataRows; rows belonging to later descriptions are dropped.
				active = false
			}

		case 'D': // DataRow
			if !active || pgErr != nil {
				continue
			}
			if !collectRows {
				continue
			}
			row, perr := parseDataRow(body)
			if perr != nil {
				return queryResult{}, false, false, perr
			}
			if len(row) != len(res.columns) {
				return queryResult{}, false, false, protoError(fmt.Sprintf("DataRow has %d columns, RowDescription has %d", len(row), len(res.columns)))
			}
			res.rows = append(res.rows, row)

		case 'C': // CommandComplete
			tag, _, ok := readCString(body)
			if !ok {
				return queryResult{}, false, false, protoError("malformed CommandComplete message")
			}
			res.tag = tag
			res.rowsAffected = parseCommandTag(tag)

		case 'I': // EmptyQueryResponse
			active = false
			res.tag = ""
			res.rowsAffected = 0

		case 'E': // ErrorResponse
			pgErr = parseErrorResponse(body)
			// Keep reading until ReadyForQuery; the server discards the rest
			// of the query after an error.

		case 'N', 'S', 'A':
			// NoticeResponse, ParameterStatus, NotificationResponse: ignored.

		case 'Z': // ReadyForQuery
			if len(body) != 1 {
				return queryResult{}, false, false, protoError("invalid ReadyForQuery message")
			}
			if pgErr != nil {
				// Server-reported error: the connection is still healthy.
				return queryResult{}, true, false, pgErr
			}
			return res, true, false, nil

		default:
			return queryResult{}, false, false, protoError(fmt.Sprintf("unexpected message %q in query response", typ))
		}
	}
}
