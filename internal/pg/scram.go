package pg

import (
	"crypto/hmac"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// md5AuthResponse computes the PostgreSQL MD5 password response:
// "md5" + hex(md5(hex(md5(password + user)) + salt)).
func md5AuthResponse(user, password string, salt []byte) string {
	h1 := md5.Sum([]byte(password + user))
	h1hex := hex.EncodeToString(h1[:])

	h := md5.New()
	h.Write([]byte(h1hex))
	h.Write(salt)
	return "md5" + hex.EncodeToString(h.Sum(nil))
}

func hmacSHA256(key []byte, parts ...string) []byte {
	m := hmac.New(sha256.New, key)
	for _, p := range parts {
		m.Write([]byte(p))
	}
	return m.Sum(nil)
}

// pbkdf2SHA256 implements PBKDF2 (RFC 8018) with HMAC-SHA256 as the PRF.
func pbkdf2SHA256(password, salt []byte, iter, keyLen int) []byte {
	prf := hmac.New(sha256.New, password)
	hashLen := prf.Size()
	numBlocks := (keyLen + hashLen - 1) / hashLen
	if numBlocks == 0 {
		return []byte{}
	}

	var blockIdx [4]byte
	dk := make([]byte, 0, numBlocks*hashLen)
	u := make([]byte, hashLen)
	t := make([]byte, hashLen)
	for block := 1; block <= numBlocks; block++ {
		prf.Reset()
		prf.Write(salt)
		binary.BigEndian.PutUint32(blockIdx[:], uint32(block))
		prf.Write(blockIdx[:])
		u = prf.Sum(u[:0])
		copy(t, u)

		for n := 2; n <= iter; n++ {
			prf.Reset()
			prf.Write(u)
			u = prf.Sum(u[:0])
			for i := range t {
				t[i] ^= u[i]
			}
		}
		dk = append(dk, t...)
	}
	return dk[:keyLen]
}

// maxSCRAMIterations bounds the PBKDF2 work a (possibly hostile) server can
// demand from us.
const maxSCRAMIterations = 1_000_000

// scramClient implements the client side of SCRAM-SHA-256 (RFC 5802 / RFC 7677)
// without channel binding, as used by PostgreSQL for SASL authentication.
//
// Note: the password is used as-is (UTF-8); SASLprep (RFC 4013) is not applied.
type scramClient struct {
	username string
	password string
	nonce    string

	clientFirstBare string // "n=<user>,r=<client nonce>"
	serverFirst     string
	clientFinal     string // without the ",p=..." proof
	authMessage     string

	saltedPassword    []byte
	expectedServerSig []byte
	serverVerified    bool
}

// newSCRAMClient creates a SCRAM-SHA-256 client. PostgreSQL ignores the SCRAM
// username (it authenticates the startup user), so callers pass "".
func newSCRAMClient(username, password, nonce string) *scramClient {
	return &scramClient{
		username:        username,
		password:        password,
		nonce:           nonce,
		clientFirstBare: "n=" + escapeSASLName(username) + ",r=" + nonce,
	}
}

// escapeSASLName escapes "=" and "," in a SCRAM username per RFC 5802.
func escapeSASLName(s string) string {
	s = strings.ReplaceAll(s, "=", "=3D")
	return strings.ReplaceAll(s, ",", "=2C")
}

// clientFirst returns the client-first-message, including the GS2 header
// "n,," (no channel binding, no authorization identity).
func (c *scramClient) clientFirst() string {
	return "n,," + c.clientFirstBare
}

// handleServerFirst consumes the server-first-message and returns the
// client-final-message (including the proof).
func (c *scramClient) handleServerFirst(serverFirst string) (string, error) {
	attrs, err := parseSCRAMAttrs(serverFirst)
	if err != nil {
		return "", fmt.Errorf("malformed server-first-message: %w", err)
	}
	serverNonce, ok := attrs['r']
	if !ok {
		return "", errors.New("malformed server-first-message: missing nonce")
	}
	if len(serverNonce) <= len(c.nonce) || !strings.HasPrefix(serverNonce, c.nonce) {
		return "", errors.New("server nonce does not extend the client nonce")
	}
	saltB64, ok := attrs['s']
	if !ok {
		return "", errors.New("malformed server-first-message: missing salt")
	}
	salt, err := base64.StdEncoding.DecodeString(saltB64)
	if err != nil {
		return "", errors.New("malformed server-first-message: invalid salt encoding")
	}
	iterStr, ok := attrs['i']
	if !ok {
		return "", errors.New("malformed server-first-message: missing iteration count")
	}
	iter, err := parseIterations(iterStr)
	if err != nil {
		return "", err
	}

	c.serverFirst = serverFirst
	c.saltedPassword = pbkdf2SHA256([]byte(c.password), salt, iter, sha256.Size)

	clientKey := hmacSHA256(c.saltedPassword, "Client Key")
	storedKey := sha256.Sum256(clientKey)

	// biws is base64("n,,"): the GS2 header echoed back without channel binding.
	c.clientFinal = "c=biws,r=" + serverNonce
	c.authMessage = c.clientFirstBare + "," + serverFirst + "," + c.clientFinal

	clientSignature := hmacSHA256(storedKey[:], c.authMessage)
	proof := make([]byte, len(clientKey))
	for i := range clientKey {
		proof[i] = clientKey[i] ^ clientSignature[i]
	}

	serverKey := hmacSHA256(c.saltedPassword, "Server Key")
	c.expectedServerSig = hmacSHA256(serverKey, c.authMessage)
	return c.clientFinal + ",p=" + base64.StdEncoding.EncodeToString(proof), nil
}

// verifyServerFinal checks the server-final-message, in particular the server
// signature "v=..." (which proves the server knows the stored credentials).
func (c *scramClient) verifyServerFinal(serverFinal string) error {
	attrs, err := parseSCRAMAttrs(serverFinal)
	if err != nil {
		return fmt.Errorf("malformed server-final-message: %w", err)
	}
	if msg, ok := attrs['e']; ok {
		return fmt.Errorf("server rejected authentication: %s", msg)
	}
	if c.expectedServerSig == nil {
		return errors.New("unexpected server-final-message before server-first-message")
	}
	v, ok := attrs['v']
	if !ok {
		return errors.New("malformed server-final-message: missing server signature")
	}
	got, err := base64.StdEncoding.DecodeString(v)
	if err != nil {
		return errors.New("malformed server-final-message: invalid server signature encoding")
	}
	if !hmac.Equal(got, c.expectedServerSig) {
		return errors.New("server signature mismatch")
	}
	c.serverVerified = true
	return nil
}

func parseIterations(s string) (int, error) {
	if s == "" {
		return 0, errors.New("malformed server-first-message: empty iteration count")
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, errors.New("malformed server-first-message: invalid iteration count")
		}
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < 1 {
		return 0, errors.New("malformed server-first-message: invalid iteration count")
	}
	if n > maxSCRAMIterations {
		return 0, fmt.Errorf("server requested %d SCRAM iterations (limit %d)", n, maxSCRAMIterations)
	}
	return n, nil
}

// parseSCRAMAttrs parses comma-separated "k=v" SCRAM attributes. Keys must be
// single characters; values may contain '=' (e.g. base64 padding).
func parseSCRAMAttrs(msg string) (map[byte]string, error) {
	attrs := make(map[byte]string, 4)
	if msg == "" {
		return nil, errors.New("empty message")
	}
	for _, part := range strings.Split(msg, ",") {
		if len(part) < 2 || part[1] != '=' {
			return nil, fmt.Errorf("invalid attribute %q", part)
		}
		key := part[0]
		if _, dup := attrs[key]; dup {
			return nil, fmt.Errorf("duplicate attribute %q", key)
		}
		attrs[key] = part[2:]
	}
	return attrs, nil
}

// randomNonce returns a fresh SCRAM client nonce: 18 random bytes in standard
// base64 (24 printable characters, never containing a comma).
func randomNonce() (string, error) {
	var buf [18]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("pg: generate SCRAM nonce: %w", err)
	}
	return base64.StdEncoding.EncodeToString(buf[:]), nil
}
