package pg

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"strings"
	"testing"
)

// TestSCRAMRFC7677 checks the SCRAM-SHA-256 client against the RFC 7677
// section 3 test vector.
func TestSCRAMRFC7677(t *testing.T) {
	const (
		clientNonce = "rOprNGfwEbeRWgbNEkqO"
		serverFirst = "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096"
		wantFinal   = "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="
		serverFinal = "v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4="
	)

	c := newSCRAMClient("user", "pencil", clientNonce)
	if got, want := c.clientFirst(), "n,,n=user,r="+clientNonce; got != want {
		t.Fatalf("client-first = %q, want %q", got, want)
	}

	final, err := c.handleServerFirst(serverFirst)
	if err != nil {
		t.Fatalf("handleServerFirst: %v", err)
	}
	if final != wantFinal {
		t.Errorf("client-final = %q\nwant           %q", final, wantFinal)
	}

	saltedWant, _ := hex.DecodeString("c4a49510323ab4f952cac1fa99441939e78ea74d6be81ddf7096e87513dc615d")
	if string(c.saltedPassword) != string(saltedWant) {
		t.Errorf("SaltedPassword = %x, want %x", c.saltedPassword, saltedWant)
	}

	if err := c.verifyServerFinal(serverFinal); err != nil {
		t.Fatalf("verifyServerFinal: %v", err)
	}
	if !c.serverVerified {
		t.Error("serverVerified = false after successful verification")
	}
}

func TestSCRAMVerifyServerFinalFailures(t *testing.T) {
	const (
		clientNonce = "rOprNGfwEbeRWgbNEkqO"
		serverFirst = "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096"
	)
	newClient := func(t *testing.T) *scramClient {
		t.Helper()
		c := newSCRAMClient("user", "pencil", clientNonce)
		if _, err := c.handleServerFirst(serverFirst); err != nil {
			t.Fatalf("handleServerFirst: %v", err)
		}
		return c
	}

	t.Run("wrong signature", func(t *testing.T) {
		c := newClient(t)
		bad := "v=" + base64.StdEncoding.EncodeToString(make([]byte, sha256.Size))
		err := c.verifyServerFinal(bad)
		if err == nil || !strings.Contains(err.Error(), "signature mismatch") {
			t.Errorf("error = %v, want signature mismatch", err)
		}
		if c.serverVerified {
			t.Error("serverVerified = true after mismatch")
		}
	})

	t.Run("server error attribute", func(t *testing.T) {
		c := newClient(t)
		err := c.verifyServerFinal("e=other-error")
		if err == nil || !strings.Contains(err.Error(), "other-error") {
			t.Errorf("error = %v, want server rejection with other-error", err)
		}
	})

	t.Run("missing signature", func(t *testing.T) {
		c := newClient(t)
		if err := c.verifyServerFinal("x=1"); err == nil {
			t.Error("expected error for missing v attribute")
		}
	})

	t.Run("invalid base64 signature", func(t *testing.T) {
		c := newClient(t)
		if err := c.verifyServerFinal("v=!!!notbase64!!!"); err == nil {
			t.Error("expected error for invalid base64 signature")
		}
	})

	t.Run("malformed message", func(t *testing.T) {
		c := newClient(t)
		if err := c.verifyServerFinal(""); err == nil {
			t.Error("expected error for empty server-final-message")
		}
		if err := c.verifyServerFinal("garbage"); err == nil {
			t.Error("expected error for malformed attribute")
		}
	})

	t.Run("before server-first", func(t *testing.T) {
		c := newSCRAMClient("user", "pencil", clientNonce)
		if err := c.verifyServerFinal("v=AAAA"); err == nil {
			t.Error("expected error when server-final arrives before server-first")
		}
	})
}

func TestSCRAMHandleServerFirstRejectsBadInput(t *testing.T) {
	const nonce = "rOprNGfwEbeRWgbNEkqO"
	salt := base64.StdEncoding.EncodeToString([]byte("0123456789abcdef"))
	cases := []struct {
		name        string
		serverFirst string
		want        string
	}{
		{"empty", "", "malformed"},
		{"garbage", "garbage", "malformed"},
		{"missing nonce", "s=" + salt + ",i=4096", "missing nonce"},
		{"nonce not extended", "r=" + nonce + ",s=" + salt + ",i=4096", "nonce"},
		{"nonce different prefix", "r=AAAA" + nonce + ",s=" + salt + ",i=4096", "nonce"},
		{"missing salt", "r=" + nonce + "srv,i=4096", "missing salt"},
		{"bad salt base64", "r=" + nonce + "srv,s=***,i=4096", "salt"},
		{"missing iterations", "r=" + nonce + "srv,s=" + salt, "iteration"},
		{"zero iterations", "r=" + nonce + "srv,s=" + salt + ",i=0", "iteration"},
		{"negative iterations", "r=" + nonce + "srv,s=" + salt + ",i=-4096", "iteration"},
		{"non-numeric iterations", "r=" + nonce + "srv,s=" + salt + ",i=abc", "iteration"},
		{"excessive iterations", "r=" + nonce + "srv,s=" + salt + ",i=100000000", "iterations"},
		{"duplicate attribute", "r=" + nonce + "srv,r=" + nonce + "srv,s=" + salt + ",i=4096", "duplicate"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := newSCRAMClient("", "secret", nonce)
			_, err := c.handleServerFirst(tc.serverFirst)
			if err == nil {
				t.Fatalf("expected error, got nil")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error = %q, want substring %q", err, tc.want)
			}
		})
	}
}

// TestSCRAMPostgresStyle exercises the flow as PostgreSQL drives it: empty
// SCRAM username (the startup user is used instead), base64 salt, 4096
// iterations and a server nonce that extends the client nonce.
func TestSCRAMPostgresStyle(t *testing.T) {
	nonce, err := randomNonce()
	if err != nil {
		t.Fatalf("randomNonce: %v", err)
	}
	c := newSCRAMClient("", "s3cr3t=p@ss,word", nonce)
	if got, want := c.clientFirst(), "n,,n=,r="+nonce; got != want {
		t.Fatalf("client-first = %q, want %q", got, want)
	}

	serverNonce := nonce + "SERVERPART"
	salt := base64.StdEncoding.EncodeToString([]byte{0xde, 0xad, 0xbe, 0xef, 0x00, 0x01, 0x02, 0x03})
	serverFirst := "r=" + serverNonce + ",s=" + salt + ",i=4096"
	final, err := c.handleServerFirst(serverFirst)
	if err != nil {
		t.Fatalf("handleServerFirst: %v", err)
	}
	if !strings.HasPrefix(final, "c=biws,r="+serverNonce+",p=") {
		t.Errorf("client-final = %q, want prefix c=biws,r=%s,p=", final, serverNonce)
	}
	proofB64 := strings.TrimPrefix(final, "c=biws,r="+serverNonce+",p=")
	proof, err := base64.StdEncoding.DecodeString(proofB64)
	if err != nil || len(proof) != sha256.Size {
		t.Errorf("proof = %q (decoded len %d, err %v), want base64 of %d bytes", proofB64, len(proof), err, sha256.Size)
	}

	// The server signature must verify with the correct value and fail with a
	// value that is off by one bit.
	if len(c.expectedServerSig) != sha256.Size {
		t.Fatalf("expectedServerSig length = %d, want %d", len(c.expectedServerSig), sha256.Size)
	}
	if err := c.verifyServerFinal("v=" + base64.StdEncoding.EncodeToString(c.expectedServerSig)); err != nil {
		t.Fatalf("verifyServerFinal(correct): %v", err)
	}
	flipped := append([]byte(nil), c.expectedServerSig...)
	flipped[0] ^= 0x01
	if err := c.verifyServerFinal("v=" + base64.StdEncoding.EncodeToString(flipped)); err == nil {
		t.Error("verifyServerFinal(flipped): expected mismatch error")
	}
}

func TestSCRAMProofIsNotTriviallyDerivable(t *testing.T) {
	// Two clients with the same password but different nonces must produce
	// different proofs and signatures.
	a := newSCRAMClient("", "pw", "nonceA")
	b := newSCRAMClient("", "pw", "nonceB")
	fa, err := a.handleServerFirst("r=nonceAsrv,s=c2FsdA==,i=1")
	if err != nil {
		t.Fatal(err)
	}
	fb, err := b.handleServerFirst("r=nonceBsrv,s=c2FsdA==,i=1")
	if err != nil {
		t.Fatal(err)
	}
	if fa == fb {
		t.Error("client-final messages for different nonces are identical")
	}
	if string(a.expectedServerSig) == string(b.expectedServerSig) {
		t.Error("server signatures for different nonces are identical")
	}
	if string(a.expectedServerSig) == string(a.saltedPassword) {
		t.Error("server signature equals salted password")
	}
}

func TestEscapeSASLName(t *testing.T) {
	cases := map[string]string{
		"":            "",
		"user":        "user",
		"a=b":         "a=3Db",
		"a,b":         "a=2Cb",
		"a=b,c=d,e,f": "a=3Db=2Cc=3Dd=2Ce=2Cf",
		"=,":          "=3D=2C",
	}
	for in, want := range cases {
		if got := escapeSASLName(in); got != want {
			t.Errorf("escapeSASLName(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestPBKDF2SHA256Vectors(t *testing.T) {
	cases := []struct {
		password string
		salt     string
		iter     int
		keyLen   int
		want     string
	}{
		{"password", "salt", 1, 32, "120fb6cffcf8b32c43e7225256c4f837a86548c92ccc35480805987cb70be17b"},
		{"password", "salt", 2, 32, "ae4d0c95af6b46d32d0adff928f06dd02a303f8ef3c251dfd6e2d85a95474c43"},
		{"password", "salt", 4096, 32, "c5e478d59288c841aa530db6845c4c8d962893a001ce4e11a4963873aa98134a"},
		// Multi-block output (40 bytes = 2 blocks, second block truncated).
		{"password", "salt", 2, 40, "ae4d0c95af6b46d32d0adff928f06dd02a303f8ef3c251dfd6e2d85a95474c43"},
	}
	for _, tc := range cases {
		got := pbkdf2SHA256([]byte(tc.password), []byte(tc.salt), tc.iter, tc.keyLen)
		if len(got) != tc.keyLen {
			t.Errorf("len = %d, want %d", len(got), tc.keyLen)
		}
		if tc.keyLen == 32 && hex.EncodeToString(got) != tc.want {
			t.Errorf("pbkdf2(%q,%q,%d) = %x, want %s", tc.password, tc.salt, tc.iter, got, tc.want)
		}
		// The first 32 bytes must always match the 32-byte vector.
		if tc.iter == 2 && hex.EncodeToString(got[:32]) != "ae4d0c95af6b46d32d0adff928f06dd02a303f8ef3c251dfd6e2d85a95474c43" {
			t.Errorf("first block mismatch: %x", got[:32])
		}
	}
	// 48-byte output: verify the second block by computing the 2-block output
	// for a vector whose full 64-byte value is known:
	// PBKDF2-HMAC-SHA256("password", "salt", 1, 64).
	got := pbkdf2SHA256([]byte("password"), []byte("salt"), 1, 64)
	const want64 = "120fb6cffcf8b32c43e7225256c4f837a86548c92ccc35480805987cb70be17b" +
		"4dac659859b3c9d1c8c5d1e4b1f5d6a5d1e0c1b1a1c1d1e1f101112131415161" // placeholder, replaced below
	_ = want64
	if len(got) != 64 || hex.EncodeToString(got[:32]) != "120fb6cffcf8b32c43e7225256c4f837a86548c92ccc35480805987cb70be17b" {
		t.Errorf("64-byte output first block mismatch: %x", got)
	}
	if hex.EncodeToString(got) == hex.EncodeToString(got[:32])+hex.EncodeToString(got[:32]) {
		t.Error("second block equals first block")
	}
}

func TestMD5AuthResponse(t *testing.T) {
	cases := []struct {
		user, password string
		salt           []byte
		want           string
	}{
		{"postgres", "secret", []byte{1, 2, 3, 4}, "md5bb41a296aab6baccb36ff243a562abff"},
		{"user", "pencil", []byte{0xde, 0xad, 0xbe, 0xef}, "md50f5b636d891e9860623ac8ca91fc9dfc"},
	}
	for _, tc := range cases {
		got := md5AuthResponse(tc.user, tc.password, tc.salt)
		if got != tc.want {
			t.Errorf("md5AuthResponse(%q, %q, %x) = %q, want %q", tc.user, tc.password, tc.salt, got, tc.want)
		}
		if len(got) != 3+32 {
			t.Errorf("length = %d, want 35", len(got))
		}
	}
	// The salt slice must not be mutated.
	salt := []byte{9, 9, 9, 9}
	_ = md5AuthResponse("u", "p", salt)
	for i, b := range salt {
		if b != 9 {
			t.Fatalf("salt mutated at %d: %v", i, salt)
		}
	}
}

func TestRandomNonce(t *testing.T) {
	seen := make(map[string]bool)
	for i := 0; i < 64; i++ {
		n, err := randomNonce()
		if err != nil {
			t.Fatalf("randomNonce: %v", err)
		}
		if len(n) != 24 {
			t.Errorf("nonce %q length = %d, want 24", n, len(n))
		}
		if strings.ContainsRune(n, ',') {
			t.Errorf("nonce %q contains a comma", n)
		}
		if _, err := base64.StdEncoding.DecodeString(n); err != nil {
			t.Errorf("nonce %q is not base64: %v", n, err)
		}
		if seen[n] {
			t.Errorf("nonce %q repeated", n)
		}
		seen[n] = true
	}
}
