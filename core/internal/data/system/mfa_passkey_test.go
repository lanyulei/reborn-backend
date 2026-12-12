package data

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"strings"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	"github.com/lanyulei/reborn/backend/core/internal/conf"

	"github.com/go-webauthn/webauthn/protocol/webauthncbor"
	"github.com/go-webauthn/webauthn/protocol/webauthncose"
)

const (
	testWebauthnSite   = "ops.example.com"
	testWebauthnOrigin = "https://ops.example.com"
)

// softAuthenticator 软件验证器：ES256 密钥、不带证明（fmt=none），按 WebAuthn 报文格式手工组装浏览器的应答。
// 用来对真实的协议校验（go-webauthn）做端到端测试，不依赖浏览器与硬件。
type softAuthenticator struct {
	key     *ecdsa.PrivateKey
	id      []byte
	counter uint32
	origin  string
	rpID    string
}

func newSoftAuthenticator(t *testing.T) *softAuthenticator {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	id := make([]byte, 32)
	if _, err := rand.Read(id); err != nil {
		t.Fatalf("generate credential id: %v", err)
	}
	return &softAuthenticator{key: key, id: id, origin: testWebauthnOrigin, rpID: testWebauthnSite}
}

func b64(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }

// passkeyChallenge 从下发给浏览器的选项里取挑战值（base64url 文本，原样放回 clientDataJSON）。
func passkeyChallenge(t *testing.T, options []byte) string {
	t.Helper()
	var o struct {
		PublicKey struct {
			Challenge string `json:"challenge"`
		} `json:"publicKey"`
	}
	if err := json.Unmarshal(options, &o); err != nil || o.PublicKey.Challenge == "" {
		t.Fatalf("options without publicKey.challenge: %s (%v)", options, err)
	}
	return o.PublicKey.Challenge
}

func (a *softAuthenticator) clientData(t *testing.T, typ, challenge string) []byte {
	t.Helper()
	raw, err := json.Marshal(map[string]any{"type": typ, "challenge": challenge, "origin": a.origin, "crossOrigin": false})
	if err != nil {
		t.Fatalf("encode client data: %v", err)
	}
	return raw
}

// authData 验证器数据：rpIdHash | flags | signCount [| 凭据数据]。flags：UP(0x01) | UV(0x04)，带凭据数据时加 AT(0x40)。
func (a *softAuthenticator) authData(t *testing.T, attested bool) []byte {
	t.Helper()
	hash := sha256.Sum256([]byte(a.rpID))
	out := append([]byte{}, hash[:]...)
	flags := byte(0x01 | 0x04)
	if attested {
		flags |= 0x40
	}
	out = append(out, flags)
	out = binary.BigEndian.AppendUint32(out, a.counter)
	if !attested {
		return out
	}
	x, y := make([]byte, 32), make([]byte, 32)
	a.key.X.FillBytes(x)
	a.key.Y.FillBytes(y)
	cose, err := webauthncbor.Marshal(webauthncose.EC2PublicKeyData{
		PublicKeyData: webauthncose.PublicKeyData{KeyType: int64(webauthncose.EllipticKey), Algorithm: int64(webauthncose.AlgES256)},
		Curve:         int64(webauthncose.P256), XCoord: x, YCoord: y,
	})
	if err != nil {
		t.Fatalf("encode cose key: %v", err)
	}
	out = append(out, make([]byte, 16)...)                      // aaguid 全零
	out = binary.BigEndian.AppendUint16(out, uint16(len(a.id))) //nolint:gosec // G115：凭据 ID 固定 32 字节
	out = append(out, a.id...)
	return append(out, cose...)
}

// create 对应 navigator.credentials.create() 的应答。
func (a *softAuthenticator) create(t *testing.T, options []byte) []byte {
	t.Helper()
	attestation, err := webauthncbor.Marshal(map[string]any{"fmt": "none", "attStmt": map[string]any{}, "authData": a.authData(t, true)})
	if err != nil {
		t.Fatalf("encode attestation object: %v", err)
	}
	raw, err := json.Marshal(map[string]any{
		// 与前端 features/identity/webauthn.ts 提交的形态一致（含 authenticatorAttachment / clientExtensionResults）。
		"id": b64(a.id), "rawId": b64(a.id), "type": "public-key",
		"authenticatorAttachment": "platform", "clientExtensionResults": map[string]any{},
		"response": map[string]any{
			"clientDataJSON":    b64(a.clientData(t, "webauthn.create", passkeyChallenge(t, options))),
			"attestationObject": b64(attestation),
			"transports":        []string{"internal"},
		},
	})
	if err != nil {
		t.Fatalf("encode creation response: %v", err)
	}
	return raw
}

// get 对应 navigator.credentials.get() 的应答：签名计数先加一，再对 authData || SHA-256(clientDataJSON) 签名。
func (a *softAuthenticator) get(t *testing.T, options []byte, userHandle []byte) []byte {
	t.Helper()
	a.counter++
	return a.sign(t, options, userHandle)
}

func (a *softAuthenticator) sign(t *testing.T, options []byte, userHandle []byte) []byte {
	t.Helper()
	clientData := a.clientData(t, "webauthn.get", passkeyChallenge(t, options))
	authData := a.authData(t, false)
	clientHash := sha256.Sum256(clientData)
	digest := sha256.Sum256(append(append([]byte{}, authData...), clientHash[:]...))
	sig, err := ecdsa.SignASN1(rand.Reader, a.key, digest[:])
	if err != nil {
		t.Fatalf("sign assertion: %v", err)
	}
	response := map[string]any{"clientDataJSON": b64(clientData), "authenticatorData": b64(authData), "signature": b64(sig)}
	if userHandle != nil {
		response["userHandle"] = b64(userHandle)
	}
	raw, err := json.Marshal(map[string]any{
		"id": b64(a.id), "rawId": b64(a.id), "type": "public-key",
		"authenticatorAttachment": "platform", "clientExtensionResults": map[string]any{}, "response": response,
	})
	if err != nil {
		t.Fatalf("encode assertion response: %v", err)
	}
	return raw
}

func newTestPasskeyEngine(t *testing.T) *passkeyEngine {
	t.Helper()
	settings, err := biz.NewMfaSettings(&conf.Security{Mfa: &conf.Security_Mfa{RpId: testWebauthnSite, RpOrigins: testWebauthnOrigin}})
	if err != nil {
		t.Fatalf("NewMfaSettings() error = %v", err)
	}
	engine, err := NewPasskeyEngine(settings)
	if err != nil {
		t.Fatalf("NewPasskeyEngine() error = %v", err)
	}
	return engine
}

var (
	passkeyAlice = biz.PasskeyUser{ID: "0195f3a0-0000-7000-8000-000000000001", Name: "alice", DisplayName: "Alice"}
	passkeyBob   = biz.PasskeyUser{ID: "0195f3a0-0000-7000-8000-000000000002", Name: "bob", DisplayName: "Bob"}
)

// enroll 走一遍完整的登记，返回落库形态的通行密钥。
func enroll(t *testing.T, e *passkeyEngine, user biz.PasskeyUser, a *softAuthenticator, existing []*biz.Passkey) *biz.Passkey {
	t.Helper()
	options, session, err := e.BeginRegistration(user, existing)
	if err != nil {
		t.Fatalf("BeginRegistration() error = %v", err)
	}
	credentialID, data, err := e.FinishRegistration(user, existing, session, a.create(t, options))
	if err != nil {
		t.Fatalf("FinishRegistration() error = %v", err)
	}
	if string(credentialID) != string(a.id) {
		t.Fatalf("credential id = %x, want %x", credentialID, a.id)
	}
	return &biz.Passkey{ID: "pk-" + b64(a.id[:6]), UserID: user.ID, CredentialID: credentialID, Data: data}
}

// TestPasskeyEngine_Unconfigured 没有配置站点：不可用，仪式方法返回错误而不是 panic。
func TestPasskeyEngine_Unconfigured(t *testing.T) {
	settings, err := biz.NewMfaSettings(&conf.Security{})
	if err != nil {
		t.Fatalf("NewMfaSettings() error = %v", err)
	}
	e, err := NewPasskeyEngine(settings)
	if err != nil || e.Available() {
		t.Fatalf("NewPasskeyEngine(no site) = available %v, err %v", e.Available(), err)
	}
	if _, _, err := e.BeginRegistration(passkeyAlice, nil); err == nil {
		t.Error("BeginRegistration() without a site returned no error")
	}
	if _, _, err := e.BeginAssertion(passkeyAlice, nil); err == nil {
		t.Error("BeginAssertion() without a site returned no error")
	}
	if _, _, err := e.FinishAssertion(passkeyAlice, nil, []byte(`{}`), []byte(`{}`)); err == nil {
		t.Error("FinishAssertion() without a site returned no error")
	}
}

// TestPasskeyEngine_RoundTrip 真实协议校验下的登记 + 两次断言：签名计数写回后下一次仍能通过；选项的形态符合前端的约定。
func TestPasskeyEngine_RoundTrip(t *testing.T) {
	e := newTestPasskeyEngine(t)
	a := newSoftAuthenticator(t)

	options, _, err := e.BeginRegistration(passkeyAlice, nil)
	if err != nil {
		t.Fatalf("BeginRegistration() error = %v", err)
	}
	var creation struct {
		PublicKey struct {
			RP   struct{ ID string }
			User struct{ ID, Name string }
			// 超时以毫秒下发。
			Timeout                int
			Attestation            string
			AuthenticatorSelection struct{ ResidentKey, UserVerification string }
		}
	}
	if err := json.Unmarshal(options, &creation); err != nil {
		t.Fatalf("decode options: %v", err)
	}
	pk := creation.PublicKey
	if pk.RP.ID != testWebauthnSite || pk.User.Name != "alice" || pk.Timeout != int(passkeyCeremonyTimeout/time.Millisecond) ||
		pk.AuthenticatorSelection.ResidentKey != "discouraged" || pk.AuthenticatorSelection.UserVerification != "preferred" ||
		(pk.Attestation != "" && pk.Attestation != "none") {
		t.Fatalf("creation options = %s", options)
	}
	// user handle 是用户 ID 的 16 个原始字节，不含登录名。
	if handle, err := base64.RawURLEncoding.DecodeString(pk.User.ID); err != nil || len(handle) != 16 {
		t.Fatalf("user handle = %q (%v), want 16 raw bytes", pk.User.ID, err)
	}

	passkey := enroll(t, e, passkeyAlice, a, nil)
	// 平台验证器即使被要求「不必可发现」也常常带回 user handle：带对的（用户 ID 的 16 字节）与不带都要通过。
	handle, err := base64.RawURLEncoding.DecodeString(pk.User.ID)
	if err != nil {
		t.Fatalf("decode user handle: %v", err)
	}
	for i, userHandle := range [][]byte{nil, handle} {
		options, session, err := e.BeginAssertion(passkeyAlice, []*biz.Passkey{passkey})
		if err != nil {
			t.Fatalf("BeginAssertion() error = %v", err)
		}
		if !strings.Contains(string(options), b64(a.id)) {
			t.Fatalf("assertion options do not list the credential: %s", options)
		}
		id, data, err := e.FinishAssertion(passkeyAlice, []*biz.Passkey{passkey}, session, a.get(t, options, userHandle))
		if err != nil || id != passkey.ID {
			t.Fatalf("FinishAssertion(#%d) = %q, err %v", i+1, id, err)
		}
		passkey.Data = data
	}
	// 已登记的凭据进入排除清单：同一个验证器不能给同一账号登记两次。
	options, _, err = e.BeginRegistration(passkeyAlice, []*biz.Passkey{passkey})
	if err != nil || !strings.Contains(string(options), "excludeCredentials") || !strings.Contains(string(options), b64(a.id)) {
		t.Fatalf("BeginRegistration(existing) options = %s, err %v", options, err)
	}
}

// TestPasskeyEngine_Rejects 各种不该通过的断言 / 登记。
func TestPasskeyEngine_Rejects(t *testing.T) {
	e := newTestPasskeyEngine(t)
	a := newSoftAuthenticator(t)
	passkey := enroll(t, e, passkeyAlice, a, nil)
	list := []*biz.Passkey{passkey}
	begin := func(t *testing.T) (options, session []byte) {
		t.Helper()
		options, session, err := e.BeginAssertion(passkeyAlice, list)
		if err != nil {
			t.Fatalf("BeginAssertion() error = %v", err)
		}
		return options, session
	}

	t.Run("replayed response against a new challenge", func(t *testing.T) {
		options, session := begin(t)
		response := a.get(t, options, nil)
		if _, data, err := e.FinishAssertion(passkeyAlice, list, session, response); err != nil {
			t.Fatalf("FinishAssertion() error = %v", err)
		} else {
			passkey.Data = data
		}
		_, fresh := begin(t)
		if _, _, err := e.FinishAssertion(passkeyAlice, list, fresh, response); err == nil {
			t.Fatal("a response signed for an older challenge was accepted")
		}
	})
	t.Run("wrong origin", func(t *testing.T) {
		options, session := begin(t)
		phish := *a
		phish.origin = "https://ops.example.com.evil.test"
		if _, _, err := e.FinishAssertion(passkeyAlice, list, session, phish.get(t, options, nil)); err == nil {
			t.Fatal("an assertion from another origin was accepted")
		}
	})
	t.Run("wrong rp id", func(t *testing.T) {
		options, session := begin(t)
		other := *a
		other.rpID = "other.example.com"
		if _, _, err := e.FinishAssertion(passkeyAlice, list, session, other.get(t, options, nil)); err == nil {
			t.Fatal("an assertion bound to another relying party was accepted")
		}
	})
	t.Run("signed by another key", func(t *testing.T) {
		options, session := begin(t)
		forged := newSoftAuthenticator(t)
		forged.id, forged.counter = a.id, a.counter+10
		if _, _, err := e.FinishAssertion(passkeyAlice, list, session, forged.get(t, options, nil)); err == nil {
			t.Fatal("an assertion signed by a different private key was accepted")
		}
	})
	t.Run("session of another user", func(t *testing.T) {
		options, session, err := e.BeginAssertion(passkeyBob, list)
		if err != nil {
			t.Fatalf("BeginAssertion() error = %v", err)
		}
		if _, _, err := e.FinishAssertion(passkeyAlice, list, session, a.get(t, options, nil)); err == nil {
			t.Fatal("a ceremony begun for another user was accepted")
		}
	})
	t.Run("user handle of another user", func(t *testing.T) {
		options, session := begin(t)
		if _, _, err := e.FinishAssertion(passkeyAlice, list, session, a.get(t, options, []byte("someone-else-16b"))); err == nil {
			t.Fatal("an assertion carrying another user handle was accepted")
		}
	})
	t.Run("credential not in the allow list", func(t *testing.T) {
		stranger := newSoftAuthenticator(t)
		options, session := begin(t)
		if _, _, err := e.FinishAssertion(passkeyAlice, list, session, stranger.get(t, options, nil)); err == nil {
			t.Fatal("an unknown credential was accepted")
		}
	})
	t.Run("expired ceremony", func(t *testing.T) {
		options, session := begin(t)
		var state map[string]any
		if err := json.Unmarshal(session, &state); err != nil {
			t.Fatalf("decode session: %v", err)
		}
		state["expires"] = time.Now().Add(-time.Minute).UTC().Format(time.RFC3339)
		expired, _ := json.Marshal(state)
		if _, _, err := e.FinishAssertion(passkeyAlice, list, expired, a.get(t, options, nil)); err == nil {
			t.Fatal("an assertion for an expired ceremony was accepted")
		}
	})
	t.Run("signature counter did not advance", func(t *testing.T) {
		// 先正常通过一次并写回计数，再用同一个计数值签一次（克隆出来的验证器会这样）。
		options, session := begin(t)
		_, data, err := e.FinishAssertion(passkeyAlice, list, session, a.get(t, options, nil))
		if err != nil {
			t.Fatalf("FinishAssertion() error = %v", err)
		}
		passkey.Data = data
		options, session = begin(t)
		if _, _, err := e.FinishAssertion(passkeyAlice, list, session, a.sign(t, options, nil)); err == nil || !strings.Contains(err.Error(), "cloned") {
			t.Fatalf("FinishAssertion(stale counter) error = %v, want clone rejection", err)
		}
	})
	t.Run("garbage", func(t *testing.T) {
		_, session := begin(t)
		for _, response := range []string{"", "{}", "not json", `{"id":"x","rawId":"x","type":"public-key","response":{}}`} {
			if _, _, err := e.FinishAssertion(passkeyAlice, list, session, []byte(response)); err == nil {
				t.Errorf("FinishAssertion(%q) returned no error", response)
			}
		}
		if _, _, err := e.FinishAssertion(passkeyAlice, list, []byte("not json"), []byte("{}")); err == nil {
			t.Error("FinishAssertion() with a corrupt session returned no error")
		}
	})
	t.Run("registration from another origin", func(t *testing.T) {
		options, session, err := e.BeginRegistration(passkeyAlice, nil)
		if err != nil {
			t.Fatalf("BeginRegistration() error = %v", err)
		}
		phish := newSoftAuthenticator(t)
		phish.origin = "https://evil.test"
		if _, _, err := e.FinishRegistration(passkeyAlice, nil, session, phish.create(t, options)); err == nil {
			t.Fatal("a registration from another origin was accepted")
		}
	})
	t.Run("registration against another user's ceremony", func(t *testing.T) {
		options, session, err := e.BeginRegistration(passkeyBob, nil)
		if err != nil {
			t.Fatalf("BeginRegistration() error = %v", err)
		}
		if _, _, err := e.FinishRegistration(passkeyAlice, nil, session, newSoftAuthenticator(t).create(t, options)); err == nil {
			t.Fatal("a registration begun for another user was accepted")
		}
	})
}
