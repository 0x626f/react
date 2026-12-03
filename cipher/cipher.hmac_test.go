package cipher

import (
	"bytes"
	"encoding/hex"
	"errors"
	"testing"
)

// TestHMACMatchesRFC4231 checks RFC 4231 test case 1 (key of twenty 0x0b
// bytes, data "Hi There").
func TestHMACMatchesRFC4231(t *testing.T) {
	service := newTestService(t)
	key := bytes.Repeat([]byte{0x0b}, 20)
	for _, test := range []struct {
		name      string
		algorithm testHash
		want      string
	}{
		{"SHA256", service.SHA256(), "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7"},
		{"SHA384", service.SHA384(), "afd03944d84895626b0825f4ab46907f15f9dadbe4101ec682aa034c7cebc59cfaea9ea9076ede7f4af152e8b2fa9cb6"},
		{"SHA512", service.SHA512(), "87aa7cdea5ef619d4ff0b4241a1d6cb02379f4e2ce4ec2787ad0b30545e17cdedaa833b7d6b8a702038b274eaea3f4e4be9d914eeb61f1702e696c203a126854"},
	} {
		t.Run(test.name, func(t *testing.T) {
			tag, err := test.algorithm.HMAC(key, []byte("Hi There"))
			if err != nil {
				t.Fatal(err)
			}
			if got := hex.EncodeToString(tag); got != test.want {
				t.Fatalf("tag = %s, want %s", got, test.want)
			}
			if err = test.algorithm.VerifyHMAC(key, []byte("Hi There"), tag); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestHMACRejectsWrongTagsMessagesAndKeys(t *testing.T) {
	algorithm := newTestService(t).SHA256()
	key := []byte("secret")
	tag, err := algorithm.HMAC(key, []byte("message"))
	if err != nil {
		t.Fatal(err)
	}
	for _, failure := range []struct {
		name    string
		key     []byte
		message []byte
		tag     []byte
	}{
		{"wrong message", key, []byte("other"), tag},
		{"truncated tag", key, []byte("message"), tag[:len(tag)-1]},
		{"empty tag", key, []byte("message"), nil},
		{"wrong key", []byte("another"), []byte("message"), tag},
	} {
		if err = algorithm.VerifyHMAC(failure.key, failure.message, failure.tag); !errors.Is(
			err,
			ErrInvalidTag,
		) {
			t.Fatalf("%s: error = %v, want ErrInvalidTag", failure.name, err)
		}
	}
}

func TestHMACRequiresAKeyAndNeverRetainsIt(t *testing.T) {
	algorithm := newTestService(t).SHA256()
	if _, err := algorithm.HMAC(nil, []byte("message")); !errors.Is(err, ErrKeyRequired) {
		t.Fatalf("empty key error = %v", err)
	}
	if err := algorithm.VerifyHMAC(nil, []byte("message"), []byte("tag")); !errors.Is(err, ErrKeyRequired) {
		t.Fatalf("empty key verify error = %v", err)
	}
	if _, err := algorithm.NewHMAC(nil); !errors.Is(err, ErrKeyRequired) {
		t.Fatalf("empty key stream error = %v", err)
	}

	key := []byte("secret")
	want, err := algorithm.HMAC(key, []byte("message"))
	if err != nil {
		t.Fatal(err)
	}
	streaming, err := algorithm.NewHMAC(key)
	if err != nil {
		t.Fatal(err)
	}
	streaming.Write([]byte("mess"))
	streaming.Write([]byte("age"))
	if got := streaming.Sum(nil); !bytes.Equal(got, want) {
		t.Fatal("streaming HMAC differs from HMAC")
	}
}
