package cipher

import (
	"context"
	"encoding/hex"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"
)

// TestHashesMatchPublishedDigests checks the digests of "abc" from FIPS 180-4,
// FIPS 202 and RFC 7693, through the Service accessors.
func TestHashesMatchPublishedDigests(t *testing.T) {
	service := newTestService(t)
	for _, test := range []struct {
		name      string
		algorithm testHash
		want      string
	}{
		{"SHA256", service.SHA256(), "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"},
		{"SHA384", service.SHA384(), "cb00753f45a35e8bb5a03d699ac65007272c32ab0eded1631a8b605a43ff5bed8086072ba1e7cc2358baeca134c825a7"},
		{"SHA512", service.SHA512(), "ddaf35a193617abacc417349ae20413112e6fa4e89a97ea20a9eeee64b55d39a2192992a274fc1a836ba3c23a3feebbd454d4423643ce80e2a9ac94fa54ca49f"},
		{"SHA512_256", service.SHA512_256(), "53048e2681941ef99b2e29b76b4c7dabe4c2d0c634fc6d46e0e2f13107e7af23"},
		{"SHA3_256", service.SHA3_256(), "3a985da74fe225b2045c172d6bd390bd855f086e3e9d525b46bfe24511431532"},
		{"SHA3_512", service.SHA3_512(), "b751850b1a57168a5693cd924b6b096e08f621827444f70d884f5d0240d2712e10e116e9192af3c91a7ec57647e3934057340b4cf408d5a56592f8274eec53f0"},
		{"BLAKE2b_256", service.BLAKE2b_256(), "bddd813c634239723171ef3fee98579b94964e3bb1cb3e427262c8c068d52319"},
		{"BLAKE2b_512", service.BLAKE2b_512(), "ba80a53f981c4d0d6a2797b69f12f6e94c212f14685ac4b74b12bb6fdbffa2d17d87c5392aab792dc252d5de4533cc9518d38aa8dbf1925ab92386edd4009923"},
	} {
		t.Run(test.name, func(t *testing.T) {
			digest := test.algorithm.Digest([]byte("abc"))
			if got := hex.EncodeToString(digest); got != test.want {
				t.Fatalf("digest = %s, want %s", got, test.want)
			}
			if len(digest) != test.algorithm.Size() {
				t.Fatalf("digest length = %d, Size = %d", len(digest), test.algorithm.Size())
			}
			streaming := test.algorithm.New()
			streaming.Write([]byte("a"))
			streaming.Write([]byte("bc"))
			if got := hex.EncodeToString(streaming.Sum(nil)); got != test.want {
				t.Fatalf("streamed digest = %s, want %s", got, test.want)
			}
		})
	}
}

func TestHashDigestReaderMatchesDigestAndHonorsContext(t *testing.T) {
	algorithm := newTestService(t).SHA256()
	data := strings.Repeat("payload", 10_000)
	got, err := algorithm.DigestReader(t.Context(), iotest.OneByteReader(strings.NewReader(data)))
	if err != nil {
		t.Fatal(err)
	}
	if want := algorithm.Digest([]byte(data)); hex.EncodeToString(got) != hex.EncodeToString(want) {
		t.Fatalf("reader digest = %x, want %x", got, want)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err = algorithm.DigestReader(ctx, strings.NewReader(data)); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled digest error = %v", err)
	}
	if _, err = algorithm.DigestReader(t.Context(), iotest.ErrReader(io.ErrClosedPipe)); !errors.Is(
		err,
		io.ErrClosedPipe,
	) {
		t.Fatalf("reader failure error = %v", err)
	}
}
