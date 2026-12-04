# cipher

Authenticated encryption, hashing, HMAC, digital signatures and password
hashing, on the standard library and `golang.org/x/crypto`.

`cipher.Register()` builds a non-global module that provides the `*cipher.Service`
under `cipher.ServiceToken`. It has no options and no dependencies, and it
exports the service, so the consumer's module composes it with `Import`.

The service holds no algorithm, no key and no lock. Its accessors return the
stateless implementation of an algorithm, and the key is an argument of every
call, so one service serves concurrent requests that use different algorithms
and different keys, with no blocking. Two values hold settings and are built
once to share: `service.PasswordHasher(options)` validates the argon2id cost
settings and returns an immutable hasher, and an algorithm's
`Keyring(options)` holds the keys of a key rotation.

```go
module := ordersModule.Import(cipher.Register()) // the consumer imports the cipher module
service := cipher.ResolveService(values)         // stateless: one value serves every request

algorithm := service.XChaCha20Poly1305()
sealed, err := algorithm.Encrypt(ctx, key, plaintext, []byte(walletID)) // key per call; associated data
opened, err := algorithm.Decrypt(ctx, key, sealed, []byte(walletID))

keyring, err := algorithm.Keyring(cipher.KeyringOptions{ // built once, shared
	Keys:    map[uint32][]byte{1: oldKey, 2: newKey},
	Primary: 2, // Encrypt seals under key 2; Decrypt opens under either
})
sealed, err = keyring.Encrypt(ctx, plaintext, []byte(walletID)) // carries key ID 2

digest := service.SHA3_256().Digest(data)
tag, err := service.SHA256().HMAC(secret, body)
err = service.SHA256().VerifyHMAC(secret, body, tag) // constant time; cipher.ErrInvalidTag

signature, err := service.Ed25519().Sign(privateKey, message) // any crypto.Signer: KMS, HSM
err = service.Ed25519().Verify(publicKey, message, signature)  // cipher.ErrInvalidSignature

passwords, err := service.PasswordHasher(cipher.PasswordOptions{}) // zero fields: RFC 9106 defaults
encoded, _ := passwords.Hash(ctx, password)    // $argon2id$v=19$m=65536,t=3,p=4$…
err = passwords.Verify(ctx, password, encoded) // also accepts bcrypt hashes; waits for a slot
```

| Concern | `Service` accessors |
| --- | --- |
| Encryption | `AES256GCM` (v1, 32-byte key), `AES128GCM` (v2, 16), `ChaCha20Poly1305` (v3, 32), `XChaCha20Poly1305` (v4, 32): `Encrypt`, `Decrypt`, `KeySize`, `Keyring` |
| Key rotation | an algorithm's `Keyring(options)`: `Encrypt`, `Decrypt`, `NeedsRotation` |
| Hashing and HMAC | `SHA256`, `SHA384`, `SHA512`, `SHA512_256`, `SHA3_256`, `SHA3_512`, `BLAKE2b_256`, `BLAKE2b_512`: `Digest`, `DigestReader`, `New`, `Size`, `HMAC`, `VerifyHMAC`, `NewHMAC` |
| Signatures | `Ed25519`, `ECDSAP256SHA256`, `ECDSAP384SHA384`, `RSAPSSSHA256`, `RSAPKCS1v15SHA256`: `Sign`, `Verify`, `ParsePrivateKey`, `ParsePublicKey` |
| Passwords | `PasswordHasher(options)`: `Hash`, `Verify`, `NeedsRehash`; argon2id (writes and reads), bcrypt (reads) |

Notes:

- A ciphertext starts with a version byte that names its algorithm. Versions
  are permanent. The algorithms' own `Encrypt` writes the unkeyed format
  (`version | nonce | payload`), unchanged since v1; a `Keyring` writes the
  keyed format (see below), whose version byte has the high bit set (`0x81` to
  `0x84`). `Decrypt` accepts only its own algorithm's version. Random 96-bit nonces limit AES-GCM and
  ChaCha20-Poly1305 to about 2^32 messages per key: prefer
  `XChaCha20Poly1305` for high volume.
- ECDSA signatures are ASN.1 DER. RSA keys under 2048 bits, and keys with
  missing fields, are rejected with `ErrInvalidKey`. `ParsePrivateKey` and `ParsePublicKey` read PKCS#8 and PKIX
  keys, PEM or DER. A key of the wrong type for the algorithm is rejected on
  every call.
- `PasswordHasher.Verify` reads cost parameters from stored strings, so it
  rejects any argon2id hash above `MaxTime`, `MaxMemory`, `MaxThreads`,
  `MaxSaltLength` or `MaxKeyLength` (default: the configured value), and any
  bcrypt hash above `MaxBcryptCost` (default 12). Get the hasher from
  `service.PasswordHasher`; a zero `PasswordHasher` returns
  `ErrInvalidPasswordOptions`. Call `NeedsRehash` after a successful `Verify` to upgrade
  bcrypt and weaker hashes.
- Each argon2id derivation holds `Memory` KiB (64 MiB by default) until it
  ends, so a `PasswordHasher` runs at most `MaxConcurrent` derivations at once
  (default `runtime.GOMAXPROCS(0)`, since they are CPU bound) and bounds peak
  memory to about `MaxConcurrent × MaxMemory`. `Hash` and `Verify` wait for a
  slot; when the context ends first they return an error wrapping
  `ErrPasswordHasherBusy` and the context's cause, which a login handler can
  map to "try again later".
- Intentionally unsupported: RSA keys under 2048 bits (a fixed security
  floor), MD5, SHA-1, secp256k1 (pass your own
  `crypto.Signer`), key derivation from a keyring's keys, and HKDF or PBKDF2
  wrappers (use `crypto/hkdf` and `crypto/pbkdf2`).

## Key rotation

A `Keyring` encrypts under one primary key and decrypts under any key it
holds. A keyed ciphertext is:

```text
version | 0x80 (1 byte) | key ID (4 bytes, big endian) | nonce | payload
```

The five header bytes are authenticated as associated data, before the
caller's own, so a key ID cannot be swapped and the header cannot be stripped
to pass the ciphertext off as unkeyed. Key IDs are non-zero `uint32`s chosen by
the caller; never reuse an ID for a different key. An unknown ID returns
`ErrUnknownKey`; invalid options return `ErrInvalidKeyringOptions`.

To rotate:

1. **Adopt.** Build the keyring with the current key under an ID, as
   `Primary`, and as `Unkeyed` so ciphertexts written before by the
   algorithm's own `Encrypt` keep opening.
2. **Add the new key.** Deploy every reader with the new key in `Keys`, still
   with the old `Primary`, so no instance meets an ID it does not hold.
3. **Switch.** Deploy with `Primary` set to the new key's ID. New ciphertexts
   carry it; old ones still open under their own ID.
4. **Re-encrypt.** For each stored ciphertext where `NeedsRotation` reports
   true, `Decrypt` and `Encrypt` it again.
5. **Retire.** When nothing needs rotation, remove the old key and clear
   `Unkeyed`.

## Layout

```text
cipher/
├── cipher.aead.go        # AES256GCM, AES128GCM, ChaCha20Poly1305, XChaCha20Poly1305
├── cipher.context.go     # cipherContext
├── cipher.errors.go      # every sentinel error
├── cipher.hash.go        # the hash types and their Digest methods
├── cipher.hmac.go        # HMAC, VerifyHMAC, NewHMAC of every hash type
├── cipher.key.go         # ParsePrivateKey, ParsePublicKey of every signature type
├── cipher.keyring.go     # KeyringOptions, Keyring and its keyed wire format
├── cipher.module.go      # Register, ServiceToken, ResolveService
├── cipher.password.go    # PasswordOptions, PasswordHasher, Service.PasswordHasher
├── cipher.service.go     # Service and its algorithm accessors, NewService
└── cipher.signature.go   # the signature types and their Sign, Verify methods
```
