---
name: react-cipher
description: Encrypt, hash, sign and hash passwords with github.com/0x626f/react/cipher. Use when a react service stores secrets or personal data encrypted, rotates encryption keys, computes digests or HMACs (webhook signatures, integrity tags), signs or verifies messages and tokens, or stores and checks user passwords. Triggers: encrypt, decrypt, encryption at rest, AES-GCM, ChaCha20-Poly1305, XChaCha20, key rotation, keyring, hash, digest, SHA-256, SHA-3, BLAKE2b, HMAC, webhook signature, signature, sign, verify, Ed25519, ECDSA, RSA-PSS, password, password hashing, argon2id, bcrypt, rehash. Read react-usage first. Not for TLS settings of infrastructure connections (their config skills).
---

# Cryptography with `cipher`

For a project that depends on react. Read [react-usage](../react-usage/SKILL.md)
first. The reference is `cipher/README.md` in react (wire formats, key
rotation steps, limits).

## 1. Compose

```go
ordersModule := gioc.NewModule("OrdersModule").Import(cipher.Register()).Provide(…)
service := cipher.ResolveService(values) // in a constructor that injects cipher.ServiceToken
```

- `cipher.Register()` takes no options and builds a **non-global** module:
  `Import` it into the module whose constructors inject `cipher.ServiceToken`.
- The service is stateless: it holds no key and no algorithm. Each accessor
  returns a stateless algorithm, and **the key is an argument of every
  call**, so one service serves concurrent requests with different keys.
- Two values hold settings and are built once and shared: a `Keyring` and a
  `PasswordHasher`. Build them in the constructor, not per request.

## 2. Choose the primitive

| Need | Use |
| --- | --- |
| Encrypt data at rest | `service.XChaCha20Poly1305()` (high volume; random nonces safe) or `AES256GCM()`: `Encrypt(ctx, key, plaintext, associatedData...)`, `Decrypt(…)` |
| Rotate encryption keys | `algorithm.Keyring(cipher.KeyringOptions{Keys, Primary, Unkeyed})`: `Encrypt`, `Decrypt`, `NeedsRotation` |
| Integrity of a message with a shared secret (webhooks) | `service.SHA256().HMAC(secret, body)`, `VerifyHMAC` (constant time) |
| A content digest | `service.SHA256().Digest(data)`, `SHA3_256`, `BLAKE2b_256`, `DigestReader` for streams |
| Prove origin with a key pair | `service.Ed25519()` (default), `ECDSAP256SHA256`, `RSAPSSSHA256`: `Sign(signer, message)`, `Verify(publicKey, message, signature)` |
| Store user passwords | `service.PasswordHasher(cipher.PasswordOptions{})`: `Hash`, `Verify`, `NeedsRehash` |

- Bind ciphertext to its owner with associated data (the record ID), so a
  ciphertext copied to another row fails to decrypt.
- `Decrypt` only opens its own algorithm's ciphertexts; plan rotation with a
  `Keyring` from the start (adopt, add, switch, re-encrypt, retire: see the
  README).
- `Sign` takes any `crypto.Signer`: pass a KMS- or HSM-backed signer to keep
  the private key out of the process. Parse keys with `ParsePrivateKey` /
  `ParsePublicKey` (PKCS#8, PKIX; PEM or DER).
- Passwords: zero `PasswordOptions` take the RFC 9106 argon2id defaults;
  `Verify` also reads bcrypt; call `NeedsRehash` after a successful `Verify`
  and store the new hash. `Hash` and `Verify` wait for one of
  `MaxConcurrent` slots: map `ErrPasswordHasherBusy` to "try again later".
- Not provided: MD5, SHA-1, secp256k1, RSA under 2048 bits, key derivation
  wrappers (use `crypto/hkdf`, `crypto/pbkdf2`).

## 3. Keys and errors

- Keys come from a secret source (a secret manager, the platform's
  environment), never from config files, fixtures, logs or errors. Keys are
  32 bytes (16 for AES-128).
- Test failures with `errors.Is`: `ErrInvalidKeySize`, `ErrInvalidKey`,
  `ErrInvalidCiphertext`, `ErrDecryption`, `ErrInvalidTag`,
  `ErrInvalidSignature`, `ErrUnknownKey`, `ErrPasswordMismatch`,
  `ErrPasswordHasherBusy`. Associated data is at most one value
  (`ErrAssociatedData`).
- A failed decryption or verification is a client or data error, never a
  reason to log the input.

## 4. Checklist

- [ ] `cipher.Register()` is imported where `cipher.ServiceToken` is injected.
- [ ] Keyrings and password hashers are built once and shared.
- [ ] Encryption uses associated data and a keyring when keys will rotate.
- [ ] Keys come from a secret source and never appear in logs or fixtures.
- [ ] Passwords use `PasswordHasher` with `NeedsRehash` on login.
- [ ] Errors are checked with `errors.Is`.
