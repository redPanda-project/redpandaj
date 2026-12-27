Title: Exception Handling Adjustments in Crypto

Summary
- Purpose: Align caught exceptions with actual behavior after the MS03 crypto migration.

Behavior
- Removed ShortBufferException from catch lists where buffer-based update/doFinal is not used.
- The AEAD port (`im.redpanda.crypto.Aead` seal/open, MS-CA phase 1; formerly CryptoUtils
  encryptGcm/decryptGcm) propagates GeneralSecurityException; a failed GCM authentication
  surfaces as AeadAuthenticationException (the adapter wraps the JCA's AEADBadTagException).
- GarlicMessage v2 catches AeadAuthenticationException during parseContent and drops the packet.
- GcmFramedStreams maps authentication/framing failures to PeerProtocolException, which
  disconnects the peer.

Verification
- Unit tests verify that tampered garlic payloads and TCP frames fail with the documented
  exceptions and that no plaintext is produced.
