package im.redpanda;

import im.redpanda.crypto.Aead;
import im.redpanda.crypto.AeadAuthenticationException;
import im.redpanda.crypto.AlgId;
import java.security.GeneralSecurityException;
import java.util.Optional;

/**
 * Provider for {@code AppCryptoStartCheckTest}: the BouncyCastle provider, except that the AEAD
 * lets an input through whose tag does not verify (it answers with a plaintext of the right length
 * instead of refusing). Every positive vector passes; only the negative one notices. Public with a
 * public constructor because {@link java.util.ServiceLoader} instantiates it.
 */
public final class ForgedTagAeadProviderFixture extends BcDelegatingProviderFixture {

  @Override
  public Optional<Aead> aead(AlgId algId) {
    return super.aead(algId).map(ForgedTagAeadProviderFixture::ignoringTheTag);
  }

  private static Aead ignoringTheTag(Aead aead) {
    return new Aead() {
      @Override
      public AlgId algId() {
        return aead.algId();
      }

      @Override
      public int keyLength() {
        return aead.keyLength();
      }

      @Override
      public int nonceLength() {
        return aead.nonceLength();
      }

      @Override
      public int tagLength() {
        return aead.tagLength();
      }

      @Override
      public byte[] seal(byte[] key, byte[] nonce, byte[] plaintext, byte[] aad)
          throws GeneralSecurityException {
        return aead.seal(key, nonce, plaintext, aad);
      }

      @Override
      public byte[] open(byte[] key, byte[] nonce, byte[] ciphertextAndTag, byte[] aad)
          throws GeneralSecurityException {
        try {
          return aead.open(key, nonce, ciphertextAndTag, aad);
        } catch (AeadAuthenticationException e) {
          return new byte[ciphertextAndTag.length - aead.tagLength()];
        }
      }
    };
  }
}
