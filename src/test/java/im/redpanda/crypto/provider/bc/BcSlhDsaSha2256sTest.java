package im.redpanda.crypto.provider.bc;

import static im.redpanda.crypto.provider.bc.AcvpVectors.hex;
import static im.redpanda.crypto.provider.bc.AcvpVectors.tcId;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.gson.JsonObject;
import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.SignatureContract;
import im.redpanda.crypto.Signer;
import im.redpanda.crypto.Verifier;
import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.stream.IntStream;
import org.bouncycastle.crypto.CipherParameters;
import org.bouncycastle.crypto.params.ParametersWithContext;
import org.bouncycastle.crypto.params.ParametersWithRandom;
import org.bouncycastle.pqc.crypto.slhdsa.SLHDSAParameters;
import org.bouncycastle.pqc.crypto.slhdsa.SLHDSAPrivateKeyParameters;
import org.bouncycastle.pqc.crypto.slhdsa.SLHDSAPublicKeyParameters;
import org.bouncycastle.pqc.crypto.slhdsa.SLHDSASigner;
import org.junit.jupiter.api.Test;

/**
 * {@link BcSlhDsaSha2256s}: the {@link SignatureContract} and the NIST ACVP vectors of FIPS 205
 * (SLH-DSA-SHA2-256s only; sigGen/sigVer only the pure, external-interface groups and a few cases
 * each, the signatures are 29792 bytes; {@code vectors/acvp/README.md}).
 *
 * <p>The adapter's private key is {@code SK.seed ‖ SK.prf ‖ PK.seed}, the first 96 of the 128 bytes
 * of the ACVP {@code sk}, so sigGen runs through the adapter wherever the context is empty (the
 * adapter signs with an empty context only); cases with a context run through BouncyCastle directly
 * (counted below).
 *
 * <p>The contract signs about 85 times; with this parameter set that dominates the runtime of the
 * class.
 */
class BcSlhDsaSha2256sTest extends SignatureContract {

  private static final SLHDSAParameters SHA2_256S = SLHDSAParameters.sha2_256s;
  private static final String PARAMETER_SET = "SLH-DSA-SHA2-256s";
  private static final String KEY_GEN = "SLH-DSA-keyGen-FIPS205-SHA2-256s.json";
  private static final String SIG_GEN = "SLH-DSA-sigGen-FIPS205-SHA2-256s.json";
  private static final String SIG_VER = "SLH-DSA-sigVer-FIPS205-SHA2-256s.json";
  private static final byte[] MESSAGE = "slh-dsa message".getBytes(StandardCharsets.UTF_8);

  private final BcSlhDsaSha2256s slhDsa = new BcSlhDsaSha2256s();

  @Override
  protected Signer signer() {
    return slhDsa;
  }

  @Override
  protected Verifier verifier() {
    return slhDsa;
  }

  /**
   * A sample instead of all 29792 bytes (one verification each would take minutes): every byte of
   * {@code R} and the start of {@code SIG_FORS} (first 96), the last 64 bytes (end of the top XMSS
   * authentication path), and every 101st byte in between, which hits every FORS tree and every
   * hypertree layer.
   */
  @Override
  protected int[] tamperedSignatureBytes(int signatureLength) {
    return IntStream.range(0, signatureLength)
        .filter(i -> i < 96 || i >= signatureLength - 64 || i % 101 == 0)
        .toArray();
  }

  /** One signature takes seconds under the coverage agent: 8 parallel round trips, not 64. */
  @Override
  protected int concurrentRoundTrips() {
    return 8;
  }

  @Test
  void declaresTheRegistryRowOfSlhDsaSha2256s() {
    // SPEC-crypto-agility §2.2: 0x0210, public key 64 bytes, signature 29792 bytes; the private
    // key is the 96-byte seed SK.seed || SK.prf || PK.seed (§8.1).
    assertThat(slhDsa.algId()).isEqualTo(AlgId.of(0x0210));
    assertThat(slhDsa.publicKeyLength()).isEqualTo(64);
    assertThat(slhDsa.privateKeyLength()).isEqualTo(96);
    assertThat(slhDsa.seedLength()).isEqualTo(96);
    assertThat(slhDsa.signatureLength()).isEqualTo(29792);
  }

  // ---------------------------------------------------------------- ACVP keyGen

  /** tgId 9, all 10 cases through the adapter. */
  @Test
  void acvpKeyGen_derivesTheExpectedPublicKeyFromTheSeed() throws Exception {
    List<JsonObject> tests = AcvpVectors.group(KEY_GEN, PARAMETER_SET, 9, Map.of());
    assertThat(tests).hasSize(10);
    int run = 0;
    for (JsonObject test : tests) {
      String id = "tcId " + tcId(test);
      byte[] seed = concat(hex(test, "skSeed"), hex(test, "skPrf"), hex(test, "pkSeed"));
      byte[] pk = hex(test, "pk");

      KeyPair keys = slhDsa.deriveKeyPair(seed, NO_LABEL);

      assertThat(keys.publicKey().bytes()).as(id).isEqualTo(pk);
      assertThat(keys.privateKey().bytes())
          .as(id + ": the private key is the seed")
          .isEqualTo(seed);
      assertThat(slhDsa.keyPairFromPrivate(seed)).as(id).isEqualTo(keys);
      // FIPS 205 sk = SK.seed || SK.prf || PK.seed || PK.root: the seed plus the second half of pk.
      assertThat(concat(seed, Arrays.copyOfRange(pk, 32, 64))).as(id).isEqualTo(hex(test, "sk"));
      run++;
    }
    assertThat(run).isEqualTo(10);
  }

  @Test
  void generateKeyPairDrawsTheSeedInOne96ByteDraw() {
    JsonObject test = AcvpVectors.group(KEY_GEN, PARAMETER_SET, 9, Map.of()).get(0);
    byte[] seed = concat(hex(test, "skSeed"), hex(test, "skPrf"), hex(test, "pkSeed"));
    FixedDraws random = new FixedDraws(seed);

    KeyPair keys = new BcSlhDsaSha2256s(random).generateKeyPair();

    assertThat(random.exhausted()).isTrue();
    assertThat(keys.publicKey().bytes()).isEqualTo(hex(test, "pk"));
    assertThat(keys.privateKey().bytes()).isEqualTo(seed);
  }

  // ---------------------------------------------------------------- ACVP sigGen

  /**
   * tgId 23, deterministic ({@code opt_rand = PK.seed}), 2 of 7 cases kept: tcId 196 (empty
   * context) through the adapter with {@code PK.seed} as the drawn {@code opt_rand}, tcId 195
   * (context) through BouncyCastle without a random source.
   */
  @Test
  void acvpSigGenDeterministic() throws Exception {
    assertSigGenGroup(23, true);
  }

  /**
   * tgId 59, randomized with the given {@code additionalRandomness}, 2 of 7 cases kept: tcId 510
   * (empty context) through the adapter, tcId 513 (context) through BouncyCastle.
   */
  @Test
  void acvpSigGenRandomized() throws Exception {
    assertSigGenGroup(59, false);
  }

  private void assertSigGenGroup(int tgId, boolean deterministic) throws Exception {
    List<JsonObject> tests =
        AcvpVectors.group(
            SIG_GEN,
            PARAMETER_SET,
            tgId,
            Map.of(
                "signatureInterface",
                "external",
                "preHash",
                "pure",
                "deterministic",
                deterministic));
    assertThat(tests).hasSize(2);
    int adapter = 0;
    int bouncyCastle = 0;
    for (JsonObject test : tests) {
      String id = "tgId " + tgId + " tcId " + tcId(test);
      byte[] sk = hex(test, "sk");
      byte[] message = hex(test, "message");
      byte[] context = hex(test, "context");
      byte[] signature = hex(test, "signature");
      byte[] optRand =
          deterministic ? Arrays.copyOfRange(sk, 64, 96) : hex(test, "additionalRandomness");
      if (deterministic) {
        assertThat(test.has("additionalRandomness")).as(id).isFalse();
      }
      if (context.length == 0) {
        FixedDraws random = new FixedDraws(optRand);
        BcSlhDsaSha2256s seeded = new BcSlhDsaSha2256s(random);
        PrivateKey key = new PrivateKey(BcSlhDsaSha2256s.ALG_ID, Arrays.copyOf(sk, 96));

        assertThat(seeded.sign(key, message)).as(id).isEqualTo(signature);
        assertThat(random.exhausted()).as(id + ": opt_rand drawn in one 32-byte draw").isTrue();
        assertThat(slhDsa.verify(slhDsa.publicKey(hex(test, "pk")), message, signature))
            .as(id)
            .isTrue();
        adapter++;
      } else {
        assertThat(bcSign(sk, context, deterministic ? null : optRand, message))
            .as(id)
            .isEqualTo(signature);
        bouncyCastle++;
      }
    }
    assertThat(adapter).isEqualTo(1);
    assertThat(bouncyCastle).isEqualTo(1);
  }

  // ---------------------------------------------------------------- ACVP sigVer

  /**
   * tgId 23, 4 of 14 cases kept: tcId 316 (empty context, modified R, false) through the adapter;
   * tcId 309 (valid), 310 (modified message) and 311 (signature too small) with a context through
   * BouncyCastle. The too-small signature is also rejected by the adapter (length check).
   */
  @Test
  void acvpSigVer() throws Exception {
    List<JsonObject> tests =
        AcvpVectors.group(
            SIG_VER,
            PARAMETER_SET,
            23,
            Map.of("signatureInterface", "external", "preHash", "pure"));
    assertThat(tests).hasSize(4);
    int adapter = 0;
    int bouncyCastle = 0;
    int valid = 0;
    int invalid = 0;
    for (JsonObject test : tests) {
      String id = "tcId " + tcId(test) + " (" + test.get("reason").getAsString() + ")";
      boolean expected = test.get("testPassed").getAsBoolean();
      byte[] pk = hex(test, "pk");
      byte[] message = hex(test, "message");
      byte[] context = hex(test, "context");
      byte[] signature = hex(test, "signature");
      if (context.length == 0) {
        assertThat(slhDsa.verify(slhDsa.publicKey(pk), message, signature))
            .as(id)
            .isEqualTo(expected);
        adapter++;
      } else {
        assertThat(bcVerify(pk, context, message, signature)).as(id).isEqualTo(expected);
        bouncyCastle++;
      }
      if (signature.length != 29792) {
        assertThat(expected).as(id).isFalse();
        assertThat(slhDsa.verify(slhDsa.publicKey(pk), message, signature)).as(id).isFalse();
      }
      if (expected) {
        valid++;
      } else {
        invalid++;
      }
    }
    assertThat(adapter).isEqualTo(1);
    assertThat(bouncyCastle).isEqualTo(3);
    assertThat(valid).isEqualTo(1);
    assertThat(invalid).isEqualTo(3);
  }

  // ---------------------------------------------------------------- adapter signing

  @Test
  void signingIsRandomized_differentOptRandGivesDifferentSignaturesThatBothVerify()
      throws Exception {
    KeyPair keys = slhDsa.deriveKeyPair(filled(96, 7), NO_LABEL);
    byte[] pkSeed = Arrays.copyOf(keys.publicKey().bytes(), 32);

    // BouncyCastle's own signature without a random source, for the comparison below
    byte[] bcKey =
        concat(keys.privateKey().bytes(), Arrays.copyOfRange(keys.publicKey().bytes(), 32, 64));

    // four independent signatures of seconds each: side by side
    CompletableFuture<byte[]> firstSigning = signing(keys, filled(32, 1));
    CompletableFuture<byte[]> secondSigning = signing(keys, filled(32, 2));
    CompletableFuture<byte[]> deterministicSigning = signing(keys, pkSeed);
    byte[] bcDeterministic = bcSign(bcKey, new byte[0], null, MESSAGE);
    byte[] first = firstSigning.join();
    byte[] second = secondSigning.join();
    byte[] deterministic = deterministicSigning.join();

    assertThat(first).isNotEqualTo(second);
    assertThat(slhDsa.verify(keys.publicKey(), MESSAGE, first)).isTrue();
    assertThat(slhDsa.verify(keys.publicKey(), MESSAGE, second)).isTrue();
    // opt_rand = PK.seed is the FIPS 205 deterministic variant, which BouncyCastle uses without
    // a random source.
    assertThat(deterministic).isEqualTo(bcDeterministic);
  }

  private static CompletableFuture<byte[]> signing(KeyPair keys, byte[] optRand) {
    return CompletableFuture.supplyAsync(
        () -> {
          try {
            return new BcSlhDsaSha2256s(new FixedDraws(optRand)).sign(keys.privateKey(), MESSAGE);
          } catch (InvalidKeyException e) {
            throw new IllegalStateException(e);
          }
        });
  }

  @Test
  void everySignatureDrawsExactly32Bytes() throws Exception {
    RecordingRandom random = new RecordingRandom();
    BcSlhDsaSha2256s recorded = new BcSlhDsaSha2256s(random);
    KeyPair keys = recorded.deriveKeyPair(filled(96, 9), NO_LABEL);
    assertThat(random.draws()).isEmpty();

    byte[] signature = recorded.sign(keys.privateKey(), MESSAGE);

    assertThat(random.draws()).containsExactly(32);
    assertThat(recorded.verify(keys.publicKey(), MESSAGE, signature)).isTrue();
    assertThat(random.draws()).containsExactly(32);
  }

  // ---------------------------------------------------------------- keys and hostile input

  /** BouncyCastle's own 128-byte encoding (with PK.root) is no private key of the adapter. */
  @Test
  void bouncyCastlesEncodingIsNoPrivateKeyOfTheAdapter() throws Exception {
    KeyPair keys = slhDsa.deriveKeyPair(filled(96, 3), NO_LABEL);
    byte[] bcEncoding =
        concat(keys.privateKey().bytes(), Arrays.copyOfRange(keys.publicKey().bytes(), 32, 64));

    assertThatThrownBy(() -> slhDsa.keyPairFromPrivate(bcEncoding))
        .isInstanceOf(InvalidKeyException.class);
    assertThatThrownBy(
            () -> slhDsa.sign(new PrivateKey(BcSlhDsaSha2256s.ALG_ID, bcEncoding), MESSAGE))
        .isInstanceOf(InvalidKeyException.class);
    assertThatThrownBy(() -> slhDsa.deriveKeyPair(filled(96, 3), new byte[] {1}))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void verifyIsFalseForHostileInputOfTheRightLength() throws Exception {
    KeyPair keys = sharedKeys();
    byte[] signature = sharedSignature(MESSAGE);
    PublicKey garbageKey = slhDsa.publicKey(filled(64, 0xff));

    assertThat(slhDsa.verify(keys.publicKey(), MESSAGE, filled(29792, 0))).isFalse();
    assertThat(slhDsa.verify(garbageKey, MESSAGE, signature)).isFalse();
    assertThat(
            slhDsa.verify(new PublicKey(BcSlhDsaSha2256s.ALG_ID, new byte[0]), MESSAGE, signature))
        .isFalse();
    assertThat(slhDsa.verify(keys.publicKey(), MESSAGE, signature)).isTrue();
  }

  // ---------------------------------------------------------------- BouncyCastle directly

  /**
   * Signs with BouncyCastle's 128-byte sk; {@code optRand == null} is the deterministic variant.
   */
  private static byte[] bcSign(byte[] sk, byte[] context, byte[] optRand, byte[] message) {
    CipherParameters key = new SLHDSAPrivateKeyParameters(SHA2_256S, sk);
    FixedDraws random = optRand == null ? null : new FixedDraws(optRand);
    if (random != null) {
      key = new ParametersWithRandom(key, random);
    }
    SLHDSASigner signer = new SLHDSASigner();
    signer.init(true, new ParametersWithContext(key, context));
    byte[] signature = signer.generateSignature(message);
    if (random != null) {
      assertThat(random.exhausted()).isTrue();
    }
    return signature;
  }

  private static boolean bcVerify(byte[] pk, byte[] context, byte[] message, byte[] signature) {
    SLHDSASigner verifier = new SLHDSASigner();
    verifier.init(
        false, new ParametersWithContext(new SLHDSAPublicKeyParameters(SHA2_256S, pk), context));
    return verifier.verifySignature(message, signature);
  }

  private static byte[] concat(byte[]... parts) {
    int length = 0;
    for (byte[] part : parts) {
      length += part.length;
    }
    byte[] out = new byte[length];
    int offset = 0;
    for (byte[] part : parts) {
      System.arraycopy(part, 0, out, offset, part.length);
      offset += part.length;
    }
    return out;
  }
}
