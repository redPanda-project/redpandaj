package im.redpanda.crypto;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.HexFormat;
import org.junit.jupiter.api.Test;

/** {@link AlgId}, {@link SuiteId}, {@link Layer} and the key handles. */
class CryptoValueTypesTest {

  @Test
  void algId_isWrittenAsBigEndianU16WhateverTheBufferOrder() {
    for (ByteOrder order : new ByteOrder[] {ByteOrder.BIG_ENDIAN, ByteOrder.LITTLE_ENDIAN}) {
      ByteBuffer buffer = ByteBuffer.allocate(AlgId.ENCODED_LENGTH).order(order);

      AlgId.of(0x0181).writeTo(buffer);

      assertThat(buffer.array()).containsExactly(0x01, 0x81);
      buffer.flip();
      assertThat(AlgId.readFrom(buffer)).isEqualTo(AlgId.of(0x0181));
      assertThat(buffer.hasRemaining()).isFalse();
    }
  }

  @Test
  void algId_coversTheWholeU16RangeAndNothingElse() {
    for (int value : new int[] {0x0000, 0x0001, 0x7FFF, 0x8000, 0xFFFF}) {
      ByteBuffer buffer = ByteBuffer.allocate(2);
      AlgId.of(value).writeTo(buffer);
      buffer.flip();
      assertThat(AlgId.readFrom(buffer)).isEqualTo(AlgId.of(value));
    }
    assertThatThrownBy(() -> AlgId.of(-1)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> AlgId.of(0x10000)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> AlgId.readFrom(ByteBuffer.allocate(1)))
        .isInstanceOf(BufferUnderflowException.class);
  }

  @Test
  void algId_isAValueShownAsHex() {
    assertThat(AlgId.of(0x0201)).isEqualTo(AlgId.of(0x0201)).hasSameHashCodeAs(AlgId.of(0x0201));
    assertThat(AlgId.of(0x0201)).isNotEqualTo(AlgId.of(0x0301));
    assertThat(AlgId.of(0x0201)).isNotEqualTo(SuiteId.of(0x0201));
    assertThat(AlgId.of(0x0201)).hasToString("0x0201");
    assertThat(AlgId.of(0xFFFE)).hasToString("0xFFFE");
  }

  /** The hash code is not the id in disguise: {@code switch (id.hashCode())} names no id. */
  @Test
  void idHashCodesAreMixedAndStillConsistentWithEquals() {
    for (int value : new int[] {0x0101, 0x0181, 0x0201, 0x0301, 0x0401, 0xFF01}) {
      assertThat(AlgId.of(value).hashCode()).isNotEqualTo(value);
      assertThat(SuiteId.of(value).hashCode()).isNotEqualTo(value);
      assertThat(AlgId.of(value)).hasSameHashCodeAs(AlgId.of(value));
      assertThat(SuiteId.of(value)).hasSameHashCodeAs(SuiteId.of(value));
    }
    assertThat(AlgId.of(0x0181).hashCode()).isNotEqualTo(AlgId.of(0x0201).hashCode());
  }

  @Test
  void suiteId_isWrittenAsBigEndianU16WhateverTheBufferOrder() {
    for (ByteOrder order : new ByteOrder[] {ByteOrder.BIG_ENDIAN, ByteOrder.LITTLE_ENDIAN}) {
      ByteBuffer buffer = ByteBuffer.allocate(SuiteId.ENCODED_LENGTH).order(order);

      SuiteId.of(0x0211).writeTo(buffer);

      assertThat(buffer.array()).containsExactly(0x02, 0x11);
      buffer.flip();
      assertThat(SuiteId.readFrom(buffer)).isEqualTo(SuiteId.of(0x0211));
    }
    assertThatThrownBy(() -> SuiteId.of(-1)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> SuiteId.of(0x10000)).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void suiteId_highByteIsTheLayer() {
    assertThat(SuiteId.of(0x0101).layer()).contains(Layer.LINK);
    assertThat(SuiteId.of(0x0121).layer()).contains(Layer.LINK);
    assertThat(SuiteId.of(0x0201).layer()).contains(Layer.ONION);
    assertThat(SuiteId.of(0x0301).layer()).contains(Layer.E2E);
    assertThat(SuiteId.of(0x0001).layer()).isEmpty();
    assertThat(SuiteId.of(0x0401).layer()).isEmpty();
    assertThat(SuiteId.of(0xFF01).layer()).isEmpty();
  }

  @Test
  void suiteId_knowsTheTestOnlyRange() {
    assertThat(SuiteId.of(0xFF00).isTestOnly()).isTrue();
    assertThat(SuiteId.of(0xFF01).isTestOnly()).isTrue();
    assertThat(SuiteId.of(0xFFFF).isTestOnly()).isTrue();
    assertThat(SuiteId.of(0xFEFF).isTestOnly()).isFalse();
    assertThat(SuiteId.of(0x0101).isTestOnly()).isFalse();
  }

  @Test
  void suiteId_isAValueShownAsHex() {
    assertThat(SuiteId.of(0x0101))
        .isEqualTo(SuiteId.of(0x0101))
        .hasSameHashCodeAs(SuiteId.of(0x0101));
    assertThat(SuiteId.of(0x0101)).isNotEqualTo(SuiteId.of(0x0102));
    assertThat(SuiteId.of(0x0101)).hasToString("0x0101");
  }

  @Test
  void publicKey_copiesItsBytesInAndOut() {
    byte[] bytes = {1, 2, 3};
    PublicKey key = new PublicKey(AlgId.of(0xFFFE), bytes);

    bytes[0] = 9;
    key.bytes()[1] = 9;

    assertThat(key.bytes()).containsExactly(1, 2, 3);
    assertThat(key.length()).isEqualTo(3);
    assertThat(key.algId()).isEqualTo(AlgId.of(0xFFFE));
  }

  @Test
  void publicKey_equalsMeansSameAlgorithmAndSameBytes() {
    PublicKey key = new PublicKey(AlgId.of(0xFFFE), new byte[] {1, 2, 3});

    assertThat(key)
        .isEqualTo(new PublicKey(AlgId.of(0xFFFE), new byte[] {1, 2, 3}))
        .hasSameHashCodeAs(new PublicKey(AlgId.of(0xFFFE), new byte[] {1, 2, 3}));
    assertThat(key).isNotEqualTo(new PublicKey(AlgId.of(0xFFFD), new byte[] {1, 2, 3}));
    assertThat(key).isNotEqualTo(new PublicKey(AlgId.of(0xFFFE), new byte[] {1, 2, 4}));
    assertThat(key).hasToString("PublicKey[0xFFFE, 010203]");
  }

  @Test
  void privateKey_copiesItsBytesInAndOut() {
    byte[] bytes = {1, 2, 3};
    PrivateKey key = new PrivateKey(AlgId.of(0xFFFE), bytes);

    bytes[0] = 9;
    key.bytes()[1] = 9;

    assertThat(key.bytes()).containsExactly(1, 2, 3);
    assertThat(key.length()).isEqualTo(3);
    assertThat(key.algId()).isEqualTo(AlgId.of(0xFFFE));
  }

  @Test
  void privateKey_equalsMeansSameAlgorithmAndSameBytes() {
    PrivateKey key = new PrivateKey(AlgId.of(0xFFFE), new byte[] {1, 2, 3});

    assertThat(key)
        .isEqualTo(new PrivateKey(AlgId.of(0xFFFE), new byte[] {1, 2, 3}))
        .hasSameHashCodeAs(new PrivateKey(AlgId.of(0xFFFE), new byte[] {1, 2, 3}));
    assertThat(key).isNotEqualTo(new PrivateKey(AlgId.of(0xFFFD), new byte[] {1, 2, 3}));
    assertThat(key).isNotEqualTo(new PrivateKey(AlgId.of(0xFFFE), new byte[] {1, 2, 4}));
    assertThat(key).isNotEqualTo(new PrivateKey(AlgId.of(0xFFFE), new byte[] {1, 2}));
    assertThat(key).isNotEqualTo(new PublicKey(AlgId.of(0xFFFE), new byte[] {1, 2, 3}));
  }

  @Test
  void privateKey_toStringNeverShowsKeyMaterial() {
    byte[] secret = HexFormat.of().parseHex("a1b2c3d4e5f60718293a4b5c6d7e8f90");
    PrivateKey key = new PrivateKey(AlgId.of(0x0201), secret);
    KeyPair pair = new KeyPair(key, new PublicKey(AlgId.of(0x0201), new byte[] {7}));

    for (String shown : new String[] {key.toString(), pair.toString(), String.valueOf(key)}) {
      assertThat(shown.toLowerCase()).doesNotContain("a1b2").doesNotContain("8f90");
      assertThat(shown).doesNotContain("-95"); // Arrays.toString of the first byte
    }
    assertThat(key).hasToString("PrivateKey[0x0201, 16 bytes]");
  }

  @Test
  void keyPair_requiresBothHalvesOfTheSameAlgorithm() {
    PrivateKey privateKey = new PrivateKey(AlgId.of(0xFFFE), new byte[] {1});
    PublicKey publicKey = new PublicKey(AlgId.of(0xFFFE), new byte[] {2});

    assertThat(new KeyPair(privateKey, publicKey).algId()).isEqualTo(AlgId.of(0xFFFE));
    assertThatThrownBy(() -> new KeyPair(privateKey, new PublicKey(AlgId.of(0xFFFD), new byte[1])))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new KeyPair(null, publicKey)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> new KeyPair(privateKey, null))
        .isInstanceOf(NullPointerException.class);
  }

  @Test
  void encapsulation_copiesItsBytesAndHidesTheSecret() {
    byte[] ciphertext = {1, 2};
    byte[] secret = {(byte) 0xAB, (byte) 0xCD};
    Encapsulation encapsulation = new Encapsulation(ciphertext, secret);

    ciphertext[0] = 9;
    secret[0] = 9;
    encapsulation.sharedSecret()[1] = 9;

    assertThat(encapsulation.ciphertext()).containsExactly(1, 2);
    assertThat(encapsulation.sharedSecret()).containsExactly(0xAB, 0xCD);
    assertThat(encapsulation.toString().toLowerCase()).doesNotContain("ab").doesNotContain("cd");
  }
}
