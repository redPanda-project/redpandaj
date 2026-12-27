package im.redpanda.identity;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import im.redpanda.identity.crypt.Utils;
import java.security.Security;
import org.junit.jupiter.api.Test;

class NodeIdTest {

  static {
    Security.addProvider(new org.bouncycastle.jce.provider.BouncyCastleProvider());
  }

  @Test
  void exportWithPrivate() {

    NodeId nodeId = new NodeId();

    byte[] bytes = nodeId.exportWithPrivate();
    assertEquals(NodeId.PRIVATE_KEYLEN, bytes.length);
  }

  @Test
  void importWithPrivate() {

    NodeId nodeId = new NodeId();

    byte[] bytes = nodeId.exportWithPrivate();

    NodeId nodeId1 = NodeId.importWithPrivate(bytes);

    assertNotNull(nodeId1);

    assertEquals(nodeId1, nodeId);
  }

  @Test
  void exportPublic() {

    NodeId nodeId = new NodeId();

    byte[] bytes = nodeId.exportPublic();

    assertEquals(NodeId.PUBLIC_KEYLEN, bytes.length);
  }

  @Test
  void importPublic() {

    NodeId nodeId = new NodeId();

    byte[] bytes = nodeId.exportPublic();

    NodeId nodeId1 = NodeId.importPublic(bytes);

    assertEquals(nodeId1, nodeId);
  }

  @Test
  void signatures() {
    for (int i = 0; i < 1; i++) {

      byte[] bytes = "Test Message".getBytes();

      NodeId nodeId = new NodeId();
      byte[] signature = nodeId.sign(bytes);

      System.out.println("messagebytes: " + Utils.bytesToHexString(bytes));
      System.out.println("pubkey: " + Utils.bytesToHexString(nodeId.exportPublic()));
      System.out.println("signature: " + Utils.bytesToHexString(signature));
      System.out.println("");

      assertTrue(nodeId.verify(bytes, signature));
    }
  }

  @Test
  void signatureIsFixed64Bytes() {
    NodeId nodeId = new NodeId();
    byte[] signature = nodeId.sign("MS03".getBytes());
    assertEquals(NodeId.SIGNATURE_LEN, signature.length);
  }

  @Test
  void verifyRejectsWrongKeyAndTamperedData() {
    byte[] bytes = "Test Message".getBytes();
    NodeId nodeId = new NodeId();
    NodeId otherNodeId = new NodeId();
    byte[] signature = nodeId.sign(bytes);

    assertFalse(otherNodeId.verify(bytes, signature));
    assertFalse(nodeId.verify("Test Message!".getBytes(), signature));
    assertFalse(nodeId.verify(bytes, new byte[NodeId.SIGNATURE_LEN]));
    assertFalse(nodeId.verify(bytes, new byte[12]));
  }

  @Test
  void fromSeedIsDeterministicAndSeparatesKeys() {
    byte[] seed = new byte[32];
    seed[0] = 42;

    NodeId first = NodeId.fromSeed(seed);
    NodeId second = NodeId.fromSeed(seed);

    assertTrue(java.util.Arrays.equals(first.exportPublic(), second.exportPublic()));
    assertEquals(first, second);

    // different seed -> different identity
    seed[0] = 43;
    NodeId third = NodeId.fromSeed(seed);
    assertFalse(java.util.Arrays.equals(first.exportPublic(), third.exportPublic()));

    // signing key (seed) and encryption key (SHA-256 of seed) must differ
    byte[] privateExport = first.exportWithPrivate();
    byte[] signingKey = java.util.Arrays.copyOfRange(privateExport, 0, 32);
    byte[] encryptionKey = java.util.Arrays.copyOfRange(privateExport, 64, 96);
    assertFalse(java.util.Arrays.equals(signingKey, encryptionKey));
  }

  @Test
  void kademliaIdIsSha256OfVerifyKey() {
    NodeId nodeId = new NodeId();
    byte[] verifyKey = nodeId.getVerifyKeyBytes();
    KademliaId expected =
        KademliaId.fromFirstBytes(
            im.redpanda.identity.crypt.Sha256Hash.create(verifyKey).getBytes());
    assertEquals(nodeId.getKademliaId(), expected);
  }

  @Test
  void defaultConstructorGrindsHashCashUnlessSkipPropertyIsSet() {
    // Surefire sets the skip property for speed (pom.xml); a real node never sets it. Relies on
    // sequential test execution within a fork (no JUnit parallel config).
    String previous = System.getProperty(NodeId.HASHCASH_SKIP_PROPERTY);
    try {
      System.setProperty(NodeId.HASHCASH_SKIP_PROPERTY, "false");
      for (int i = 0; i < 5; i++) {
        assertTrue(new NodeId().checkValid());
      }

      // with the skip on, ~255/256 ids are invalid; 64 valid in a row is practically impossible
      System.setProperty(NodeId.HASHCASH_SKIP_PROPERTY, "true");
      boolean sawInvalid = false;
      for (int i = 0; i < 64 && !sawInvalid; i++) {
        sawInvalid = !new NodeId().checkValid();
      }
      assertTrue(sawInvalid);
    } finally {
      if (previous == null) {
        System.clearProperty(NodeId.HASHCASH_SKIP_PROPERTY);
      } else {
        System.setProperty(NodeId.HASHCASH_SKIP_PROPERTY, previous);
      }
    }
  }

  @Test
  void checkValidEnforcesLeadingZeroBitsOfDoubleSha256() {
    // generate until we find one valid and one invalid identity (PoW skipped only in ctor loop)
    boolean foundValid = false;
    boolean foundInvalid = false;
    for (int i = 0; i < 10_000 && !(foundValid && foundInvalid); i++) {
      NodeId nodeId = NodeId.generateWithSimpleKey();
      byte[] doubleHash =
          im.redpanda.identity.crypt.Sha256Hash.createDouble(nodeId.getVerifyKeyBytes()).getBytes();
      boolean expected =
          NodeId.countLeadingZeroBits(doubleHash) >= NodeId.POW_MIN_LEADING_ZERO_BITS;
      assertEquals(nodeId.checkValid(), expected);
      foundValid |= expected;
      foundInvalid |= !expected;
    }
    assertTrue(foundValid && foundInvalid);
  }

  /**
   * Known values, independent of the function itself: {@link
   * #checkValidEnforcesLeadingZeroBitsOfDoubleSha256()} computes its expectation with {@code
   * countLeadingZeroBits} and so cannot notice a wrong count.
   */
  @Test
  void countLeadingZeroBitsCountsUpToTheFirstSetBit() {
    assertEquals(0, NodeId.countLeadingZeroBits(new byte[] {}));
    assertEquals(0, NodeId.countLeadingZeroBits(new byte[] {(byte) 0x80}));
    assertEquals(0, NodeId.countLeadingZeroBits(new byte[] {(byte) 0xFF}));
    assertEquals(1, NodeId.countLeadingZeroBits(new byte[] {0x40}));
    assertEquals(7, NodeId.countLeadingZeroBits(new byte[] {0x01}));
    assertEquals(8, NodeId.countLeadingZeroBits(new byte[] {0x00}));
    assertEquals(8, NodeId.countLeadingZeroBits(new byte[] {0x00, (byte) 0x80}));
    assertEquals(16, NodeId.countLeadingZeroBits(new byte[] {0x00, 0x00}));
    assertEquals(11, NodeId.countLeadingZeroBits(new byte[] {0x00, 0x1F, (byte) 0xFF}));
    // counting stops at the first set bit: zero bytes after it do not count
    assertEquals(7, NodeId.countLeadingZeroBits(new byte[] {0x01, 0x00, 0x00}));
    // the threshold of the proof of work, from both sides
    assertEquals(
        NodeId.POW_MIN_LEADING_ZERO_BITS - 1,
        NodeId.countLeadingZeroBits(powHash(NodeId.POW_MIN_LEADING_ZERO_BITS - 1)));
    assertEquals(
        NodeId.POW_MIN_LEADING_ZERO_BITS,
        NodeId.countLeadingZeroBits(powHash(NodeId.POW_MIN_LEADING_ZERO_BITS)));
  }

  /** 32 bytes with exactly {@code zeroBits} leading zero bits, built without the function. */
  private static byte[] powHash(int zeroBits) {
    byte[] hash = new byte[32];
    java.util.Arrays.fill(hash, (byte) 0xFF);
    for (int bit = 0; bit < zeroBits; bit++) {
      hash[bit / 8] &= (byte) ~(0x80 >>> (bit % 8));
    }
    return hash;
  }

  @Test
  void importPublicRejectsLegacyLength() {
    try {
      NodeId.importPublic(new byte[65]);
      fail("expected IllegalArgumentException");
    } catch (IllegalArgumentException expected) {
      // pre-MS03 brainpool exports (65 bytes) are not valid NodeIds anymore
    }
  }
}
