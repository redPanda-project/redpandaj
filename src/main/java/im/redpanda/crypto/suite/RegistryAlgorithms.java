package im.redpanda.crypto.suite;

import im.redpanda.crypto.Aead;
import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.Digest;
import im.redpanda.crypto.Kdf;
import im.redpanda.crypto.Kem;
import im.redpanda.crypto.Signer;
import im.redpanda.crypto.SuiteId;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * The algorithm table of a registry, derived from its rows: which algorithms are in use, in which
 * role, and with which lengths. Every length is read from the port, none is written down here.
 *
 * <p>Also the registry's own text form of ids ({@link #hex(AlgId)}, {@link #hex(SuiteId)}): the
 * generated files and their order are fixed by the u16 value the codec writes, not by {@code
 * toString()}, which is free to change for logs.
 */
final class RegistryAlgorithms {

  /** Role names of SPEC-crypto-agility §1. */
  static final String ROLE_DH = "DH";

  static final String ROLE_KEM = "KEM";
  static final String ROLE_SIG = "SIG";
  static final String ROLE_AEAD = "AEAD";
  static final String ROLE_KDF = "KDF";

  /** A fixed-purpose hash (SPEC-crypto-agility §8.2), not part of any suite. */
  static final String ROLE_HASH = "HASH";

  /**
   * One algorithm in one role.
   *
   * @param id the algorithm
   * @param role one of the {@code ROLE_} names
   * @param lengths the lengths the port declares, in bytes, in a fixed order
   */
  record Row(AlgId id, String role, Map<String, Integer> lengths) {}

  private RegistryAlgorithms() {}

  /**
   * The raw Diffie-Hellman of a row.
   *
   * @throws IllegalStateException for a LINK row over a KEM
   */
  static DiffieHellman keyAgreementOf(Suite suite) {
    return switch (suite) {
      case LinkSuite link -> link.keyAgreement();
      case OnionSuite onion -> onion.keyAgreement();
      case E2eSuite e2e -> e2e.keyAgreement();
    };
  }

  /** The algorithm table row of the key agreement of a suite: role DH or KEM. */
  static Row keyAgreementRowOf(Suite suite) {
    if (suite instanceof LinkSuite link && link.usesKem()) {
      return row(link.kem());
    }
    return row(keyAgreementOf(suite));
  }

  static Aead aeadOf(Suite suite) {
    return switch (suite) {
      case LinkSuite link -> link.aead();
      case OnionSuite onion -> onion.aead();
      case E2eSuite e2e -> e2e.aead();
    };
  }

  static Kdf kdfOf(Suite suite) {
    return switch (suite) {
      case LinkSuite link -> link.kdf();
      case OnionSuite onion -> onion.kdf();
      case E2eSuite e2e -> e2e.kdf();
    };
  }

  /**
   * The sizes in bytes that are registry values of a row rather than properties of one of its
   * algorithms, by name and sorted by name; empty for layers that have none. Only the generated
   * registry files need this string-keyed view; protocol code uses the typed accessor of its suite
   * type ({@link OnionSuite#cellSize()}).
   */
  static SortedMap<String, Integer> sizesOf(Suite suite) {
    SortedMap<String, Integer> sizes = new TreeMap<>();
    switch (suite) {
      case OnionSuite onion -> sizes.put("cellSize", onion.cellSize());
      case LinkSuite link -> {}
      case E2eSuite e2e -> {}
    }
    return Collections.unmodifiableSortedMap(sizes);
  }

  /**
   * Every algorithm the rows and the fixed purposes of the registry use, once per role, ordered by
   * id and role.
   *
   * @throws IllegalStateException if two port instances of the same algorithm and role report
   *     different lengths — the registry could show only one of them
   */
  static List<Row> of(SuiteRegistry registry) {
    Map<String, Row> rows = new LinkedHashMap<>();
    for (Suite suite : registry.suites()) {
      add(rows, keyAgreementRowOf(suite));
      add(rows, row(aeadOf(suite)));
      add(rows, row(kdfOf(suite)));
    }
    add(rows, row(registry.signature().signer()));
    for (SignatureSet set : registry.signatureSets().values()) {
      set.members().forEach(member -> add(rows, row(member.signer())));
    }
    for (SignatureSet set : registry.anchorSets().values()) {
      set.members().forEach(member -> add(rows, row(member.signer())));
    }
    for (RootSignatureSet profile : registry.rootProfiles().values()) {
      profile.members().forEach(member -> add(rows, row(member.signer())));
    }
    registry.fixedPurposeDigests().values().forEach(digest -> add(rows, row(digest)));
    List<Row> sorted = new ArrayList<>(rows.values());
    sorted.sort(Comparator.comparingInt((Row row) -> u16(row.id())).thenComparing(Row::role));
    return List.copyOf(sorted);
  }

  static Set<AlgId> idsOf(SuiteRegistry registry) {
    Set<AlgId> ids = new LinkedHashSet<>();
    of(registry).forEach(row -> ids.add(row.id()));
    return ids;
  }

  private static void add(Map<String, Row> rows, Row row) {
    Row previous = rows.putIfAbsent(hex(row.id()) + "/" + row.role(), row);
    if (previous != null && !previous.lengths().equals(row.lengths())) {
      throw new IllegalStateException(
          "crypto registry: algorithm "
              + hex(row.id())
              + " in role "
              + row.role()
              + " is used by two port instances with different lengths: "
              + previous.lengths()
              + " and "
              + row.lengths());
    }
  }

  /** The registry's text form of an algorithm id: {@code 0x} and four upper-case hex digits. */
  static String hex(AlgId id) {
    return hex(u16(id));
  }

  /** The registry's text form of a suite id: {@code 0x} and four upper-case hex digits. */
  static String hex(SuiteId id) {
    ByteBuffer buffer = ByteBuffer.allocate(SuiteId.ENCODED_LENGTH);
    id.writeTo(buffer);
    return hex(buffer.getShort(0) & 0xFFFF);
  }

  /** The u16 value of an algorithm id, read back from its wire encoding (big-endian). */
  static int u16(AlgId id) {
    ByteBuffer buffer = ByteBuffer.allocate(AlgId.ENCODED_LENGTH);
    id.writeTo(buffer);
    return buffer.getShort(0) & 0xFFFF;
  }

  private static String hex(int u16) {
    return String.format("0x%04X", u16);
  }

  private static Row row(DiffieHellman dh) {
    Map<String, Integer> lengths = new LinkedHashMap<>();
    lengths.put("publicKey", dh.publicKeyLength());
    lengths.put("privateKey", dh.privateKeyLength());
    lengths.put("seed", dh.seedLength());
    lengths.put("sharedSecret", dh.sharedSecretLength());
    return new Row(dh.algId(), ROLE_DH, Collections.unmodifiableMap(lengths));
  }

  private static Row row(Kem kem) {
    Map<String, Integer> lengths = new LinkedHashMap<>();
    lengths.put("publicKey", kem.publicKeyLength());
    lengths.put("privateKey", kem.privateKeyLength());
    lengths.put("seed", kem.seedLength());
    lengths.put("ciphertext", kem.ciphertextLength());
    lengths.put("sharedSecret", kem.sharedSecretLength());
    return new Row(kem.algId(), ROLE_KEM, Collections.unmodifiableMap(lengths));
  }

  private static Row row(Signer signer) {
    Map<String, Integer> lengths = new LinkedHashMap<>();
    lengths.put("publicKey", signer.publicKeyLength());
    lengths.put("privateKey", signer.privateKeyLength());
    lengths.put("seed", signer.seedLength());
    lengths.put("signature", signer.signatureLength());
    return new Row(signer.algId(), ROLE_SIG, Collections.unmodifiableMap(lengths));
  }

  private static Row row(Aead aead) {
    Map<String, Integer> lengths = new LinkedHashMap<>();
    lengths.put("key", aead.keyLength());
    lengths.put("nonce", aead.nonceLength());
    lengths.put("tag", aead.tagLength());
    return new Row(aead.algId(), ROLE_AEAD, Collections.unmodifiableMap(lengths));
  }

  private static Row row(Kdf kdf) {
    Map<String, Integer> lengths = new LinkedHashMap<>();
    lengths.put("hash", kdf.hashLength());
    lengths.put("maxExpand", kdf.maxExpandLength());
    return new Row(kdf.algId(), ROLE_KDF, Collections.unmodifiableMap(lengths));
  }

  private static Row row(Digest digest) {
    Map<String, Integer> lengths = new LinkedHashMap<>();
    lengths.put("hash", digest.length());
    return new Row(digest.algId(), ROLE_HASH, Collections.unmodifiableMap(lengths));
  }
}
