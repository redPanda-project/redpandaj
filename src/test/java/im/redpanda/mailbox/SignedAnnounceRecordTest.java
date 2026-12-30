package im.redpanda.mailbox;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import im.redpanda.core.ServerContext;
import im.redpanda.dht.KadContent;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.identity.crypt.Sha256Hash;
import im.redpanda.outbound.v1.OhNodeRecord;
import im.redpanda.testutil.MailboxOwner;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.Test;

/**
 * A resolved announce record carries the owner's proof for the node it names. The records are
 * assembled here independently of production code.
 */
class SignedAnnounceRecordTest {

  private static final SecureRandom RANDOM = new SecureRandom();

  private final MailboxOwner owner = MailboxOwner.create();
  private final KademliaId host = new KademliaId();
  private final long now = System.currentTimeMillis();
  private final long expires = now + 3_600_000;

  @Test
  void aRecordWithAValidProofResolves() throws Exception {
    KadContent valid = validRecord(now);

    assertThat(resolve(valid).getNodeId().toByteArray()).isEqualTo(host.getBytes());
  }

  @Test
  void aRecordWithoutProofIsSkipped() throws Exception {
    assertSkipped(record(new KademliaId(), null));
  }

  @Test
  void aProofOfAnotherKeyIsSkipped() throws Exception {
    MailboxOwner other = MailboxOwner.create();
    KademliaId node = new KademliaId();
    // signed over this mailbox id, with a key the id is not derived from
    byte[] tag = "redpanda.oh.owner.v1".getBytes(StandardCharsets.US_ASCII);
    ByteBuffer signed = ByteBuffer.allocate(1 + tag.length + 20 + 20 + 8);
    signed.put((byte) 0x02).put(tag);
    owner.ohId().writeTo(signed);
    signed.put(node.getBytes()).putLong(expires);

    assertSkipped(record(node, proof(other.publicKey(), expires, other.sign(signed.array()))));
  }

  @Test
  void aProofForAnotherNodeIsSkipped() throws Exception {
    byte[] signature = owner.ownerSignature(host, expires);

    assertSkipped(record(new KademliaId(), proof(owner.publicKey(), expires, signature)));
  }

  @Test
  void anExpiredProofIsSkipped() throws Exception {
    KademliaId node = new KademliaId();
    byte[] signature = owner.ownerSignature(node, now - 1);

    assertSkipped(record(node, proof(owner.publicKey(), now - 1, signature)));
  }

  @Test
  void aWrongSignatureIsSkipped() throws Exception {
    KademliaId node = new KademliaId();
    byte[] signature = owner.ownerSignature(node, expires);
    signature[0] ^= 1;

    assertSkipped(record(node, proof(owner.publicKey(), expires, signature)));
  }

  @Test
  void anUnreadableProofIsSkipped() throws Exception {
    for (int length : new int[] {1, 12, 131, 132, 133}) {
      byte[] junk = new byte[length];
      RANDOM.nextBytes(junk);
      assertSkipped(record(new KademliaId(), junk));
    }
  }

  @Test
  void aNodeIdOfAnotherLengthIsSkipped() throws Exception {
    byte[] signature = owner.ownerSignature(host, expires);

    assertSkipped(
        record(host, proof(owner.publicKey(), expires, signature))
            .setNodeId(ByteString.copyFrom(new byte[19])));
  }

  @Test
  void contentThatIsNoRecordIsSkipped() throws Exception {
    byte[] junk = new byte[OhDht.RECORD_SIZE_BYTES];
    Arrays.fill(junk, (byte) 0xFF);

    assertSkipped(signed(junk, now));
  }

  @Test
  void aProofWithAShortPlaintextIsSkipped() throws Exception {
    assertSkipped(record(new KademliaId(), seal(new byte[32 + 8 + 63])));
  }

  @Test
  void theLatestSignedExpiryWins() throws Exception {
    KademliaId earlier = new KademliaId();
    KadContent latest = validRecord(now - 10_000);
    KadContent republished = validRecord(earlier, expires - 1, now);

    for (List<KadContent> contents :
        List.of(List.of(latest, republished), List.of(republished, latest))) {
      assertThat(OhDht.extractValidRecord(contents, owner.ohId(), now).getNodeId().toByteArray())
          .isEqualTo(host.getBytes());
    }
  }

  @Test
  void theNewerRecordWinsBetweenEqualExpiries() throws Exception {
    KademliaId newer = new KademliaId();
    KadContent first = validRecord(now - 10_000);
    KadContent second = validRecord(newer, expires, now);

    for (List<KadContent> contents : List.of(List.of(first, second), List.of(second, first))) {
      assertThat(OhDht.extractValidRecord(contents, owner.ohId(), now).getNodeId().toByteArray())
          .isEqualTo(newer.getBytes());
    }
  }

  @Test
  void anUnacceptableLocalRecordStartsASearchAndIsNotCached() throws Exception {
    ServerContext context = ServerContext.buildDefaultServerContext();
    context.getKadStoreManager().put(sign(record(new KademliaId(), null), now));
    assertThat(
            context
                .getKadStoreManager()
                .get(OhDht.announceKademliaId(owner.ohId(), System.currentTimeMillis())))
        .isNotNull();
    AtomicBoolean resolved = new AtomicBoolean();

    OhResolveJob.resolve(context, owner.ohId(), record -> resolved.set(true), () -> {});

    assertThat(resolved).isFalse();
    assertThat(context.getOhResolveCoalescer().cached(owner.ohId(), System.currentTimeMillis()))
        .isNull();
    // a lookup is in flight: a second caller attaches to it
    assertThat(
            context
                .getOhResolveCoalescer()
                .join(
                    owner.ohId(),
                    new OhResolveCoalescer.Waiter(record -> {}, () -> {}),
                    System.currentTimeMillis())
                .mustStart())
        .isFalse();
  }

  /** A newer unacceptable record neither resolves nor hides an older acceptable one. */
  private void assertSkipped(OhNodeRecord.Builder unacceptable) throws Exception {
    assertSkipped(sign(unacceptable, now));
  }

  private void assertSkipped(KadContent newer) throws Exception {
    assertThat(resolve(newer)).isNull();
    KadContent older = validRecord(now - 10_000);
    for (List<KadContent> contents : List.of(List.of(older, newer), List.of(newer, older))) {
      OhNodeRecord resolved = OhDht.extractValidRecord(contents, owner.ohId(), now);
      assertThat(resolved).isNotNull();
      assertThat(resolved.getNodeId().toByteArray()).isEqualTo(host.getBytes());
    }
  }

  private OhNodeRecord resolve(KadContent content) {
    return OhDht.extractValidRecord(List.of(content), owner.ohId(), now);
  }

  private KadContent validRecord(long timestamp) throws Exception {
    return validRecord(host, expires, timestamp);
  }

  private KadContent validRecord(KademliaId node, long expiresAt, long timestamp) throws Exception {
    byte[] signature = owner.ownerSignature(node, expiresAt);
    return sign(record(node, proof(owner.publicKey(), expiresAt, signature)), timestamp);
  }

  private OhNodeRecord.Builder record(KademliaId node, byte[] proof) {
    OhNodeRecord.Builder record =
        OhNodeRecord.newBuilder()
            .setOhIdHash(ByteString.copyFrom(Sha256Hash.create(owner.ohId().toBytes()).getBytes()))
            .setNodeId(ByteString.copyFrom(node.getBytes()))
            .setAnnouncedAtMs(now);
    if (proof != null) {
      record.setOwnerProof(ByteString.copyFrom(proof));
    }
    return record;
  }

  private KadContent sign(OhNodeRecord.Builder record, long timestamp) {
    int unpadded = record.clearPadding().build().getSerializedSize();
    byte[] content = null;
    for (int length = OhDht.RECORD_SIZE_BYTES - unpadded - 3;
        content == null || content.length != OhDht.RECORD_SIZE_BYTES;
        length++) {
      content = record.setPadding(ByteString.copyFrom(new byte[length])).build().toByteArray();
    }
    return signed(content, timestamp);
  }

  private KadContent signed(byte[] content, long timestamp) {
    NodeId announce = OhDht.deriveAnnounceNodeId(owner.ohId());
    KadContent signed = new KadContent(timestamp, announce.exportPublic(), content);
    signed.signWith(announce);
    return signed;
  }

  private byte[] proof(byte[] publicKey, long expiresAt, byte[] signature)
      throws GeneralSecurityException {
    return seal(
        ByteBuffer.allocate(32 + 8 + 64).put(publicKey).putLong(expiresAt).put(signature).array());
  }

  private byte[] seal(byte[] plaintext) throws GeneralSecurityException {
    byte[] tag = "redpanda.oh.owner.proof.v1".getBytes(StandardCharsets.US_ASCII);
    ByteBuffer keyInput = ByteBuffer.allocate(tag.length + 20).put(tag);
    owner.ohId().writeTo(keyInput);
    byte[] nonce = new byte[12];
    RANDOM.nextBytes(nonce);
    Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
    cipher.init(
        Cipher.ENCRYPT_MODE,
        new SecretKeySpec(Sha256Hash.create(keyInput.array()).getBytes(), "AES"),
        new GCMParameterSpec(128, nonce));
    byte[] sealed = cipher.doFinal(plaintext);
    return ByteBuffer.allocate(nonce.length + sealed.length).put(nonce).put(sealed).array();
  }
}
