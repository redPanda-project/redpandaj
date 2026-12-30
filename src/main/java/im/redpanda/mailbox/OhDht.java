package im.redpanda.mailbox;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import im.redpanda.crypto.suite.DhtRecordLimits;
import im.redpanda.crypto.suite.SuiteRegistry;
import im.redpanda.dht.DhtRecordV24;
import im.redpanda.dht.KadContent;
import im.redpanda.dht.StoredRecord;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.identity.crypt.SecureRandoms;
import im.redpanda.identity.crypt.Sha256Hash;
import im.redpanda.mailbox.OutboundHandleStore.HandleRecord;
import im.redpanda.outbound.v1.OhNodeRecord;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/**
 * MS02b OH → host-node discovery primitives.
 *
 * <p>The DHT only stores self-certifying records: the Kademlia key is {@code H(dateUTC || pubkey)}
 * and content is signature-checked against the embedded pubkey. To announce {@code oh_id → host
 * node} without protocol changes, the announce keypair is <em>derived deterministically from the
 * oh_id</em> (seed = SHA256(domain tag || oh_id) → Ed25519/X25519 NodeId, see {@link
 * NodeId#fromSeed}). Everyone who knows the oh_id — and only they — can compute the same pubkey,
 * hence the same daily-rotating Kademlia key, and verify the record signature.
 *
 * <p>On protocol 23 the owner of a mailbox states which node hosts it. The oh_id is derived from
 * the OH auth key ({@link OhId#derivedFrom}), and the record carries, encrypted under the oh_id,
 * that key and its signature over the oh_id, the host node and an expiry (see {@link OwnerProof}).
 * A resolver accepts a record only with that proof.
 *
 * <p>Anti-profiling: records are padded to a fixed {@link #RECORD_SIZE_BYTES} so stored/answered
 * record sizes do not reveal which OH is being announced or resolved; announce and lookup jobs add
 * randomized delays (see {@code OhAnnounceJob} / {@code OhResolveJob}).
 *
 * <p>On protocol 24 the record is a {@link DhtRecordV24} of kind 2 with the oh_id as its secret;
 * its content is the same padded {@link OhNodeRecord}.
 */
public final class OhDht {

  /** Domain separation tag: announce keys live in their own namespace, distinct from node ids. */
  private static final byte[] DOMAIN_TAG =
      "redpanda.oh.announce.v1".getBytes(StandardCharsets.UTF_8);

  /** Fixed serialized size of every {@link OhNodeRecord} (padding field fills the remainder). */
  public static final int RECORD_SIZE_BYTES = 256;

  /** Maximum age of an announce record before it is considered stale at resolve time. */
  public static final long MAX_RECORD_AGE_MS = 1000L * 60 * 60 * 26; // 26h: daily rotation + slack

  private OhDht() {}

  /**
   * Derives the deterministic announce NodeId for an oh_id: {@code seed = SHA256(tag || oh_id)} →
   * {@link NodeId#fromSeed}. Same oh_id → same keypair on every node.
   */
  public static NodeId deriveAnnounceNodeId(OhId ohId) {
    ByteBuffer seedInput = ByteBuffer.allocate(DOMAIN_TAG.length + ohId.length());
    seedInput.put(DOMAIN_TAG);
    ohId.writeTo(seedInput);
    byte[] seed = Sha256Hash.create(seedInput.array()).getBytes();

    return NodeId.fromSeed(seed);
  }

  /**
   * The Kademlia key the announce record for this oh_id lives under at {@code timestampMs} (the key
   * rotates with the UTC date, like all KadContent ids).
   */
  public static KademliaId announceKademliaId(OhId ohId, long timestampMs) {
    return KadContent.createKademliaId(timestampMs, deriveAnnounceNodeId(ohId).exportPublic());
  }

  /**
   * Builds the signed, fixed-size announce KadContent mapping {@code ohId} to {@code hostNodeId}.
   * Only the node id is stored (no endpoint): a sender resolves the host node's connection points
   * via the regular NodeInfo lookup, so a single record reveals as little as possible.
   *
   * @param handle the handle of the mailbox, with the owner signature for {@code hostNodeId}
   * @throws NullPointerException if the handle has no owner signature
   */
  public static KadContent buildAnnounceContent(
      OhId ohId, KademliaId hostNodeId, HandleRecord handle, long nowMs) {
    OwnerProof.Content proof =
        new OwnerProof.Content(
            handle.getOhAuthPublicKey(),
            handle.getOwnerSignatureExpiresAtMs(),
            Objects.requireNonNull(handle.getOwnerSignature(), "owner signature"));
    OhNodeRecord.Builder record =
        record(ohId, hostNodeId, nowMs)
            .setOwnerProof(ByteString.copyFrom(OutboundAuth.sealOwnerProof(ohId, proof)));
    byte[] padded = padToFixedSize(record, RECORD_SIZE_BYTES);

    NodeId announceNodeId = deriveAnnounceNodeId(ohId);
    KadContent kadContent = new KadContent(nowMs, announceNodeId.exportPublic(), padded);
    kadContent.signWith(announceNodeId);
    return kadContent;
  }

  /** Where the announce record of protocol 24 is on the day of the timestamp, and its signer. */
  public static StoredRecord.Key announceKey(SuiteRegistry registry, OhId ohId, long timestampMs) {
    long day = DhtRecordV24.dayOf(timestampMs);
    byte[] secret = ohId.toBytes();
    return StoredRecord.Key.of(
        DhtRecordV24.location(DhtRecordV24.KIND_MAILBOX, secret, day),
        DhtRecordV24.signer(registry, DhtRecordV24.KIND_MAILBOX, secret, day)
            .identity()
            .signerId());
  }

  /** Like {@link #buildAnnounceContent}, the record of protocol 24. */
  public static DhtRecordV24 buildAnnounceRecord(
      SuiteRegistry registry, OhId ohId, KademliaId hostNodeId, long nowMs) {
    byte[] padded =
        padToFixedSize(
            record(ohId, hostNodeId, nowMs), DhtRecordLimits.STANDARD.mailboxRecordBytes());
    return DhtRecordV24.create(registry, DhtRecordV24.KIND_MAILBOX, ohId.toBytes(), padded, nowMs);
  }

  /**
   * The announcement in a record of protocol 24 that was stored or found under the pair of {@link
   * #announceKey}, so its signature is checked already.
   *
   * @return the parsed record, or {@code null} if it is stale or not an announcement of this
   *     mailbox
   */
  static OhNodeRecord readRecord(StoredRecord record, OhId ohId, long nowMs) {
    if (record.kind() != DhtRecordV24.KIND_MAILBOX
        || nowMs - record.getTimestamp() > MAX_RECORD_AGE_MS) {
      return null;
    }
    return parse(record.getContent(), ohId);
  }

  private static OhNodeRecord.Builder record(OhId ohId, KademliaId hostNodeId, long nowMs) {
    return OhNodeRecord.newBuilder()
        .setOhIdHash(ByteString.copyFrom(Sha256Hash.create(ohId.toBytes()).getBytes()))
        .setNodeId(ByteString.copyFrom(hostNodeId.getBytes()))
        .setAnnouncedAtMs(nowMs);
  }

  private static OhNodeRecord parse(byte[] content, OhId ohId) {
    OhNodeRecord record;
    try {
      record = OhNodeRecord.parseFrom(content);
    } catch (InvalidProtocolBufferException e) {
      return null;
    }
    byte[] expectedHash = Sha256Hash.create(ohId.toBytes()).getBytes();
    return Arrays.equals(record.getOhIdHash().toByteArray(), expectedHash)
            && record.getNodeId().size() == KademliaId.ID_LENGTH_BYTES
        ? record
        : null;
  }

  /** Pads the record with random bytes so the serialized size is exactly {@code size}. */
  private static byte[] padToFixedSize(OhNodeRecord.Builder record, int size) {
    int unpadded = record.clearPadding().build().getSerializedSize();
    // Search the padding length whose field overhead (tag + length varint) lands exactly on the
    // target; the varint length can shift by one byte around the 127-byte boundary.
    for (int padLen = Math.max(0, size - unpadded - 3); padLen <= size - unpadded; padLen++) {
      byte[] padding = new byte[padLen];
      SecureRandoms.nextBytes(padding);
      byte[] serialized = record.setPadding(ByteString.copyFrom(padding)).build().toByteArray();
      if (serialized.length == size) {
        return serialized;
      }
    }
    throw new IllegalStateException("OhNodeRecord does not fit " + size + " bytes");
  }

  /**
   * Picks the valid announce record of protocol 23 for {@code ohId} from DHT search results. A
   * result is valid only if it is signed by the derived announce key (so peers cannot smuggle
   * foreign content into the answer — the pubkey check also pins the self-certifying Kademlia key,
   * which is derived from pubkey + record date), has exactly the fixed padded size (uniformity is
   * part of the anti-profiling contract), carries the matching oh_id_hash, is not stale, and
   * carries an owner proof that decrypts, whose key derives this oh_id, whose signature covers this
   * oh_id and the node id of the record, and which has not expired. Among the acceptable records
   * the owner's latest signature wins: the latest signed expiry, then the newer record timestamp.
   * An unacceptable record never hides an acceptable one. Records up to {@link #MAX_RECORD_AGE_MS}
   * old are accepted, so a record announced yesterday is still usable after midnight UTC. The age
   * check does not find it: it lives under yesterday's key, which {@link OhResolveJob} asks for
   * only during the first hour of the day, after today's gave nothing.
   *
   * @return the parsed record, or {@code null} if none qualifies
   */
  public static OhNodeRecord extractValidRecord(List<KadContent> contents, OhId ohId, long nowMs) {
    if (contents == null || contents.isEmpty()) {
      return null;
    }
    byte[] announcePubkey = deriveAnnounceNodeId(ohId).exportPublic();

    OhNodeRecord best = null;
    long bestExpiry = Long.MIN_VALUE;
    long bestTimestamp = Long.MIN_VALUE;
    for (KadContent content : contents) {
      if (content == null) {
        continue;
      }
      if (nowMs - content.getTimestamp() > MAX_RECORD_AGE_MS) {
        continue;
      }
      if (content.getContent() == null || content.getContent().length != RECORD_SIZE_BYTES) {
        continue;
      }
      if (!Arrays.equals(content.getPubkey(), announcePubkey) || !content.verify()) {
        continue;
      }
      OhNodeRecord record = parse(content.getContent(), ohId);
      if (record == null) {
        continue;
      }
      OwnerProof.Content proof = validOwnerProof(record, ohId, nowMs);
      if (proof == null
          || proof.expiresAtMs() < bestExpiry
          || (proof.expiresAtMs() == bestExpiry && content.getTimestamp() <= bestTimestamp)) {
        continue;
      }
      best = record;
      bestExpiry = proof.expiresAtMs();
      bestTimestamp = content.getTimestamp();
    }
    return best;
  }

  /** The owner proof of the record if it holds, otherwise {@code null}. */
  private static OwnerProof.Content validOwnerProof(OhNodeRecord record, OhId ohId, long nowMs) {
    OwnerProof.Content proof =
        OutboundAuth.openOwnerProof(ohId, record.getOwnerProof().toByteArray());
    boolean valid =
        proof != null
            && OhId.derivedFrom(proof.publicKey()).equals(ohId)
            && OutboundAuth.isOwnerSignature(
                proof.publicKey(),
                ohId,
                new KademliaId(record.getNodeId().toByteArray()),
                proof.expiresAtMs(),
                proof.signature())
            && proof.expiresAtMs() >= nowMs;
    return valid ? proof : null;
  }
}
