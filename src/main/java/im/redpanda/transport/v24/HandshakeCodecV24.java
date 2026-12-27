package im.redpanda.transport.v24;

import com.google.protobuf.ByteString;
import im.redpanda.crypto.SignatureBlock;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.crypto.proto.Alert;
import im.redpanda.crypto.proto.ClientHello;
import im.redpanda.crypto.proto.CryptoProtoCodec;
import im.redpanda.crypto.proto.Finished;
import im.redpanda.crypto.proto.Identity;
import im.redpanda.crypto.proto.MalformedCryptoMessageException;
import im.redpanda.crypto.proto.PolicyOffer;
import im.redpanda.crypto.proto.ServerHello;
import im.redpanda.crypto.proto.Verify;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;

/**
 * The handshake messages between their protobuf bodies and values, with every rule that needs no
 * key. Suites are the numbers of the wire; what they stand for is the negotiator's question. A
 * decoding method takes the plaintext body of one frame and fails with {@link HandshakeRejectedV24}
 * only.
 */
public final class HandshakeCodecV24 {

  public static final int NONCE_LENGTH = 32;

  /** The most suites a hello may list. */
  public static final int MAX_SUITES = 16;

  private static final int REF_LENGTH = Fingerprint.LENGTH + Long.BYTES;
  private static final int NODE = 0;
  private static final int LIGHT_CLIENT = 1;

  /**
   * {@code ClientHello}; {@code share_suite} is the first of {@code suites}, except in the second
   * hello after a retry. Without a suite there is no offer: {@link IllegalArgumentException}.
   */
  public record Offer(
      boolean lightClient,
      List<Integer> suites,
      long policyEpoch,
      byte[] nonce,
      byte[] kemPublic,
      int listenPort,
      int shareSuite) {

    /** The first hello, with a key share for the first suite. */
    public Offer(
        boolean lightClient,
        List<Integer> suites,
        long policyEpoch,
        byte[] nonce,
        byte[] kemPublic,
        int listenPort) {
      this(
          lightClient,
          suites,
          policyEpoch,
          nonce,
          kemPublic,
          listenPort,
          suites.isEmpty() ? 0 : suites.get(0));
    }

    public Offer {
      if (suites.isEmpty()) {
        throw new IllegalArgumentException("no suite to offer");
      }
      suites = List.copyOf(suites);
      nonce = nonce.clone();
      kemPublic = kemPublic.clone();
    }

    @Override
    public byte[] nonce() {
      return nonce.clone();
    }

    @Override
    public byte[] kemPublic() {
      return kemPublic.clone();
    }

    /** The second hello: this one again with a key share for another suite. */
    Offer retried(int suite, byte[] publicKey) {
      return new Offer(lightClient, suites, policyEpoch, nonce, publicKey, listenPort, suite);
    }

    /** Whether nothing but the key share differs from the first hello. */
    boolean repeats(Offer first) {
      return lightClient == first.lightClient
          && suites.equals(first.suites)
          && policyEpoch == first.policyEpoch
          && Arrays.equals(nonce, first.nonce)
          && listenPort == first.listenPort;
    }
  }

  /** {@code ServerHello}; a retry has an empty {@code kemCiphertext}. */
  public record Answer(
      int selectedSuite,
      List<Integer> suites,
      long policyEpoch,
      byte[] nonce,
      byte[] kemCiphertext,
      boolean retry) {

    /** The final answer, not a retry. */
    public Answer(
        int selectedSuite,
        List<Integer> suites,
        long policyEpoch,
        byte[] nonce,
        byte[] kemCiphertext) {
      this(selectedSuite, suites, policyEpoch, nonce, kemCiphertext, false);
    }

    public Answer {
      suites = List.copyOf(suites);
      nonce = nonce.clone();
      kemCiphertext = kemCiphertext.clone();
    }

    @Override
    public byte[] nonce() {
      return nonce.clone();
    }

    @Override
    public byte[] kemCiphertext() {
      return kemCiphertext.clone();
    }
  }

  /** {@code Alert}: why the acceptor ends the handshake, with its signed policy. */
  public record AlertMessage(int code, byte[] signedPolicy) {

    public AlertMessage {
      signedPolicy = signedPolicy.clone();
    }

    @Override
    public byte[] signedPolicy() {
      return signedPolicy.clone();
    }
  }

  /** The one {@code Alert} code. */
  public static final int ALERT_NO_COMMON_SUITE = 1;

  /** {@code Identity} with a ref: which bundle the sender stands behind. */
  public record BundleRef(Fingerprint fingerprint, long seq) {}

  private HandshakeCodecV24() {}

  /** The frame of a plaintext body: {@code u8(type) ‖ u32(length) ‖ body}. */
  public static byte[] frame(byte type, byte[] body) {
    return ByteBuffer.allocate(FrameReaderV24.HEADER_LENGTH + body.length)
        .put(type)
        .putInt(body.length)
        .put(body)
        .array();
  }

  public static byte[] encodeClientHello(Offer offer) {
    return ClientHello.newBuilder()
        .setClientType(offer.lightClient() ? LIGHT_CLIENT : NODE)
        .addAllSuites(offer.suites())
        .setPolicyEpoch(offer.policyEpoch())
        .setNonce(ByteString.copyFrom(offer.nonce()))
        .setShareSuite(offer.shareSuite())
        .setKemPublic(ByteString.copyFrom(offer.kemPublic()))
        .setListenPort(offer.listenPort())
        .build()
        .toByteArray();
  }

  /**
   * The first hello. The length of {@code kem_public} depends on the suite and is checked by its
   * KEM.
   */
  public static Offer decodeClientHello(byte[] body) throws HandshakeRejectedV24 {
    Offer offer = decodeSecondClientHello(body);
    require(offer.shareSuite() == offer.suites().get(0), HandshakeFailureV24.BAD_SHARE_SUITE);
    return offer;
  }

  /** The hello after a retry: which suite its key share must be for, the handshake knows. */
  static Offer decodeSecondClientHello(byte[] body) throws HandshakeRejectedV24 {
    ClientHello hello;
    try {
      hello = CryptoProtoCodec.parseClientHello(body);
    } catch (MalformedCryptoMessageException e) {
      throw rejected(HandshakeFailureV24.MALFORMED_MESSAGE);
    }
    int clientType = hello.getClientType();
    require(clientType == NODE || clientType == LIGHT_CLIENT, HandshakeFailureV24.BAD_CLIENT_TYPE);
    byte[] nonce = nonce(hello.getNonce());
    List<Integer> suites = suites(hello.getSuitesList());
    long epoch = epoch(hello.getPolicyEpoch());
    int port = hello.getListenPort();
    require(port >>> 16 == 0, HandshakeFailureV24.BAD_LISTEN_PORT);
    return new Offer(
        clientType == LIGHT_CLIENT,
        suites,
        epoch,
        nonce,
        hello.getKemPublic().toByteArray(),
        port,
        hello.getShareSuite());
  }

  public static byte[] encodeServerHello(Answer answer) {
    return ServerHello.newBuilder()
        .setSelectedSuite(answer.selectedSuite())
        .addAllSuites(answer.suites())
        .setPolicyEpoch(answer.policyEpoch())
        .setNonce(ByteString.copyFrom(answer.nonce()))
        .setKemCiphertext(ByteString.copyFrom(answer.kemCiphertext()))
        .setRetry(answer.retry())
        .build()
        .toByteArray();
  }

  /**
   * A final answer selects the suite of the key share; a retry selects another offered one and has
   * no ciphertext.
   *
   * @param offered the suites of the own {@code ClientHello}
   * @param shareSuite the suite of its key share
   * @param ciphertextLength the ciphertext length of the KEM of that suite
   */
  public static Answer decodeServerHello(
      byte[] body, List<Integer> offered, int shareSuite, int ciphertextLength)
      throws HandshakeRejectedV24 {
    ServerHello hello;
    try {
      hello = CryptoProtoCodec.parseServerHello(body);
    } catch (MalformedCryptoMessageException e) {
      throw rejected(HandshakeFailureV24.MALFORMED_MESSAGE);
    }
    boolean retry = hello.getRetry();
    byte[] nonce = nonce(hello.getNonce());
    List<Integer> suites = suites(hello.getSuitesList());
    long epoch = epoch(hello.getPolicyEpoch());
    int selected = hello.getSelectedSuite();
    require(
        (retry ? selected != shareSuite && offered.contains(selected) : selected == shareSuite)
            && suites.contains(selected),
        HandshakeFailureV24.BAD_SELECTED_SUITE);
    byte[] ciphertext = hello.getKemCiphertext().toByteArray();
    require(
        ciphertext.length == (retry ? 0 : ciphertextLength), HandshakeFailureV24.KEM_WRONG_LENGTH);
    return new Answer(selected, suites, epoch, nonce, ciphertext, retry);
  }

  public static byte[] encodePolicyOffer(byte[] signedPolicy) {
    return PolicyOffer.newBuilder()
        .setSignedPolicy(ByteString.copyFrom(signedPolicy))
        .build()
        .toByteArray();
  }

  /** The {@code SignedPolicy} bytes, not yet looked at. */
  public static byte[] decodePolicyOffer(byte[] body) throws HandshakeRejectedV24 {
    try {
      return CryptoProtoCodec.parsePolicyOffer(body).getSignedPolicy().toByteArray();
    } catch (MalformedCryptoMessageException e) {
      throw rejected(HandshakeFailureV24.MALFORMED_MESSAGE);
    }
  }

  public static byte[] encodeAlert(int code, byte[] signedPolicy) {
    return Alert.newBuilder()
        .setCode(code)
        .setSignedPolicy(ByteString.copyFrom(signedPolicy))
        .build()
        .toByteArray();
  }

  /** Code and policy, neither looked at yet. */
  public static AlertMessage decodeAlert(byte[] body) throws HandshakeRejectedV24 {
    try {
      Alert alert = CryptoProtoCodec.parseAlert(body);
      return new AlertMessage(alert.getCode(), alert.getSignedPolicy().toByteArray());
    } catch (MalformedCryptoMessageException e) {
      throw rejected(HandshakeFailureV24.MALFORMED_MESSAGE);
    }
  }

  public static byte[] encodeBundleRef(BundleRef ref) {
    byte[] bytes =
        ByteBuffer.allocate(REF_LENGTH).put(ref.fingerprint().bytes()).putLong(ref.seq()).array();
    return Identity.newBuilder().setKeyBundleRef(ByteString.copyFrom(bytes)).build().toByteArray();
  }

  /** An {@code Identity} of the handshake flow: a ref and nothing else. */
  public static BundleRef decodeBundleRef(byte[] body) throws HandshakeRejectedV24 {
    Identity identity = identity(body);
    require(
        identity.getSignedKeyBundle().isEmpty() && identity.getKeyBundleRef().size() == REF_LENGTH,
        HandshakeFailureV24.BAD_IDENTITY);
    ByteBuffer ref = ByteBuffer.wrap(identity.getKeyBundleRef().toByteArray());
    byte[] fingerprint = new byte[Fingerprint.LENGTH];
    ref.get(fingerprint);
    long seq = ref.getLong();
    require(seq > 0, HandshakeFailureV24.BAD_IDENTITY);
    return new BundleRef(new Fingerprint(fingerprint), seq);
  }

  /**
   * @param signedKeyBundle a serialized {@code SignedKeyBundle}
   */
  public static byte[] encodeBundle(byte[] signedKeyBundle) {
    return Identity.newBuilder()
        .setSignedKeyBundle(ByteString.copyFrom(signedKeyBundle))
        .build()
        .toByteArray();
  }

  /** The {@code Identity} that answers a {@code NeedBundle}: a full bundle and nothing else. */
  public static byte[] decodeBundle(byte[] body) throws HandshakeRejectedV24 {
    Identity identity = identity(body);
    require(
        identity.getKeyBundleRef().isEmpty() && !identity.getSignedKeyBundle().isEmpty(),
        HandshakeFailureV24.BAD_IDENTITY);
    return identity.getSignedKeyBundle().toByteArray();
  }

  public static byte[] encodeVerify(SignatureBlock transcriptSignature) {
    return Verify.newBuilder()
        .setTranscriptSig(CryptoProtoCodec.toProto(transcriptSignature))
        .build()
        .toByteArray();
  }

  /**
   * Checks the form of the block only; whose signatures it must hold, the identity says.
   *
   * @param maxEntries most entries a block may have; more are rejected before they are translated
   */
  public static SignatureBlock decodeVerify(byte[] body, int maxEntries)
      throws HandshakeRejectedV24 {
    Verify verify;
    try {
      verify = CryptoProtoCodec.parseVerify(body);
    } catch (MalformedCryptoMessageException e) {
      throw rejected(HandshakeFailureV24.MALFORMED_MESSAGE);
    }
    var transcriptSig = verify.getTranscriptSig();
    require(transcriptSig.getSigsCount() <= maxEntries, HandshakeFailureV24.BAD_SIGNATURE_BLOCK);
    SignatureBlock block;
    try {
      block = CryptoProtoCodec.fromProto(transcriptSig);
    } catch (MalformedCryptoMessageException e) {
      throw rejected(HandshakeFailureV24.BAD_SIGNATURE_BLOCK);
    }
    require(block.size() > 0, HandshakeFailureV24.BAD_SIGNATURE_BLOCK);
    return block;
  }

  public static byte[] encodeFinished(byte[] mac) {
    return Finished.newBuilder().setMac(ByteString.copyFrom(mac)).build().toByteArray();
  }

  /**
   * The MAC, not yet compared.
   *
   * @param macLength the hash length of the suite
   */
  public static byte[] decodeFinished(byte[] body, int macLength) throws HandshakeRejectedV24 {
    byte[] mac;
    try {
      mac = CryptoProtoCodec.parseFinished(body).getMac().toByteArray();
    } catch (MalformedCryptoMessageException e) {
      throw rejected(HandshakeFailureV24.MALFORMED_MESSAGE);
    }
    require(mac.length == macLength, HandshakeFailureV24.MAC_MISMATCH);
    return mac;
  }

  /** {@code NeedBundle}, {@code PING} and {@code PONG} have no body. */
  public static void requireEmpty(byte[] body) throws HandshakeRejectedV24 {
    require(body.length == 0, HandshakeFailureV24.BODY_NOT_EMPTY);
  }

  private static Identity identity(byte[] body) throws HandshakeRejectedV24 {
    try {
      return CryptoProtoCodec.parseIdentity(body);
    } catch (MalformedCryptoMessageException e) {
      throw rejected(HandshakeFailureV24.MALFORMED_MESSAGE);
    }
  }

  private static byte[] nonce(ByteString nonce) throws HandshakeRejectedV24 {
    require(nonce.size() == NONCE_LENGTH, HandshakeFailureV24.BAD_NONCE);
    return nonce.toByteArray();
  }

  private static long epoch(long epoch) throws HandshakeRejectedV24 {
    // a u64 above 2^63-1 reads as negative
    require(epoch > 0, HandshakeFailureV24.BAD_POLICY_EPOCH);
    return epoch;
  }

  private static List<Integer> suites(List<Integer> suites) throws HandshakeRejectedV24 {
    require(!suites.isEmpty() && suites.size() <= MAX_SUITES, HandshakeFailureV24.BAD_SUITE_LIST);
    for (int suite : suites) {
      require(suite >>> 16 == 0, HandshakeFailureV24.BAD_SUITE_ID);
    }
    require(
        suites.stream().distinct().count() == suites.size(), HandshakeFailureV24.DUPLICATE_SUITE);
    return List.copyOf(suites);
  }

  private static void require(boolean rule, HandshakeFailureV24 failure)
      throws HandshakeRejectedV24 {
    if (!rule) {
      throw rejected(failure);
    }
  }

  private static HandshakeRejectedV24 rejected(HandshakeFailureV24 failure) {
    return new HandshakeRejectedV24(failure);
  }
}
