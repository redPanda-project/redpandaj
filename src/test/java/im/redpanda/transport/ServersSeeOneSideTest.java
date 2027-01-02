package im.redpanda.transport;

import static im.redpanda.transport.LinkTestNodes.await;
import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import im.redpanda.core.TestNodePolicies;
import im.redpanda.crypto.policy.MemoryPolicyStore;
import im.redpanda.crypto.policy.TestPolicies;
import im.redpanda.crypto.policy.TestRoots;
import im.redpanda.dht.DhtRecordV24;
import im.redpanda.dht.StoredRecord;
import im.redpanda.dht.TestRecords;
import im.redpanda.identity.NodeId;
import im.redpanda.mailbox.OhAnnounceJob;
import im.redpanda.mailbox.OhId;
import im.redpanda.mailbox.OutboundService;
import im.redpanda.mailbox.OutboundStore;
import im.redpanda.outbound.v1.MailItem;
import im.redpanda.outbound.v1.Status;
import im.redpanda.proto.KademliaGet;
import im.redpanda.proto.KademliaGetAnswer;
import im.redpanda.proto.KademliaStore;
import im.redpanda.transport.LinkTestNodes.Node;
import im.redpanda.transport.ViewChecks.Kind;
import im.redpanda.transport.ViewChecks.Seen;
import im.redpanda.transport.ViewSenderV24.Person;
import im.redpanda.transport.v24.CommandV24;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.locks.Lock;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Ten servers on protocol 24 carry what two persons send each other, and everything each server
 * sees is recorded: no server may learn of both mailboxes, no two servers may recognise what the
 * other had, and a copy of an onion packet is dropped, as MS04 specifies.
 */
class ServersSeeOneSideTest {

  private enum Check {
    ONE_SIDE,
    SAME_BYTES,
    COPY_OF_ONION_PACKET
  }

  /**
   * What does not hold yet with the present format. A change which makes one of these hold takes it
   * out of these two lists.
   *
   * <p>{@link Check#ONE_SIDE} follows from the specification MS06: a return path names the mailbox
   * of the sender. This list says whose mailbox a server has by being on a way. A server which
   * stores the announcement (MS02b) of a mailbox has the place and key derived from it, which count
   * here as well; which one that is changes from run to run.
   */
  private static final Map<String, Set<String>> ONE_SIDE_ON_THE_WAYS =
      Map.of("s0", Set.of("A", "B"), "s2", Set.of("A", "B"), "s5", Set.of("B"), "s8", Set.of("A"));

  /** The pairs of servers of {@link Check#SAME_BYTES}, which follows from MS06 as well. */
  private static final Set<String> SAME_BYTES_NOT_YET =
      Set.of("s0 and s2", "s0 and s5", "s0 and s8", "s2 and s5", "s2 and s8");

  /**
   * The commands between nodes for which a server of this test has no handler, as it has no
   * exchange of the policy and of key bundles.
   */
  private static final EnumSet<CommandV24> NOT_HANDLED =
      EnumSet.of(
          CommandV24.KEY_BUNDLE_REQUEST,
          CommandV24.KEY_BUNDLE_ANSWER,
          CommandV24.POLICY_ANNOUNCE,
          CommandV24.POLICY_REQUEST,
          CommandV24.POLICY_ANSWER);

  private final LinkTestNodes nodes = new LinkTestNodes();
  private final List<Node> servers = new ArrayList<>();
  private final List<OutboundStore> stores = new ArrayList<>();
  private final List<Seen> seen = new CopyOnWriteArrayList<>();

  /** Each gives a server a copy of a packet it has read. */
  private final List<Runnable> copies = new CopyOnWriteArrayList<>();

  /** The commands the recorder of each server stands in front of. */
  private final List<Set<CommandV24>> recorded = new ArrayList<>();

  private final List<Phone> phones = new ArrayList<>();
  private final Map<LinkV24, String> phoneLinks = new ConcurrentHashMap<>();

  /** A connection of an app, at this server. */
  private record Phone(String name, int server, LightClientV24 client) {}

  @AfterEach
  void tearDown() throws Exception {
    for (Phone phone : phones) {
      phone.client().close();
    }
    nodes.close();
  }

  @Test
  @Timeout(60)
  void whatTheServersSee() throws Exception {
    startServers();
    ViewSenderV24 sender = new ViewSenderV24();
    Person a = person("A", 0, 1);
    Person b = person("B", 2, 3);
    awaitQuiet(); // the mailboxes are announced

    sender.message(a, b, way(4, 5, 2), way(6, 7, 0));
    awaitItems(a, 1, b, 1);
    sender.message(b, a, way(6, 7, 0), way(8, 9, 2));
    awaitItems(a, 2, b, 2);
    sender.message(a, b, way(8, 9, 2), way(4, 5, 0));
    awaitItems(a, 3, b, 3);
    DhtRecordV24 meeting = TestRecords.channelRecord();
    sender.publish(a, way(5, 9), meeting);
    await(
        () ->
            node(9).context.getKadStoreManager().get(meeting.getId(), meeting.signerId()) != null);
    awaitQuiet(); // further nodes have their copies
    sender.search(a, way(4, 8), meeting, way(9, 0));
    sender.search(b, way(7, 5), meeting, way(4, 2));
    awaitItems(a, 4, b, 4);
    assertThat(List.of(a, b)).allMatch(person -> hasRecord(person, meeting), "has the record");
    awaitQuiet();

    for (int i = 0; i < servers.size(); i++) {
      assertThat(betweenNodes(node(i).links.commands().handled())).isEqualTo(recorded.get(i));
    }

    Map<Check, List<String>> failed = new EnumMap<>(Check.class);
    List<Seen> records = records();
    keep(
        failed,
        Check.ONE_SIDE,
        ViewChecks.oneSide(
            records, Map.of("A", ViewSenderV24.mailboxIds(a), "B", ViewSenderV24.mailboxIds(b))));
    keep(failed, Check.SAME_BYTES, ViewChecks.sameBytes(records, allowed(meeting, a, b)));

    Map<String, Integer> before = Map.of("A", items(a), "B", items(b));
    List.copyOf(copies).forEach(Runnable::run);
    awaitQuiet();
    keep(
        failed,
        Check.COPY_OF_ONION_PACKET,
        ViewChecks.secondItem(before, Map.of("A", items(a), "B", items(b))));

    failed.forEach(
        (check, findings) ->
            System.out.println(check + " (" + findings.size() + "): " + findings.get(0)));
    assertThat(whereOf(failed)).as("%s", failed).isEqualTo(notYet(a, b));
  }

  /** Who each finding is about: the server or the pair of servers it starts with. */
  private static Map<Check, Set<String>> whereOf(Map<Check, List<String>> failed) {
    Map<Check, Set<String>> where = new EnumMap<>(Check.class);
    failed.forEach(
        (check, findings) ->
            where.put(
                check,
                findings.stream()
                    .map(finding -> finding.split(" has | hold |:")[0])
                    .collect(Collectors.toSet())));
    return where;
  }

  /** The two lists above, with the announcements the servers of this run store. */
  private Map<Check, Set<String>> notYet(Person a, Person b) {
    Set<String> oneSide = new HashSet<>();
    for (int i = 0; i < servers.size(); i++) {
      Set<String> has = new HashSet<>(ONE_SIDE_ON_THE_WAYS.getOrDefault(name(i), Set.of()));
      if (announcementAt(i, a) != null) {
        has.add("A");
      }
      if (announcementAt(i, b) != null) {
        has.add("B");
      }
      if (has.size() > 1) {
        oneSide.add(name(i));
      }
    }
    return Map.of(Check.ONE_SIDE, oneSide, Check.SAME_BYTES, SAME_BYTES_NOT_YET);
  }

  private StoredRecord announcementAt(int server, Person person) {
    StoredRecord.Key key = person.announcement();
    return node(server).context.getKadStoreManager().get(key.location(), key.signer());
  }

  private static void keep(Map<Check, List<String>> failed, Check check, List<String> findings) {
    if (!findings.isEmpty()) {
      failed.computeIfAbsent(check, c -> new ArrayList<>()).addAll(findings);
    }
  }

  private Node node(int server) {
    return servers.get(server);
  }

  private List<Node> way(int... numbers) {
    return Arrays.stream(numbers).mapToObj(this::node).toList();
  }

  /** Ten servers, each with a link to each, set up as a started node is. */
  private void startServers() throws Exception {
    for (int i = 0; i < 10; i++) {
      LinkTestNodes.Settings24 settings = new LinkTestNodes.Settings24();
      settings.own = nodes.speakers.node();
      Node node = nodes.node(settings);
      OutboundStore store = OutboundStore.inMemory();
      OutboundService mailboxes = new OutboundService(store, node.context);
      mailboxes.setOhRegisteredListener(
          ohId -> OhAnnounceJob.announceNewRegistration(node.context, ohId));
      node.context.setOutboundService(mailboxes);
      node.context.setSuiteRegistry(TestPolicies.SUITES);
      node.context.setNodePolicy(
          TestNodePolicies.of(
              new TestPolicies(TestRoots.TESTNET).service(1, new MemoryPolicyStore())));
      servers.add(node);
      stores.add(store);
    }
    for (int i = 0; i < servers.size(); i++) {
      for (int j = i + 1; j < servers.size(); j++) {
        node(i).awaitDialed(node(i).dial(node(j)));
        integrate(node(i), node(j));
        integrate(node(j), node(i));
      }
    }
    awaitQuiet();
    for (int i = 0; i < servers.size(); i++) {
      record(i);
    }
  }

  private static void integrate(Node node, Node other) {
    await(() -> node.links.servicePeers().node(other.speaker.fingerprint()).isPresent());
    node.links.servicePeers().node(other.speaker.fingerprint()).orElseThrow().connectedSince -=
        60_000;
  }

  /** Puts the recorder in front of every command handler of a server and behind its layers. */
  private void record(int server) throws Exception {
    Node node = node(server);
    node.context.setOpenedLayers(
        layer -> seen.add(new Seen(name(server), Kind.OPENED, null, layer.clone())));
    CommandDispatcherV24 commands = node.links.commands();
    Map<?, ?> rows = Map.copyOf((Map<?, ?>) field(commands, "rows"));
    Set<CommandV24> wrapped =
        betweenNodes(rows.keySet().stream().map(CommandV24.class::cast).toList());
    recorded.add(wrapped);
    EnumSet<CommandV24> every = betweenNodes(EnumSet.allOf(CommandV24.class));
    every.removeAll(NOT_HANDLED);
    assertThat(wrapped).isEqualTo(every);
    for (Map.Entry<?, ?> row : rows.entrySet()) {
      CommandDispatcherV24.Handler handler =
          (CommandDispatcherV24.Handler) part(row.getValue(), "handler");
      commands.register(
          (CommandV24) row.getKey(),
          (Message) part(row.getValue(), "body"),
          request -> {
            byte[] body = recorded((CommandV24) row.getKey(), request.body());
            String from = phoneLinks.get(request.link());
            if (request.link().node() != null) {
              from = name(serverOf(request.link()));
              seen.add(new Seen(from, Kind.OUT, name(server), body));
            }
            seen.add(new Seen(name(server), Kind.IN, from, body));
            if (row.getKey() == CommandV24.FLASCHENPOST_V2) {
              copies.add(() -> handle(handler, request));
            }
            handler.handle(request);
          });
    }
  }

  /**
   * The bytes of a command as recorded. Those of the DHT go out without the number of the job which
   * sent them: each node it asks gets the same one, and with what stands around it its 4 bytes can
   * reach the length that counts.
   */
  private static byte[] recorded(CommandV24 command, byte[] body) {
    try {
      return switch (command) {
        case KADEMLIA_STORE ->
            KademliaStore.parseFrom(body).toBuilder().clearJobId().build().toByteArray();
        case KADEMLIA_GET ->
            KademliaGet.parseFrom(body).toBuilder().clearJobId().build().toByteArray();
        case KADEMLIA_GET_ANSWER ->
            KademliaGetAnswer.parseFrom(body).toBuilder().clearAckId().build().toByteArray();
        default -> body;
      };
    } catch (InvalidProtocolBufferException e) {
      throw new AssertionError(e);
    }
  }

  /** Those of the commands which a node sends to a node, PING and PONG left out. */
  private static EnumSet<CommandV24> betweenNodes(Collection<CommandV24> commands) {
    EnumSet<CommandV24> between = EnumSet.noneOf(CommandV24.class);
    commands.stream()
        .filter(command -> command.allows(CommandV24.Direction.NODE))
        .filter(command -> command != CommandV24.PING && command != CommandV24.PONG)
        .forEach(between::add);
    return between;
  }

  private static void handle(
      CommandDispatcherV24.Handler handler, CommandDispatcherV24.Request request) {
    try {
      handler.handle(request);
    } catch (Exception e) {
      throw new AssertionError(e);
    }
  }

  private static String name(int server) {
    return "s" + server;
  }

  private int serverOf(LinkV24 link) {
    for (int i = 0; i < servers.size(); i++) {
      if (node(i).speaker.fingerprint().equals(link.node())) {
        return i;
      }
    }
    throw new AssertionError("unknown node");
  }

  /** Two phones: one at the server with the mailbox, one at the server the person sends through. */
  private Person person(String name, int home, int entry) throws Exception {
    LightClientV24 mailbox = phone(name + " mailbox", home);
    LightClientV24 sending = phone(name + " sending", entry);
    assertThat(mailbox.register()).isEqualTo(Status.OK);
    assertThat(mailbox.subscribe()).isEqualTo(Status.OK);
    return new Person(mailbox, sending);
  }

  private LightClientV24 phone(String name, int server) throws Exception {
    LightClientV24 client = new LightClientV24(nodes, node(server), NodeId.generateWithSimpleKey());
    phones.add(new Phone(name, server, client));
    await(
        () ->
            node(server).established().stream()
                .anyMatch(
                    link ->
                        link.node() == null
                            && link.answerPeer() != null
                            && !phoneLinks.containsKey(link)));
    node(server).established().stream()
        .filter(link -> link.node() == null)
        .forEach(link -> phoneLinks.putIfAbsent(link, name));
    return client;
  }

  private List<MailItem> mailbox(int server, OhId ohId) {
    return stores.get(server).mailbox().fetchMessages(ohId, 1000, 0);
  }

  private int items(Person person) {
    int count = 0;
    for (int i = 0; i < servers.size(); i++) {
      count += mailbox(i, person.mailbox().ohId()).size();
    }
    return count;
  }

  /** Whether an item in the mailbox holds the record; an answer may also be "no record". */
  private boolean hasRecord(Person person, DhtRecordV24 record) {
    String wanted = new String(record.toProto().toByteArray(), StandardCharsets.ISO_8859_1);
    for (int i = 0; i < servers.size(); i++) {
      for (MailItem item : mailbox(i, person.mailbox().ohId())) {
        if (item.getPayload().toString(StandardCharsets.ISO_8859_1).contains(wanted)) {
          return true;
        }
      }
    }
    return false;
  }

  private void awaitItems(Person a, int ofA, Person b, int ofB) {
    await(() -> items(a) >= ofA && items(b) >= ofB);
  }

  /** What the recorder has, with what went to the phones and what lies in the mailboxes. */
  private List<Seen> records() throws Exception {
    List<Seen> records = new ArrayList<>();
    for (Phone phone : phones) {
      phone.client().commandsUntilPong();
      for (byte[] body : phone.client().received) {
        records.add(new Seen(name(phone.server()), Kind.OUT, phone.name(), body));
      }
    }
    for (int i = 0; i < servers.size(); i++) {
      for (OhId ohId :
          stores.get(i).handles().listActiveOhIds(0, true, node(i).context.getOwnNodeId())) {
        records.add(new Seen(name(i), Kind.STORED, null, ohId.toBytes()));
        for (MailItem item : mailbox(i, ohId)) {
          records.add(new Seen(name(i), Kind.STORED, null, item.toByteArray()));
        }
      }
    }
    records.addAll(seen);
    return records;
  }

  /** What is the same at several servers by nature: who they are and what is published. */
  private List<byte[]> allowed(DhtRecordV24 published, Person... persons) {
    List<byte[]> allowed = new ArrayList<>(ViewSenderV24.published(published));
    for (Person person : persons) {
      DhtRecordV24 announced = null;
      for (int i = 0; i < servers.size() && announced == null; i++) {
        announced = (DhtRecordV24) announcementAt(i, person);
      }
      allowed.addAll(ViewSenderV24.published(Objects.requireNonNull(announced, "announcement")));
    }
    for (Node server : servers) {
      allowed.add(server.speaker.fingerprint().bytes());
      allowed.add(server.context.getOwnNodeId().getBytes());
      allowed.add(ViewSenderV24.key(server));
    }
    return allowed;
  }

  /**
   * Waits until nothing is under way between the servers: no job is left, and twice in a row a PING
   * has gone over every link and back without anything new being recorded.
   */
  private void awaitQuiet() {
    for (int quiet = 0; quiet < 2; ) {
      int before = seen.size();
      await(() -> servers.stream().allMatch(ServersSeeOneSideTest::noJob));
      Map<LinkV24, Long> pongs = new HashMap<>();
      for (Node server : servers) {
        for (LinkV24 link : server.established()) {
          if (link.node() != null) {
            pongs.put(link, link.pongsReceived());
            link.send(CommandV24.PING.type(), new byte[0]);
          }
        }
      }
      pongs.forEach((link, count) -> await(() -> link.pongsReceived() > count));
      servers.forEach(s -> s.established().forEach(l -> await(() -> LinkTestNodes.idle(l))));
      quiet =
          seen.size() == before && servers.stream().allMatch(ServersSeeOneSideTest::noJob)
              ? quiet + 1
              : 0;
    }
  }

  private static boolean noJob(Node server) {
    Object registry = server.context.getJobRegistry();
    try {
      Lock lock = (Lock) field(registry, "lock");
      lock.lock();
      try {
        return ((Map<?, ?>) field(registry, "runningJobs")).isEmpty();
      } finally {
        lock.unlock();
      }
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    }
  }

  private static Object field(Object of, String name) throws ReflectiveOperationException {
    Field field = of.getClass().getDeclaredField(name);
    field.setAccessible(true);
    return field.get(of);
  }

  private static Object part(Object record, String name) throws ReflectiveOperationException {
    Method method = record.getClass().getDeclaredMethod(name);
    method.setAccessible(true);
    return method.invoke(record);
  }
}
