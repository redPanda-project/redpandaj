package im.redpanda.ops.driver;

import im.redpanda.core.Server;
import im.redpanda.core.ServerContext;
import im.redpanda.ops.Log;
import im.redpanda.ops.Settings;
import im.redpanda.routing.PeerPerformanceTestGarlicMessageJob;
import im.redpanda.routing.RoutingDrops;
import im.redpanda.routing.graph.GraphAdjacentMatrixPrinter;
import im.redpanda.routing.graph.Node;
import im.redpanda.transport.ByteBufferPool;
import im.redpanda.transport.Peer;
import im.redpanda.transport.PeerList;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.UnsupportedEncodingException;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;

public class ListenConsole extends Thread {
  private final PeerList peerList;
  private final ServerContext serverContext;

  public ListenConsole(ServerContext serverContext) {
    this.peerList = serverContext.getPeerList();
    this.serverContext = serverContext;
  }

  @Override
  public void run() {
    try {
      listen();
    } catch (UnsupportedEncodingException e) {
      e.printStackTrace();
    } catch (IOException e) {
      e.printStackTrace();
    }
  }

  private void listen() throws IOException {

    InputStreamReader inputStreamReader = new InputStreamReader(System.in, StandardCharsets.UTF_8);
    BufferedReader bufferedReader = new BufferedReader(inputStreamReader);

    while (!Server.isShuttingDown()) {

      String readLine = bufferedReader.readLine();

      if (readLine == null) {
        // stdin is closed (e.g. running headless under systemd) — no console available.
        System.out.println("stdin closed, disabling interactive console");
        return;
      }

      if (peerList.size() == 0) {
        System.out.println("no peers..., set log level to 400");
        Log.LEVEL = 400;
        continue;
      }

      if (readLine.equals("")) {

        System.out.println(
            "Status listenPort: "
                + serverContext.getPort()
                + " node id: "
                + serverContext.getOwnNodeId()
                + "\n");

        int actCons = 0;

        // T115: sort and snapshot each take the list's lock themselves; the table below is
        // printed without holding it, which also keeps System.out out of the locked section.
        try {
          peerList.sortByPriority();
        } catch (IllegalArgumentException e) {
          // "Comparison method violates its general contract": Peer.getPriority() reads mutable
          // state, so a concurrent change can make TimSort bail out. OutboundHandler skips its
          // round on this; here the table is simply printed in whatever order the list is in --
          // letting it out would kill the console thread and with it the shutdown command below.
          System.out.println("could not sort the peer list, printing it unsorted: " + e);
        }
        List<Peer> list = peerList.snapshot();
        {
          System.out.format(
              "%40s %18s %12s %12s %7s %8s %10s %10s %10s %8s %10s %10s %10s\n",
              "[IP]:PORT",
              "node id",
              "last answer",
              "connected",
              "retries",
              "ping",
              "loaded Msg",
              "bytes out",
              "bytes in",
              "bad Msg",
              "ToSyncM",
              "RSM",
              "Rating");
          for (Peer peer : list) {

            if (peer.isConnected()) {
              actCons++;
            }

            System.out.print(peer.consoleStatusRow());
          }

          // System.out.format("%12s %25s %12s %12s\n", "ID", "Last Seen", "SyncedMsgs",
          // "ToSync");

          System.out.println(
              "Connected to "
                  + actCons
                  + " peers. (NAT type: "
                  + (Settings.NAT_OPEN ? "open" : "closed")
                  + ")");
          System.out.println(
              "Traffic: "
                  + Server.getInBytes() / 1024.
                  + " kb / "
                  + Server.getOutBytes() / 1024.
                  + " kb.");

          if (serverContext.isProtocol24()) {
            System.out.println("Dropped: " + RoutingDrops.summary(serverContext));
          }

          // System.out.println("Services last run: ConnectionHandler: " +
          // (System.currentTimeMillis() - ConnectionHandler.lastRun) + "
          // MessageDownloader: " + (System.currentTimeMillis() -
          // MessageDownloader.lastRun) + " MessageVerifierHsqlDb: " +
          // (System.currentTimeMillis() - MessageVerifierHsqlDb.lastRun));
          // System.out.println("Livetime socketio connections: " +
          // Stats.getSocketioConnectionsLiveTime());

          System.out.println("KadStore entries: ");
          serverContext.getKadStoreManager().printStatus();

          System.out.println("NodeStore blacklist: ");
          serverContext.getNodeStore().printBlacklist();
        }

        if (serverContext.getNodeStore() != null) {
          System.out.println(
              String.format(
                  "Current Network Graph with weights representing the performance for garlic routing with %s edges.",
                  serverContext.getNodeStore().getNodeGraph().edgeSet().size()));
          for (Node node : serverContext.getNodeStore().getNodeGraph().vertexSet()) {
            System.out.print(node.toString() + ", ");
          }
          System.out.println();
          GraphAdjacentMatrixPrinter.printGraph(serverContext.getNodeStore().getNodeGraph());
          System.out.println(
              "Test success rate: "
                  + PeerPerformanceTestGarlicMessageJob.getSuccessRate(serverContext)
                  + " success: "
                  + PeerPerformanceTestGarlicMessageJob.getCountSuccess(serverContext)
                  + " failed: "
                  + PeerPerformanceTestGarlicMessageJob.getCountFailed(serverContext));
        }

      } else if (readLine.equals("ll")) {
        System.out.println("New Log Level:");
        String readLine2 = bufferedReader.readLine();
        try {
          Log.LEVEL = Integer.parseInt(readLine2);
        } catch (NumberFormatException e) {
          e.printStackTrace();
        }
      } else if (readLine.equals("b")) {
        System.out.println("resetting NodeStore blacklist");
        serverContext.getNodeStore().clearNodeBlacklist();
      } else if (readLine.equals("t")) {
        ThreadMXBean bean = ManagementFactory.getThreadMXBean();
        ThreadInfo[] ti = bean.getThreadInfo(bean.getAllThreadIds(), true, true);

        for (ThreadInfo i : ti) {
          if (i.getLockInfo() == null) {
            continue;
          }

          for (StackTraceElement e : i.getStackTrace()) {
            System.out.println(e);
          }
        }
      } else if (readLine.equals("e")) {
        Server.shutdown(serverContext);
        System.exit(0);
      } else if (readLine.equals("cg")) {
        serverContext.getNodeStore().clearGraph();
        System.out.println("cleared node graph");
      } else if (readLine.equals("c")) {
        System.out.println("closing all connections...");

        // T87: snapshot under the lock, disconnect without it. Peer.disconnect() takes that peer's
        // writeBufferLock (Peer:215) and closes the socket, so doing it under the peer list lock
        // is the exact order PeerList's javadoc forbids and the same ABBA pair against
        // ConnectionHandler.setupConnection(). Unreachable today only because systemd gives this
        // thread /dev/null on stdin — which is a reason to fix it, not to keep it. The try/finally
        // matters independently: a throw out of disconnect() used to leak the write lock forever.
        List<Peer> peersToDisconnect = peerList.snapshot();
        for (Peer peer : peersToDisconnect) {
          peer.disconnect("disconnect by user");
        }

      } else if (readLine.equals("alloc")) {
        System.out.println("allocating buffers by pool");

        ByteBuffer allocated = ByteBufferPool.borrowObject(1024 * 1024 * 4);
        if (allocated == null) {
          // TD186: returnObject() reads capacity() straight off the argument, so a failed
          // borrow NPEd this diagnostic console command.
          System.out.println("the pool could not hand out a buffer");
        } else {
          ByteBufferPool.returnObject(allocated);
        }

      } else if (readLine.equals("a")) {
        System.out.println("add ip:port");

        String readLine2 = bufferedReader.readLine();
        String[] split = readLine2.split(":");
        try {
          int port = Integer.parseInt(split[1]);
          peerList.add(new Peer(split[0], port));
        } catch (NumberFormatException e) {
          e.printStackTrace();
        }
      }
    }
  }
}
