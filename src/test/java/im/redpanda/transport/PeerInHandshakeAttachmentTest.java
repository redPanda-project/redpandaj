package im.redpanda.transport;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.ServerContext;
import java.io.IOException;
import java.nio.channels.SelectableChannel;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.SocketChannel;
import java.nio.channels.spi.AbstractSelectableChannel;
import java.nio.channels.spi.AbstractSelector;
import java.nio.channels.spi.SelectorProvider;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** The selector thread must never see a key of a handshake without its attachment. */
class PeerInHandshakeAttachmentTest {

  @RegisterExtension final ClosedHandlers handlers = new ClosedHandlers();

  private final ConnectionHandler handler =
      handlers.add(new ConnectionHandler(new ServerContext(), false));

  @Test
  void addConnection_registersTheChannelWithTheHandshakeAsAttachment() throws Exception {
    Selector original = handler.selector;
    RecordingSelector recording = new RecordingSelector();
    SocketChannel channel = SocketChannel.open();
    PeerInHandshake handshake =
        new PeerInHandshake("127.0.0.1", new Peer("127.0.0.1", 1234), channel);
    handler.selector = recording;
    try {
      assertThat(handshake.addConnection(handler, false)).isTrue();

      assertThat(recording.attachmentAtRegister.get())
          .as("attachment at the moment of registration")
          .isSameAs(handshake);
      assertThat(handshake.getKey()).isNotNull();
    } finally {
      handler.selector = original;
      channel.close();
    }
  }

  /** Records the attachment that {@code register} is given; the key itself does nothing. */
  private static final class RecordingSelector extends AbstractSelector {
    final AtomicReference<Object> attachmentAtRegister = new AtomicReference<>();

    RecordingSelector() {
      super(SelectorProvider.provider());
    }

    @Override
    protected SelectionKey register(AbstractSelectableChannel ch, int ops, Object att) {
      attachmentAtRegister.set(att);
      return new StubKey(ch, this, att);
    }

    @Override
    protected void implCloseSelector() {}

    @Override
    public Set<SelectionKey> keys() {
      return Set.of();
    }

    @Override
    public Set<SelectionKey> selectedKeys() {
      return Set.of();
    }

    @Override
    public int selectNow() {
      return 0;
    }

    @Override
    public int select(long timeout) {
      return 0;
    }

    @Override
    public int select() throws IOException {
      return 0;
    }

    @Override
    public Selector wakeup() {
      return this;
    }
  }

  private static final class StubKey extends SelectionKey {
    private final SelectableChannel channel;
    private final Selector selector;
    private boolean valid = true;

    StubKey(SelectableChannel channel, Selector selector, Object att) {
      this.channel = channel;
      this.selector = selector;
      attach(att);
    }

    @Override
    public SelectableChannel channel() {
      return channel;
    }

    @Override
    public Selector selector() {
      return selector;
    }

    @Override
    public boolean isValid() {
      return valid;
    }

    @Override
    public void cancel() {
      valid = false;
    }

    @Override
    public int interestOps() {
      return 0;
    }

    @Override
    public SelectionKey interestOps(int ops) {
      return this;
    }

    @Override
    public int readyOps() {
      return 0;
    }
  }
}
