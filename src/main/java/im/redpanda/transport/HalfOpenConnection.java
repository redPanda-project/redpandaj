package im.redpanda.transport;

/**
 * An inbound connection that is not authenticated yet and holds a slot in the cap on half-open
 * handshakes: a {@link PeerInHandshake} (protocol 23) or a {@link LinkV24} (protocol 24). One cap
 * counts both.
 */
interface HalfOpenConnection {}
