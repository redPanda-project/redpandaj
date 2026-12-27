package im.redpanda.crypto.identity;

/** Port: the current time, which bundles are judged by. */
public interface UnixClock {

  /** Seconds since 1970, not negative. */
  long unixSeconds();
}
