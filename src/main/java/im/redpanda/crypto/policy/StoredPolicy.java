package im.redpanda.crypto.policy;

/** What became of the stored policy when it was last read, for the log line of the node. */
public enum StoredPolicy {
  /** Nothing is stored. */
  NONE,
  /** The stored policy is in effect. */
  IN_USE,
  /** Older than the policy in effect, which stays. */
  OUTDATED,
  /** Not acceptable to this build; ignored and left where it is. */
  REJECTED,
  /** It could not be read. */
  UNREADABLE
}
