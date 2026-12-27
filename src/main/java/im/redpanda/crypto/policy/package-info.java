/**
 * The root-signed crypto policy (spec sections 6 to 8): what a build knows about its root and the
 * rules that decide which suites and signature sets a node uses, and the update statements the same
 * root signs. Depends on the ports, the registry and the wire schema only; ids come from the
 * registry or a codec, never from a literal.
 */
package im.redpanda.crypto.policy;
