package com.red.ohc.index;

import java.util.function.BiFunction;

/** Reusable identity key and conditional-removal function for the CHM-backed index. */
public final class IdentityProbe extends Entry implements BiFunction<Entry, Entry, Entry> {
  private long targetAddress;
  private int targetHash;
  private boolean removed;

  public IdentityProbe() {
    super(0L, 0, 0L);
  }

  void target(long nativeKeyAddress, int keyHash) {
    targetAddress = nativeKeyAddress;
    targetHash = keyHash;
    removed = false;
  }

  void expect(Entry entry) {
    target(entry.nativeKeyAddress, entry.hashCode());
  }

  boolean removed() {
    return removed;
  }

  @Override
  public int hashCode() {
    return targetHash;
  }

  @Override
  public boolean equals(Object other) {
    return targetAddress != 0L
        && other instanceof Entry
        && ((Entry) other).nativeKeyAddress == targetAddress;
  }

  @Override
  public Entry apply(Entry ignoredKey, Entry current) {
    if (current != null && current.nativeKeyAddress == targetAddress) {
      removed = true;
      return null;
    }
    return current;
  }
}
