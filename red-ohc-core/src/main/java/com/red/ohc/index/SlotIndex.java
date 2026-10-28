package com.red.ohc.index;

import java.util.Collection;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;

/** Internal operations required by the cache's authoritative slot index. */
public interface SlotIndex {
  Entry get(Object key);

  Entry getByAddress(long nativeKeyAddress, int keyHash);

  Entry putIfAbsent(Entry entry);

  Entry compute(Entry key, BiFunction<? super Entry, ? super Entry, ? extends Entry> remapping);

  boolean removeIfPresent(Entry expected);

  boolean removeByIdentity(long nativeKeyAddress, int keyHash);

  Collection<Entry> values();

  Set<Entry> keySet();

  void forEach(BiConsumer<? super Entry, ? super Entry> action);

  Iterator<Map.Entry<Entry, Entry>> entryIterator();

  long mappingCount();

  boolean isEmpty();

  void clear();

  /** Test-only access to the backing map for CHM fault injection and architecture checks. */
  ConcurrentHashMap<Entry, Entry> backingMapForTest();
}
