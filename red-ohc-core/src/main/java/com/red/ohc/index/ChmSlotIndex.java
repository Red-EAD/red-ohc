package com.red.ohc.index;

import java.util.Collection;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;

/** Slot-index adapter backed by the current authoritative JDK CHM. */
public final class ChmSlotIndex implements SlotIndex {
  private final ConcurrentHashMap<Entry, Entry> mappings;
  private final ThreadLocal<IdentityProbe> identityProbes =
      ThreadLocal.withInitial(IdentityProbe::new);

  public ChmSlotIndex(ConcurrentHashMap<Entry, Entry> mappings) {
    if (mappings == null) {
      throw new NullPointerException("mappings");
    }
    this.mappings = mappings;
  }

  @Override
  public Entry get(Object key) {
    return mappings.get(key);
  }

  @Override
  public Entry getByAddress(long nativeKeyAddress, int keyHash) {
    if (nativeKeyAddress == 0L) {
      return null;
    }
    IdentityProbe probe = identityProbes.get();
    probe.target(nativeKeyAddress, keyHash);
    return mappings.get(probe);
  }

  @Override
  public Entry putIfAbsent(Entry entry) {
    return mappings.putIfAbsent(entry, entry);
  }

  @Override
  public Entry compute(
      Entry key, BiFunction<? super Entry, ? super Entry, ? extends Entry> remapping) {
    return mappings.compute(key, remapping);
  }

  @Override
  public boolean removeIfPresent(Entry expected) {
    if (expected == null) {
      throw new NullPointerException("expected");
    }
    IdentityProbe probe = identityProbes.get();
    probe.expect(expected);
    mappings.computeIfPresent(expected, probe);
    return probe.removed();
  }

  @Override
  public boolean removeByIdentity(long nativeKeyAddress, int keyHash) {
    if (nativeKeyAddress == 0L) {
      return false;
    }
    IdentityProbe probe = identityProbes.get();
    probe.target(nativeKeyAddress, keyHash);
    mappings.computeIfPresent(probe, probe);
    return probe.removed();
  }

  @Override
  public Collection<Entry> values() {
    return mappings.values();
  }

  @Override
  public Set<Entry> keySet() {
    return mappings.keySet();
  }

  @Override
  public void forEach(BiConsumer<? super Entry, ? super Entry> action) {
    mappings.forEach(action);
  }

  @Override
  public Iterator<Map.Entry<Entry, Entry>> entryIterator() {
    return mappings.entrySet().iterator();
  }

  @Override
  public long mappingCount() {
    return mappings.mappingCount();
  }

  @Override
  public boolean isEmpty() {
    return mappings.isEmpty();
  }

  @Override
  public void clear() {
    mappings.clear();
  }

  @Override
  public ConcurrentHashMap<Entry, Entry> backingMapForTest() {
    return mappings;
  }
}
