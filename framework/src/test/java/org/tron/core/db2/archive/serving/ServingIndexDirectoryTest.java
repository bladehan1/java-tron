package org.tron.core.db2.archive.serving;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.tron.core.db2.archive.serving.ServingIndexStoreTest.blocks;
import static org.tron.core.db2.archive.serving.ServingIndexStoreTest.hash;
import static org.tron.core.db2.archive.serving.ServingIndexStoreTest.key;
import static org.tron.core.db2.archive.serving.ServingIndexStoreTest.plan;

import java.io.IOException;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.tron.core.db2.archive.ArchivePersistenceException;
import org.tron.core.db2.archive.BlockReverseDiff;
import org.tron.core.db2.archive.history.codec.BlockHistoryCodec;
import org.tron.core.db2.archive.serving.PersistentServingKeyIndexGeneration.ExactKey;
import org.tron.core.db2.archive.serving.format.ServingIndexKeyCodec;
import org.tron.core.db2.archive.serving.format.ServingIndexRecordCodec;
import org.tron.core.db2.archive.serving.format.ServingIndexRecordCodec.PageDescriptor;
import org.tron.core.db2.archive.serving.index.ServingIndexIncrementalPlan;
import org.tron.core.db2.archive.serving.status.ServingFailure.Reason;
import org.tron.core.db2.archive.serving.status.ServingFailure.ServingFaultException;
import org.tron.core.db2.archive.storage.index.ArchiveIndexStorage;
import org.tron.core.db2.archive.storage.index.IndexStorageTestSupport;
import org.tron.core.db2.stateroot.format.PathStateStoreManifest.Engine;

public class ServingIndexDirectoryTest {
  private static final long B0 = 101;
  // Consecutive heights from B0 fill the first byte-budgeted page with exactly 4074
  // entries: restart anchors cost two bytes from the second segment on, and appends
  // stop once the encoded data area passes the Geth-style estimate.
  private static final int FIRST_PAGE_ENTRIES = 4074;

  @Rule
  public final TemporaryFolder temporaryFolder = new TemporaryFolder();

  @Test
  public void pagedKeyHasItsDirectoryFromTheFirstPage() throws Exception {
    Path directory = temporaryFolder.newFolder().toPath().resolve("single-v1");
    byte[] directoryKey = ServingIndexKeyCodec.keyPageDirectoryKey("code", key(0));
    try (ServingIndexStore store = open(directory)) {
      store.commit(plan(store, blocks(B0, 5, 1)), false);
      try (ArchiveIndexStorage.Reader snapshot = store.snapshot();
          PersistentServingKeyIndexGeneration current = view(directory, snapshot)) {
        assertEquals(3, snapshot.get(ServingIndexKeyCodec.keyMetaKey("code", key(0)))[0]);
        List<PageDescriptor> pages = ServingIndexRecordCodec.decodePageDirectory(
            snapshot.get(directoryKey), 5, B0 + 4);
        assertEquals(1, pages.size());
        assertEquals(5, pages.get(0).entries());
        assertEquals(B0 + 4, pages.get(0).maxEpoch());
        assertEquals(0, pages.get(0).pageId());
        for (long target = B0 - 1; target <= B0 + 4; target++) {
          OptionalLong expected = target == B0 + 4 ? OptionalLong.empty()
              : OptionalLong.of(target + 1);
          assertEquals(expected, current.firstChangeAfter("code", key(0), target, B0 + 4));
        }
      }
    }
    // A directory-required KeyMeta must never silently fall back after directory loss.
    try (ArchiveIndexStorage.Writer writer = ArchiveIndexStorage.openWriter(
        directory.resolve("keys"), Engine.ROCKSDB)) {
      writer.write(Collections.singletonList(ArchiveIndexStorage.delete(directoryKey)), true);
    }
    try (ServingIndexStore store = open(directory);
         ArchiveIndexStorage.Reader snapshot = store.snapshot();
         PersistentServingKeyIndexGeneration current = view(directory, snapshot)) {
      assertThrows(ArchivePersistenceException.class,
          () -> current.firstChangeAfter("code", key(0), B0, B0 + 4));
    }
  }

  @Test
  public void pagesRollOnEncodedBytesAndTheDirectoryTracksRealDimensions() throws Exception {
    Path directory = temporaryFolder.newFolder().toPath().resolve("single-v1");
    byte[] directoryKey = ServingIndexKeyCodec.keyPageDirectoryKey("code", key(0));
    try (ServingIndexStore store = open(directory)) {
      store.commit(plan(store, blocks(B0, 5000, 1)), false);
      try (ArchiveIndexStorage.Reader snapshot = store.snapshot();
           PersistentServingKeyIndexGeneration current = view(directory, snapshot)) {
        List<PageDescriptor> pages = ServingIndexRecordCodec.decodePageDirectory(
            snapshot.get(directoryKey), 5000, B0 + 4999);
        assertEquals(2, pages.size());
        assertEquals(FIRST_PAGE_ENTRIES, pages.get(0).entries());
        assertEquals(5000 - FIRST_PAGE_ENTRIES, pages.get(1).entries());
        assertEquals(B0 + FIRST_PAGE_ENTRIES - 1, pages.get(0).maxEpoch());
        assertEquals(B0 + 4999, pages.get(1).maxEpoch());
        assertEquals(2, current.inspectStatistics().getStores().get("code").getPageCount());
        for (long target = B0 - 1; target <= B0 + 4999; target++) {
          OptionalLong expected = target == B0 + 4999 ? OptionalLong.empty()
              : OptionalLong.of(target + 1);
          assertEquals(expected, current.firstChangeAfter("code", key(0), target, B0 + 4999));
        }
      }
    }
  }

  @Test
  public void appendsToAFullTailKeepItAndStartTheNextPage() throws Exception {
    Path directory = temporaryFolder.newFolder().toPath().resolve("single-v1");
    byte[] directoryKey = ServingIndexKeyCodec.keyPageDirectoryKey("code", key(0));
    byte[] fullPage;
    try (ServingIndexStore store = open(directory)) {
      store.commit(plan(store, blocks(B0, FIRST_PAGE_ENTRIES, 1)), false);
      try (ArchiveIndexStorage.Reader oldSnapshot = store.snapshot();
           PersistentServingKeyIndexGeneration old = view(directory, oldSnapshot)) {
        fullPage = oldSnapshot.get(ServingIndexKeyCodec.keyPageKey("code", key(0), 0));
        List<PageDescriptor> oldPages = ServingIndexRecordCodec.decodePageDirectory(
            oldSnapshot.get(directoryKey), FIRST_PAGE_ENTRIES, B0 + FIRST_PAGE_ENTRIES - 1);
        assertEquals(1, oldPages.size());
        store.commit(plan(store, blocks(B0 + FIRST_PAGE_ENTRIES, 1, 1)), false);
        // The pre-append snapshot still answers from its own single-page directory.
        assertEquals(OptionalLong.of(B0 + FIRST_PAGE_ENTRIES - 1),
            old.firstChangeAfter("code", key(0), B0 + FIRST_PAGE_ENTRIES - 2,
                B0 + FIRST_PAGE_ENTRIES - 1));
        try (ArchiveIndexStorage.Reader snapshot = store.snapshot();
             PersistentServingKeyIndexGeneration current = view(directory, snapshot)) {
          // The full page is immutable: identical bytes, and no rewrite was needed.
          assertArrayEquals(fullPage,
              snapshot.get(ServingIndexKeyCodec.keyPageKey("code", key(0), 0)));
          List<PageDescriptor> pages = ServingIndexRecordCodec.decodePageDirectory(
              snapshot.get(directoryKey), FIRST_PAGE_ENTRIES + 1, B0 + FIRST_PAGE_ENTRIES);
          assertEquals(2, pages.size());
          assertEquals(FIRST_PAGE_ENTRIES, pages.get(0).entries());
          assertEquals(1, pages.get(1).entries());
          assertEquals(B0 + FIRST_PAGE_ENTRIES, pages.get(1).maxEpoch());
          assertEquals(OptionalLong.of(B0 + FIRST_PAGE_ENTRIES),
              current.firstChangeAfter("code", key(0), B0 + FIRST_PAGE_ENTRIES - 1,
                  B0 + FIRST_PAGE_ENTRIES));
          assertEquals(2, current.inspectStatistics().getStores().get("code").getPageCount());
        }
      }
    }
  }

  @Test
  public void batchingNeverChangesThePersistedBytes() throws Exception {
    Path whole = temporaryFolder.newFolder().toPath().resolve("single-v1");
    Path split = temporaryFolder.newFolder().toPath().resolve("single-v1");
    try (ServingIndexStore store = open(whole)) {
      store.commit(plan(store, blocks(B0, 5000, 1)), false);
    }
    try (ServingIndexStore store = open(split)) {
      for (int start = 0; start < 5000; start += 50) {
        store.commit(plan(store, blocks(B0 + start, 50, 1)), false);
      }
      assertEquals(B0 + 4999, store.indexedThrough());
    }
    try (ServingIndexStore wholeStore = open(whole);
         ServingIndexStore splitStore = open(split);
         ArchiveIndexStorage.Reader wholeSnapshot = wholeStore.snapshot();
         ArchiveIndexStorage.Reader splitSnapshot = splitStore.snapshot()) {
      assertArrayEquals(wholeSnapshot.get(ServingIndexKeyCodec.keyPageKey("code", key(0), 0)),
          splitSnapshot.get(ServingIndexKeyCodec.keyPageKey("code", key(0), 0)));
      assertArrayEquals(wholeSnapshot.get(ServingIndexKeyCodec.keyPageKey("code", key(0), 1)),
          splitSnapshot.get(ServingIndexKeyCodec.keyPageKey("code", key(0), 1)));
      assertArrayEquals(
          wholeSnapshot.get(ServingIndexKeyCodec.keyPageDirectoryKey("code", key(0))),
          splitSnapshot.get(ServingIndexKeyCodec.keyPageDirectoryKey("code", key(0))));
      assertArrayEquals(wholeSnapshot.get(ServingIndexKeyCodec.keyMetaKey("code", key(0))),
          splitSnapshot.get(ServingIndexKeyCodec.keyMetaKey("code", key(0))));
    }
    assertEquals(0, IndexStorageTestSupport.openReferenceCount(whole.resolve("keys"),
        Engine.ROCKSDB));
    assertEquals(0, IndexStorageTestSupport.openReferenceCount(split.resolve("keys"),
        Engine.ROCKSDB));
  }

  @Test
  public void replayRejectsMissingDirectoryInAlreadyWrittenFlushGroup() throws Exception {
    Path directory = temporaryFolder.newFolder().toPath().resolve("single-v1");
    ServingIndexStore.GroupedAppend replay = commitInterruptedBlock(directory);
    byte[] residueDirectory = firstDirectory(directory);
    assertNotNull(residueDirectory);
    try (ArchiveIndexStorage.Writer writer = ArchiveIndexStorage.openWriter(
        directory.resolve("keys"), Engine.ROCKSDB)) {
      writer.write(Collections.singletonList(ArchiveIndexStorage.delete(residueDirectory)), true);
    }
    try (ServingIndexStore store = open(directory)) {
      ServingIndexStore.FlushIntent intent = store.pendingFlushIntent();
      assertNotNull(intent);
      assertThrows(ArchivePersistenceException.class,
          () -> store.recoverFlush(replay, intent, 1));
      assertEquals(B0 + 1023, store.indexedThrough());
    }
  }

  @Test
  public void recoveryKeepsDirectoryPagesAndMetadataAtomic() throws Exception {
    Path directory = temporaryFolder.newFolder().toPath().resolve("single-v1");
    ServingIndexStore.GroupedAppend replay = commitInterruptedBlock(directory);
    try (ServingIndexStore store = open(directory)) {
      ServingIndexStore.FlushIntent intent = store.pendingFlushIntent();
      assertNotNull(intent);
      store.recoverFlush(replay, intent, 1);
      assertEquals(B0 + 1024, store.indexedThrough());
      assertNull(store.pendingFlushIntent());
      try (ArchiveIndexStorage.Reader snapshot = store.snapshot();
           PersistentServingKeyIndexGeneration current = view(directory, snapshot)) {
        for (int index = 0; index < 80; index++) {
          assertEquals(OptionalLong.of(B0 + 1024), current.firstChangeAfter("code", key(index),
              B0 + 1023, B0 + 1024));
        }
      }
    }
  }

  @Test
  public void fixedPageIndexIsRejectedBeforeStateMaintenance() throws Exception {
    Path directory = temporaryFolder.newFolder().toPath().resolve("single-v1");
    try (ServingIndexStore store = open(directory)) {
      store.commit(plan(store, blocks(B0, 5, 2)), false);
    }
    // A PR #55 database has no state record yet; open would add one as maintenance. The
    // legacy KeyMeta sorts behind a V2 directory key, so an early exit would miss it.
    try (ArchiveIndexStorage.Writer writer = ArchiveIndexStorage.openWriter(
        directory.resolve("keys"), Engine.ROCKSDB)) {
      writer.write(Arrays.asList(
          ArchiveIndexStorage.put(ServingIndexKeyCodec.keyMetaKey("code", key(1)),
              legacyPagedMetadata()),
          ArchiveIndexStorage.delete(ServingIndexStore.STATE_KEY)), true);
    }
    ServingFaultException failure = assertThrows(ServingFaultException.class,
        () -> open(directory));
    assertEquals(Reason.INDEX_INCOMPATIBLE, failure.getReason());
    // Rejected before the maintenance write; the writer opened for the check is released.
    try (ArchiveIndexStorage.Reader snapshot = ArchiveIndexStorage.openReader(
        directory.resolve("keys"), Engine.ROCKSDB)) {
      assertNull(snapshot.get(ServingIndexStore.STATE_KEY));
    }
    assertEquals(0, IndexStorageTestSupport.openReferenceCount(
        directory.resolve("keys"), Engine.ROCKSDB));
  }

  @Test
  public void cancelledCompatibilityScanClosesWriterWithoutStateMaintenance() throws Exception {
    Path directory = temporaryFolder.newFolder().toPath().resolve("single-v1");
    Path database = directory.resolve(ServingIndexStore.DATABASE);
    try (ServingIndexStore store = open(directory)) {
      store.commit(plan(store, blocks(B0, 5, 3)), false);
    }
    try (ArchiveIndexStorage.Writer writer = ArchiveIndexStorage.openWriter(
        database, Engine.ROCKSDB)) {
      writer.write(Collections.singletonList(ArchiveIndexStorage.delete(
          ServingIndexStore.STATE_KEY)), true);
    }
    AtomicInteger checksWithWriter = new AtomicInteger();
    IOException cancelled = new IOException("closing during compatibility scan");
    IOException failure = assertThrows(IOException.class, () -> ServingIndexStore.open(
        directory, Engine.ROCKSDB, B0, hash(B0 - 1), false, 1, () -> {
          if (IndexStorageTestSupport.openReferenceCount(database, Engine.ROCKSDB) > 0
              && checksWithWriter.incrementAndGet() == 2) {
            throw cancelled;
          }
        }));
    assertEquals(cancelled, failure);
    assertEquals(0, IndexStorageTestSupport.openReferenceCount(database, Engine.ROCKSDB));
    try (ArchiveIndexStorage.Reader snapshot =
        ArchiveIndexStorage.openReader(database, Engine.ROCKSDB)) {
      assertNull(snapshot.get(ServingIndexStore.STATE_KEY));
    }
    try (ServingIndexStore store = open(directory)) {
      assertEquals(B0 + 4, store.indexedThrough());
    }
  }

  @Test
  public void inlineOnlyIndexStillOpensAndAppends() throws Exception {
    Path directory = temporaryFolder.newFolder().toPath().resolve("single-v1");
    try (ServingIndexStore store = open(directory)) {
      store.commit(plan(store, blocks(B0, 3, 1)), false);
    }
    try (ServingIndexStore store = open(directory)) {
      store.commit(plan(store, blocks(B0 + 3, 1, 1)), false);
      assertEquals(B0 + 3, store.indexedThrough());
    }
  }

  @Test
  public void recoveryRejectsDirectoryEntriesThatDisagreeWithPageCounts() throws Exception {
    Path directory = temporaryFolder.newFolder().toPath().resolve("single-v1");
    // The 4000 replayed epochs roll each written key into a third page, so the verified suffix
    // spans two pages and ends far above I: recovery compares the durable suffix instead of
    // taking the single-epoch R-IDEM path.
    ServingIndexStore.GroupedAppend replay = commitInterruptedBlock(directory, 5000, 4000);
    byte[] directoryKey = firstDirectory(directory);
    List<PageDescriptor> pages;
    try (ServingIndexStore store = open(directory);
        ArchiveIndexStorage.Reader snapshot = store.snapshot()) {
      pages = new ArrayList<>(ServingIndexRecordCodec.decodePageDirectory(
          snapshot.get(directoryKey), 9000, B0 + 8999));
    }
    assertEquals(3, pages.size());
    // Move one entry between the two pages the suffix spans. The KeyMeta total still matches
    // and the concatenated epochs are unchanged, so only comparing each decoded page with
    // its own descriptor can detect the forgery.
    PageDescriptor middle = pages.get(1);
    PageDescriptor last = pages.get(2);
    pages.set(1, new PageDescriptor(middle.maxEpoch(), middle.entries() + 1, middle.pageId()));
    pages.set(2, new PageDescriptor(last.maxEpoch(), last.entries() - 1, last.pageId()));
    try (ArchiveIndexStorage.Writer writer = ArchiveIndexStorage.openWriter(
        directory.resolve("keys"), Engine.ROCKSDB)) {
      writer.write(Collections.singletonList(ArchiveIndexStorage.put(directoryKey,
          ServingIndexRecordCodec.encodePageDirectory(pages))), true);
    }
    try (ServingIndexStore store = open(directory)) {
      ServingIndexStore.FlushIntent intent = store.pendingFlushIntent();
      assertNotNull(intent);
      assertThrows(ArchivePersistenceException.class,
          () -> store.recoverFlush(replay, intent, 1));
      assertEquals(B0 + 4999, store.indexedThrough());
    }
  }

  private static byte[] legacyPagedMetadata() {
    return ServingIndexRecordCodec.encodeKeyMeta(new ServingIndexRecordCodec.KeyMetadataView() {
      @Override
      public byte mode() {
        return 2;
      }

      @Override
      public long count() {
        return 5;
      }

      @Override
      public long firstEpoch() {
        return B0;
      }

      @Override
      public long lastEpoch() {
        return B0 + 4;
      }

      @Override
      public int inlineEpochCount() {
        return 0;
      }

      @Override
      public long inlineEpoch(int index) {
        throw new IndexOutOfBoundsException();
      }
    });
  }

  /** Leaves a durable intent after the first directory-bearing data batch of one block. */
  private static ServingIndexStore.GroupedAppend commitInterruptedBlock(Path directory)
      throws IOException {
    return commitInterruptedBlock(directory, 1024, 1);
  }

  /**
   * Commits {@code prefixBlocks} blocks, then interrupts a flush of the next
   * {@code replayBlocks} blocks after its first durable data batch and returns that flush.
   */
  private static ServingIndexStore.GroupedAppend commitInterruptedBlock(Path directory,
      int prefixBlocks, int replayBlocks) throws IOException {
    try (ServingIndexStore store = open(directory)) {
      store.commit(plan(store, blocks(B0, prefixBlocks, 80)), false);
      ServingIndexStore.GroupedAppend replay =
          accumulate(store, blocks(B0 + prefixBlocks, replayBlocks, 80));
      store.setFlushFaultHook(new ServingIndexStore.FlushFaultHook() {
        @Override
        public void afterDataBatch(int index) throws IOException {
          if (index == 0) {
            throw new IOException("interrupt after first directory-bearing data batch");
          }
        }
      });
      assertThrows(IOException.class, () -> store.commit(replay, false, 1));
      assertEquals(B0 + prefixBlocks - 1, store.indexedThrough());
      return replay;
    }
  }

  @Test
  public void soloResidueOnARolledPageReplaysAndAppendsTheRemainingEpochs() throws Exception {
    Path directory = temporaryFolder.newFolder().toPath().resolve("single-v1");
    long solo = seedInterruptedSolo(directory);
    try (ServingIndexStore store = open(directory)) {
      assertEquals(solo - 1, store.indexedThrough());
      store.commit(plan(store, blocks(solo, 2, 2)), false);
    }
    try (ServingIndexStore store = open(directory);
        ArchiveIndexStorage.Reader snapshot = store.snapshot();
        PersistentServingKeyIndexGeneration current = view(directory, snapshot)) {
      assertEquals(solo + 1, store.indexedThrough());
      assertEquals(FIRST_PAGE_ENTRIES + 4, store.keyChanges());
      // The full first page stays untouched. R-IDEM keeps the durable residue on the rolled
      // page and appends only the remaining epoch to that page, not to a third one.
      List<PageDescriptor> pages = ServingIndexRecordCodec.decodePageDirectory(
          snapshot.get(ServingIndexKeyCodec.keyPageDirectoryKey("code", key(0))),
          FIRST_PAGE_ENTRIES + 2, solo + 1);
      assertEquals(2, pages.size());
      assertEquals(FIRST_PAGE_ENTRIES, pages.get(0).entries());
      assertEquals(2, pages.get(1).entries());
      for (int index = 0; index < 2; index++) {
        assertEquals(OptionalLong.of(solo),
            current.firstChangeAfter("code", key(index), solo - 1, solo + 1));
        assertEquals(OptionalLong.of(solo + 1),
            current.firstChangeAfter("code", key(index), solo, solo + 1));
      }
    }
  }

  /**
   * Writes one epoch for the key whose first page is exactly full without publishing progress,
   * as an interrupted solo write would: the rolled page, directory and KeyMeta are durable
   * while coverage and progress still stop one block below the residue.
   */
  private static long seedInterruptedSolo(Path directory) throws IOException {
    long solo = B0 + FIRST_PAGE_ENTRIES;
    try (ServingIndexStore store = open(directory)) {
      store.commit(plan(store, blocks(B0, FIRST_PAGE_ENTRIES, 1)), false);
    }
    try (ArchiveIndexStorage.Writer writer = ArchiveIndexStorage.openWriter(
        directory.resolve("keys"), Engine.ROCKSDB)) {
      List<ArchiveIndexStorage.Mutation> mutations = new ArrayList<>();
      PersistentServingKeyIndexGeneration.appendExactChanges(writer, mutations,
          new ExactKey("code", key(0)), Collections.singletonList(solo), solo - 1);
      writer.write(mutations, true);
    }
    return solo;
  }

  private static byte[] firstDirectory(Path directory) throws IOException {
    try (ServingIndexStore store = open(directory);
        ArchiveIndexStorage.Reader snapshot = store.snapshot()) {
      for (int index = 0; index < 80; index++) {
        byte[] candidate = ServingIndexKeyCodec.keyPageDirectoryKey("code", key(index));
        if (snapshot.get(candidate) != null) {
          return candidate;
        }
      }
    }
    return null;
  }

  private static ServingIndexStore.GroupedAppend accumulate(ServingIndexStore store,
      List<BlockReverseDiff> diffs) throws IOException {
    ServingChangeAccumulator accumulator = new ServingChangeAccumulator(store.indexedThrough(),
        store.headHash(), store.sourceDigest(), store.latestIdentityDigest(),
        store.participantsList());
    for (BlockReverseDiff diff : diffs) {
      accumulator.addBlock(diff, stepDigest(diff));
    }
    return accumulator.seal();
  }

  private static byte[] stepDigest(BlockReverseDiff diff) {
    try {
      return MessageDigest.getInstance("SHA-256")
          .digest(new BlockHistoryCodec().encode(diff));
    } catch (NoSuchAlgorithmException unavailable) {
      throw new IllegalStateException("SHA-256 is unavailable", unavailable);
    }
  }

  private static ServingIndexStore open(Path directory) throws IOException {
    return ServingIndexStore.open(directory, Engine.ROCKSDB, B0, hash(B0 - 1), false, 1);
  }

  private static PersistentServingKeyIndexGeneration view(Path directory,
      ArchiveIndexStorage.Reader snapshot) throws IOException {
    return PersistentServingKeyIndexGeneration.overSnapshot(directory,
        ServingIndexStore.readDescriptor(snapshot), Engine.ROCKSDB, snapshot);
  }
}
