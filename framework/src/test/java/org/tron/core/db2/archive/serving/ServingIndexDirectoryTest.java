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
import java.util.Collections;
import java.util.List;
import java.util.OptionalLong;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.tron.core.db2.archive.ArchivePersistenceException;
import org.tron.core.db2.archive.BlockReverseDiff;
import org.tron.core.db2.archive.history.codec.BlockHistoryCodec;
import org.tron.core.db2.archive.serving.format.ServingIndexKeyCodec;
import org.tron.core.db2.archive.serving.format.ServingIndexRecordCodec;
import org.tron.core.db2.archive.serving.format.ServingIndexRecordCodec.PageDescriptor;
import org.tron.core.db2.archive.serving.index.ServingIndexIncrementalPlan;
import org.tron.core.db2.archive.storage.index.ArchiveIndexStorage;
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
    try (ArchiveIndexStorage.Reader wholeSnapshot = open(whole).snapshot();
         ArchiveIndexStorage.Reader splitSnapshot = open(split).snapshot()) {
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

  /** Leaves a durable intent after the first directory-bearing data batch of one block. */
  private static ServingIndexStore.GroupedAppend commitInterruptedBlock(Path directory)
      throws IOException {
    try (ServingIndexStore store = open(directory)) {
      store.commit(plan(store, blocks(B0, 1024, 80)), false);
      ServingIndexStore.GroupedAppend replay = accumulate(store, blocks(B0 + 1024, 1, 80));
      store.setFlushFaultHook(new ServingIndexStore.FlushFaultHook() {
        @Override
        public void afterDataBatch(int index) throws IOException {
          if (index == 0) {
            throw new IOException("interrupt after first directory-bearing data batch");
          }
        }
      });
      assertThrows(IOException.class, () -> store.commit(replay, false, 1));
      assertEquals(B0 + 1023, store.indexedThrough());
      return replay;
    }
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
