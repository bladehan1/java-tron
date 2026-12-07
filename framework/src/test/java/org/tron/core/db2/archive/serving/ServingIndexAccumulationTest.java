package org.tron.core.db2.archive.serving;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.junit.Assume.assumeTrue;
import static org.tron.core.db2.archive.serving.ServingIndexStoreTest.blocks;
import static org.tron.core.db2.archive.serving.ServingIndexStoreTest.diff;
import static org.tron.core.db2.archive.serving.ServingIndexStoreTest.hash;
import static org.tron.core.db2.archive.serving.ServingIndexStoreTest.plan;
import static org.tron.core.db2.archive.serving.ServingIndexStoreTest.restoreBuildThreads;
import static org.tron.core.db2.archive.serving.ServingIndexStoreTest.setBuildThreads;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.bouncycastle.util.encoders.Hex;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.tron.core.db2.archive.BlockReverseDiff;
import org.tron.core.db2.archive.history.v5.V5TestSupport.Writer;
import org.tron.core.db2.archive.serving.ServingIndexService.Hooks;
import org.tron.core.db2.archive.serving.ServingIndexServiceTest.History;
import org.tron.core.db2.archive.serving.format.ServingIndexKeyCodec;
import org.tron.core.db2.archive.serving.format.ServingIndexRecordCodec;
import org.tron.core.db2.archive.serving.index.ServingIndexIncrementalPlan;
import org.tron.core.db2.archive.serving.source.ServingHistorySource;
import org.tron.core.db2.archive.serving.source.ServingHistorySource.Committed;
import org.tron.core.db2.archive.serving.source.ServingHistorySource.CommittedBlock;
import org.tron.core.db2.archive.serving.status.ServingFailure.Reason;
import org.tron.core.db2.archive.serving.status.ServingState;
import org.tron.core.db2.archive.storage.index.ArchiveIndexStorage;
import org.tron.core.db2.archive.storage.index.ArchiveIndexStorage.KeyValue;
import org.tron.core.db2.archive.storage.index.IndexStorageTestSupport;
import org.tron.core.db2.stateroot.format.PathStateStoreManifest.Engine;

/**
 * Geth-style cross-window accumulation: one change table per round, one flush per threshold or
 * round target, and the flush intent protocol that keeps an interrupted multi-batch flush
 * recoverable and old-I queries correct while data batches are already durable.
 */
public class ServingIndexAccumulationTest {
  @Rule
  public final TemporaryFolder temporaryFolder = new TemporaryFolder();

  /** INLINE, promotion, paged appends, an empty window, a page roll and one late fresh key. */
  private static List<List<BlockReverseDiff>> windows() {
    List<List<BlockReverseDiff>> windows = new ArrayList<>();
    windows.add(blocks(1, 4, 12));
    windows.add(blocks(5, 2, 12));
    windows.add(blocks(7, 3, 12));
    windows.add(blocks(10, 1, 0));
    windows.add(blocks(11, 5000, 1));
    List<BlockReverseDiff> late = new ArrayList<>(blocks(5011, 2, 4));
    List<byte[]> first = new ArrayList<>();
    for (int key = 0; key < 4; key++) {
      first.add(intKey(key));
    }
    first.add(intKey(200));
    late.set(0, diff(5011, first));
    windows.add(late);
    return windows;
  }

  @Test
  public void accumulatedFlushMatchesPerWindowCommitsRowByRow() throws Exception {
    Path perWindowDirectory = temporaryFolder.newFolder().toPath();
    Path atomicDirectory = temporaryFolder.newFolder().toPath();
    Path streamedDirectory = temporaryFolder.newFolder().toPath();
    try (ServingIndexStore perWindow = open(perWindowDirectory)) {
      for (List<BlockReverseDiff> window : windows()) {
        perWindow.commit(plan(perWindow, window), false);
      }
    }
    try (ServingIndexStore atomic = open(atomicDirectory)) {
      atomic.commit(accumulateWindows(atomic, windows()), false, Long.MAX_VALUE);
    }
    // A flush streamed through intent plus data batches must leave the identical database,
    // including the absence of any leftover flush intent key.
    try (ServingIndexStore streamed = open(streamedDirectory)) {
      streamed.commit(accumulateWindows(streamed, windows()), false, 1);
    }
    reopenAndCompare(perWindowDirectory, atomicDirectory);
    reopenAndCompare(perWindowDirectory, streamedDirectory);
  }

  @Test
  public void roundAccumulatesWindowsAndFlushesOnceAtTheTarget() throws Exception {
    Path root = temporaryFolder.newFolder().toPath();
    History history = new History(root, root.resolve("serving"), 1);
    history.keysPerBlock = 3;
    List<Long> committed = new CopyOnWriteArrayList<>();
    try (Writer ignored = history.writer;
        ServingIndexService service = service(history, root,
            new ServingIndexService.Config().setMaxBlocks(1), new Hooks() {
              @Override
              public void afterCommit(long first, long last) {
                committed.add(last);
              }
            })) {
      history.publishWithoutNotify(1, 5);
      service.start();
      assertTrue(service.awaitLive(Duration.ofSeconds(30)));
      assertEquals(Collections.singletonList(5L), committed);
      assertEquals(0, service.batches(2));
      history.assertOracle(service);
    }
    try (ServingIndexStore reopened = ServingIndexStore.open(
        history.servingRoot.resolve("single-v1"), Engine.ROCKSDB, 1, hash(0), false, 1)) {
      assertEquals(5, reopened.indexedThrough());
      assertNull(reopened.pendingFlushIntent());
    }
  }

  @Test
  public void flushThresholdFlushesMidRoundOnBlockBoundaries() throws Exception {
    Path root = temporaryFolder.newFolder().toPath();
    History history = new History(root, root.resolve("serving"), 1);
    history.keysPerBlock = 3;
    List<Long> committed = new CopyOnWriteArrayList<>();
    try (Writer ignored = history.writer;
        ServingIndexService service = service(history, root,
            new ServingIndexService.Config().setMaxBlocks(1).setFlushChanges(4), new Hooks() {
              @Override
              public void afterCommit(long first, long last) {
                committed.add(last);
              }
            })) {
      history.publishWithoutNotify(1, 4);
      service.start();
      assertTrue(service.awaitLive(Duration.ofSeconds(30)));
      // 3 changes per block, threshold 4: the first round flushes after the second block,
      // the second after the fourth; blocks never split and nothing is re-read.
      assertEquals(Arrays.asList(2L, 4L), committed);
      history.assertOracle(service);
    }
  }

  @Test
  public void interruptedMultiBatchFlushRecoversExactly() throws Exception {
    for (InjectionPoint point : InjectionPoint.values()) {
      interruptedFlushRecoversAt(point);
    }
  }

  private void interruptedFlushRecoversAt(InjectionPoint point) throws Exception {
    Path cleanDirectory = temporaryFolder.newFolder().toPath();
    Path crashedDirectory = temporaryFolder.newFolder().toPath();
    try (ServingIndexStore clean = open(cleanDirectory)) {
      clean.commit(plan(clean, blocks(1, 511, 8)), false);
      clean.commit(accumulate(clean, flushWindow()), false, Long.MAX_VALUE);
    }
    try (ServingIndexStore crashed = open(crashedDirectory)) {
      crashed.commit(plan(crashed, blocks(1, 511, 8)), false);
      ServingIndexStore.GroupedAppend append = accumulate(crashed, flushWindow());
      crashed.setFlushFaultHook(point.hook());
      try {
        crashed.commit(append, false, 1);
        fail("expected the injected " + point + " failure");
      } catch (IOException expected) {
        assertEquals("injected " + point, expected.getMessage());
      }
    }
    try (ServingIndexStore recovered = ServingIndexStore.open(crashedDirectory,
        Engine.ROCKSDB, 1, hash(0), false, 1)) {
      ServingIndexStore.FlushIntent intent = recovered.pendingFlushIntent();
      assertNotNull(intent);
      assertEquals(511, intent.baseThrough());
      assertEquals(514, intent.targetThrough());
      assertEquals(25, intent.keyChanges());
      recovered.recoverFlush(accumulate(recovered, flushWindow()), intent,
          Long.MAX_VALUE);
      assertNull(recovered.pendingFlushIntent());
      assertEquals(514, recovered.indexedThrough());
    }
    reopenAndCompare(cleanDirectory, crashedDirectory);
  }

  @Test
  public void parallelRecoveryMatchesSerialRecoveryRowByRow() throws Exception {
    Path serialDirectory = temporaryFolder.newFolder().toPath();
    Path parallelDirectory = temporaryFolder.newFolder().toPath();
    crashAfterFirstDataBatch(serialDirectory);
    crashAfterFirstDataBatch(parallelDirectory);
    try (ServingIndexStore recovered = open(serialDirectory)) {
      ServingIndexStore.FlushIntent intent = recovered.pendingFlushIntent();
      assertNotNull(intent);
      recovered.recoverFlush(accumulate(recovered, flushWindow()), intent, 1);
    }
    assumeTrue(Runtime.getRuntime().availableProcessors() >= 4);
    String previousThreads = setBuildThreads(4);
    try {
      // recoverAll verifies already-written keys and appends the rest on different workers.
      try (ServingIndexStore recovered = open(parallelDirectory)) {
        ServingIndexStore.FlushIntent intent = recovered.pendingFlushIntent();
        assertNotNull(intent);
        recovered.recoverFlush(accumulate(recovered, flushWindow()), intent, 1);
        assertNull(recovered.pendingFlushIntent());
        assertEquals(514, recovered.indexedThrough());
      }
    } finally {
      restoreBuildThreads(previousThreads);
    }
    reopenAndCompare(serialDirectory, parallelDirectory);
  }

  @Test
  public void recoveryItselfMayBeInterruptedAndRepeatsIdempotently() throws Exception {
    Path cleanDirectory = temporaryFolder.newFolder().toPath();
    Path crashedDirectory = temporaryFolder.newFolder().toPath();
    try (ServingIndexStore clean = open(cleanDirectory)) {
      clean.commit(plan(clean, blocks(1, 511, 8)), false);
      clean.commit(accumulate(clean, flushWindow()), false, Long.MAX_VALUE);
    }
    try (ServingIndexStore crashed = open(crashedDirectory)) {
      crashed.commit(plan(crashed, blocks(1, 511, 8)), false);
      ServingIndexStore.GroupedAppend append = accumulate(crashed, flushWindow());
      crashed.setFlushFaultHook(InjectionPoint.AFTER_FIRST_DATA.hook());
      try {
        crashed.commit(append, false, 1);
        fail("expected the injected crash");
      } catch (IOException expected) {
        assertEquals("injected AFTER_FIRST_DATA", expected.getMessage());
      }
    }
    // The first recovery also crashes after its second data batch, leaving later keys unwritten.
    try (ServingIndexStore recovering = ServingIndexStore.open(crashedDirectory,
        Engine.ROCKSDB, 1, hash(0), false, 1)) {
      ServingIndexStore.FlushIntent intent = recovering.pendingFlushIntent();
      assertNotNull(intent);
      recovering.setFlushFaultHook(new ServingIndexStore.FlushFaultHook() {
        @Override
        public void afterDataBatch(int index) throws IOException {
          if (index == 1) {
            throw new IOException("injected recovery AFTER_SECOND_DATA");
          }
        }
      });
      try {
        recovering.recoverFlush(accumulate(recovering, flushWindow()), intent, 1);
        fail("expected the injected recovery crash");
      } catch (IOException expected) {
        assertEquals("injected recovery AFTER_SECOND_DATA", expected.getMessage());
      }
    }
    // The second recovery verifies both the original and the recovery writes and finishes.
    try (ServingIndexStore recovered = ServingIndexStore.open(crashedDirectory,
        Engine.ROCKSDB, 1, hash(0), false, 1)) {
      ServingIndexStore.FlushIntent intent = recovered.pendingFlushIntent();
      assertNotNull(intent);
      recovered.recoverFlush(accumulate(recovered, flushWindow()), intent,
          Long.MAX_VALUE);
      assertNull(recovered.pendingFlushIntent());
      assertEquals(514, recovered.indexedThrough());
    }
    reopenAndCompare(cleanDirectory, crashedDirectory);
  }

  @Test
  public void queriesDuringStreamedDataBatchesStayBoundedByDurableI() throws Exception {
    Path directory = temporaryFolder.newFolder().toPath();
    try (ServingIndexStore store = open(directory)) {
      store.commit(plan(store, blocks(1, 20, 4)), false);
      assertEquals(OptionalLong.of(1L), firstChangeAfter(store, directory, intKey(0), 0, 20));
      store.setFlushFaultHook(new ServingIndexStore.FlushFaultHook() {
        @Override
        public void beforeFinalPublish() throws IOException {
          // Every data batch is durable and pages already hold epochs above I; the old
          // descriptor still bounds queries: answers come from it, and anything above I
          // is rejected by the coverage guard before a page is even read.
          try (ArchiveIndexStorage.Reader snapshot = store.snapshot()) {
            assertEquals(20, ServingIndexStore.readDescriptor(snapshot).indexedThrough());
            assertEquals(OptionalLong.of(1L),
                view(directory, snapshot).firstChangeAfter("code", intKey(0), 0, 20));
            assertThrows(IllegalArgumentException.class,
                () -> view(directory, snapshot).firstChangeAfter("code", intKey(0), 21, 20));
          }
          throw new IOException("injected BEFORE_FINAL");
        }
      });
      try {
        store.commit(accumulate(store, blocks(21, 3, 4)), false, 1);
        fail("expected the injected crash");
      } catch (IOException expected) {
        assertEquals("injected BEFORE_FINAL", expected.getMessage());
      }
    }
    try (ServingIndexStore recovered = ServingIndexStore.open(directory, Engine.ROCKSDB,
        1, hash(0), false, 1);
        ArchiveIndexStorage.Reader before = recovered.snapshot()) {
      ServingIndexStore.FlushIntent intent = recovered.pendingFlushIntent();
      assertNotNull(intent);
      assertEquals(20, ServingIndexStore.readDescriptor(before).indexedThrough());
      assertEquals(OptionalLong.of(1L),
          view(directory, before).firstChangeAfter("code", intKey(0), 0, 20));
      recovered.recoverFlush(accumulate(recovered, blocks(21, 3, 4)), intent,
          Long.MAX_VALUE);
      assertEquals(23, recovered.indexedThrough());
    }
    try (ServingIndexStore recovered = ServingIndexStore.open(directory, Engine.ROCKSDB,
        1, hash(0), false, 1);
        ArchiveIndexStorage.Reader after = recovered.snapshot()) {
      assertEquals(OptionalLong.of(21L),
          view(directory, after).firstChangeAfter("code", intKey(0), 20, 23));
      assertEquals(OptionalLong.of(1L),
          view(directory, after).firstChangeAfter("code", intKey(0), 0, 20));
    }
  }

  @Test
  public void serviceRecoversAPendingFlushOnOpen() throws Exception {
    Path root = temporaryFolder.newFolder().toPath();
    History history = new History(root, root.resolve("serving"), 1);
    history.keysPerBlock = 8;
    try (Writer ignored = history.writer) {
      history.publishWithoutNotify(1, 8);
      try (ServingIndexService first = service(history, root,
          new ServingIndexService.Config(), Hooks.NONE)) {
        first.start();
        assertTrue(first.awaitLive(Duration.ofSeconds(30)));
        assertEquals(8, first.status().getIndexedThrough());
      }
      // Simulate an interrupted flush of the next blocks exactly as the build thread would
      // have accumulated them, then crash it after its first data batch.
      history.publishWithoutNotify(9, 10);
      Path serving = history.servingRoot.resolve("single-v1");
      try (ServingIndexStore store = ServingIndexStore.open(serving, Engine.ROCKSDB,
          1, hash(0), false, 1)) {
        assertEquals(8, store.indexedThrough());
        ServingChangeAccumulator accumulator = accumulator(store);
        Committed view = history.source.committed();
        for (CommittedBlock block : history.source.read(view, 9, 10)) {
          accumulator.addBlock(block.getDiff(), block.getStepDigest());
        }
        store.setFlushFaultHook(InjectionPoint.AFTER_FIRST_DATA.hook());
        try {
          store.commit(accumulator.seal(), false, 1);
          fail("expected the injected crash");
        } catch (IOException expected) {
          assertEquals("injected AFTER_FIRST_DATA", expected.getMessage());
        }
      }
      try (ServingIndexService recovered = service(history, root,
          new ServingIndexService.Config(), Hooks.NONE)) {
        recovered.start();
        assertTrue(recovered.awaitLive(Duration.ofSeconds(30)));
        assertEquals(10, recovered.status().getIndexedThrough());
        history.assertOracle(recovered);
      }
      try (ServingIndexStore store = ServingIndexStore.open(
          history.servingRoot.resolve("single-v1"), Engine.ROCKSDB, 1, hash(0), false, 1)) {
        assertNull(store.pendingFlushIntent());
      }
    }
  }

  @Test
  public void recoveryVerifiesInlineSuffixAndPageSpanningResidue() throws Exception {
    // INLINE residue with a real predecessor: two keys stay INLINE through the flush.
    Path inlineClean = temporaryFolder.newFolder().toPath();
    Path inlineCrashed = temporaryFolder.newFolder().toPath();
    try (ServingIndexStore clean = open(inlineClean)) {
      clean.commit(plan(clean, blocks(1, 3, 2)), false);
      clean.commit(accumulate(clean, blocks(4, 1, 2)), false, Long.MAX_VALUE);
    }
    try (ServingIndexStore crashed = open(inlineCrashed)) {
      crashed.commit(plan(crashed, blocks(1, 3, 2)), false);
      ServingIndexStore.GroupedAppend append =
          accumulate(crashed, blocks(4, 1, 2));
      crashed.setFlushFaultHook(InjectionPoint.BEFORE_FINAL.hook());
      try {
        crashed.commit(append, false, 1);
        fail("expected the injected crash");
      } catch (IOException expected) {
        assertEquals("injected BEFORE_FINAL", expected.getMessage());
      }
    }
    try (ServingIndexStore recovered = ServingIndexStore.open(inlineCrashed,
        Engine.ROCKSDB, 1, hash(0), false, 1)) {
      recovered.recoverFlush(accumulate(recovered, blocks(4, 1, 2)),
          recovered.pendingFlushIntent(), Long.MAX_VALUE);
      assertEquals(4, recovered.indexedThrough());
    }
    reopenAndCompare(inlineClean, inlineCrashed);

    // Paged residue whose replayed epochs span multiple byte-budgeted pages.
    Path rollClean = temporaryFolder.newFolder().toPath();
    Path rollCrashed = temporaryFolder.newFolder().toPath();
    List<BlockReverseDiff> rollWindow = new ArrayList<>(blocks(4097, 5000, 1));
    rollWindow.set(0, diff(4097, Arrays.asList(intKey(0), intKey(200))));
    try (ServingIndexStore clean = open(rollClean)) {
      clean.commit(plan(clean, blocks(1, 4096, 1)), false);
      clean.commit(accumulate(clean, rollWindow), false, Long.MAX_VALUE);
    }
    try (ServingIndexStore crashed = open(rollCrashed)) {
      crashed.commit(plan(crashed, blocks(1, 4096, 1)), false);
      ServingIndexStore.GroupedAppend append = accumulate(crashed, rollWindow);
      crashed.setFlushFaultHook(InjectionPoint.BEFORE_FINAL.hook());
      try {
        crashed.commit(append, false, 1);
        fail("expected the injected crash");
      } catch (IOException expected) {
        assertEquals("injected BEFORE_FINAL", expected.getMessage());
      }
    }
    try (ServingIndexStore recovered = ServingIndexStore.open(rollCrashed,
        Engine.ROCKSDB, 1, hash(0), false, 1)) {
      recovered.recoverFlush(accumulate(recovered, rollWindow),
          recovered.pendingFlushIntent(), Long.MAX_VALUE);
      assertEquals(9096, recovered.indexedThrough());
    }
    reopenAndCompare(rollClean, rollCrashed);
  }

  @Test
  public void legacySoloResidueRecoveryUsesIdemRuleInsteadOfCorruption() throws Exception {
    Path cleanDirectory = temporaryFolder.newFolder().toPath();
    Path crashedDirectory = temporaryFolder.newFolder().toPath();
    // The clean path lets the normal R-IDEM rule absorb the residue while committing.
    seedLegacySoloResidue(cleanDirectory);
    try (ServingIndexStore clean = open(cleanDirectory)) {
      clean.commit(plan(clean, blocks(5, 2, 2)), false);
    }
    // The crashed path interrupts the first streamed flush right after its intent; recovery
    // must still absorb the residue instead of misreading it as flush corruption.
    seedLegacySoloResidue(crashedDirectory);
    try (ServingIndexStore crashed = open(crashedDirectory)) {
      ServingIndexStore.GroupedAppend append =
          accumulate(crashed, blocks(5, 2, 2));
      crashed.setFlushFaultHook(InjectionPoint.AFTER_INTENT.hook());
      try {
        crashed.commit(append, false, 1);
        fail("expected the injected crash");
      } catch (IOException expected) {
        assertEquals("injected AFTER_INTENT", expected.getMessage());
      }
    }
    try (ServingIndexStore recovered = ServingIndexStore.open(crashedDirectory,
        Engine.ROCKSDB, 1, hash(0), false, 1)) {
      assertNotNull(recovered.pendingFlushIntent());
      recovered.recoverFlush(accumulate(recovered, blocks(5, 2, 2)),
          recovered.pendingFlushIntent(), Long.MAX_VALUE);
      assertEquals(6, recovered.indexedThrough());
    }
    reopenAndCompare(cleanDirectory, crashedDirectory);
  }

  /** A key-0 KeyMeta residue at block 5 with durable progress still at 4 (solo crash). */
  private static void seedLegacySoloResidue(Path directory) throws IOException {
    try (ServingIndexStore store = open(directory)) {
      store.commit(plan(store, blocks(1, 4, 1)), false);
    }
    try (ArchiveIndexStorage.Writer writer = ArchiveIndexStorage.openWriter(
        directory.resolve(ServingIndexStore.DATABASE), Engine.ROCKSDB)) {
      List<org.tron.core.db2.archive.storage.index.ArchiveIndexStorage.Mutation> mutations =
          new ArrayList<>();
      PersistentServingKeyIndexGeneration.appendExactChanges(writer, mutations,
          new org.tron.core.db2.archive.serving.PersistentServingKeyIndexGeneration.ExactKey(
              "code", intKey(0)),
          Collections.singletonList(5L), 4);
      writer.write(mutations, true);
    }
  }

  @Test
  public void parallelStreamedFlushMatchesAndSinkFailureStopsWorkers() throws Exception {
    Path cleanDirectory = temporaryFolder.newFolder().toPath();
    Path parallelDirectory = temporaryFolder.newFolder().toPath();
    try (ServingIndexStore clean = open(cleanDirectory)) {
      clean.commit(plan(clean, blocks(1, 511, 8)), false);
      clean.commit(accumulate(clean, flushWindow()), false, Long.MAX_VALUE);
    }
    assumeTrue(Runtime.getRuntime().availableProcessors() >= 4);
    String previousThreads = setBuildThreads(4);
    try {
      // A streamed flush assembled by parallel workers matches the serial atomic result.
      try (ServingIndexStore parallel = open(parallelDirectory)) {
        parallel.commit(plan(parallel, blocks(1, 511, 8)), false);
        parallel.commit(accumulate(parallel, flushWindow()), false, 1);
      }
      reopenAndCompare(cleanDirectory, parallelDirectory);

      // A sink-side failure under parallelism must not leave spinning workers behind.
      try (ServingIndexStore crashed = open(parallelDirectory)) {
        crashed.commit(accumulate(crashed, blocks(515, 64, 8)), false,
            Long.MAX_VALUE);
        ServingIndexStore.GroupedAppend append =
            accumulate(crashed, blocks(579, 8, 16));
        crashed.setFlushFaultHook(InjectionPoint.AFTER_INTENT.hook());
        long started = System.nanoTime();
        try {
          crashed.commit(append, false, 1);
          fail("expected the injected failure");
        } catch (IOException expected) {
          assertEquals("injected AFTER_INTENT", expected.getMessage());
        }
        assertTrue("sink failure did not stop workers promptly",
            TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started) < 5000);
      }
    } finally {
      restoreBuildThreads(previousThreads);
    }
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (Thread.getAllStackTraces().keySet().stream()
        .anyMatch(thread -> thread.getName().startsWith("serving-index-build-"))) {
      assertTrue("worker threads did not stop", System.nanoTime() < deadline);
      Thread.sleep(20);
    }
  }

  @Test
  public void compressedIndexReopensAndContinuesThroughStreamedParallelFlush() throws Exception {
    // A compressed-page index built by one atomic commit per window: paged keys with full and
    // partial pages, a key whose tail page is exactly full, INLINE keys with 1/2/3 epochs, and
    // cross-page keys.
    List<List<BlockReverseDiff>> legacyWindows = new ArrayList<>();
    legacyWindows.add(blocks(1, 511, 8));
    legacyWindows.add(blocks(512, 3, 8));
    legacyWindows.add(blocks(515, 513, 2));
    // Heights from 1028 need a two-byte first restart anchor, so a byte-budgeted page is full
    // at 4073 entries (the directory tests start below 128 and get 4074).
    int fullTailEntries = 4073;
    List<BlockReverseDiff> fullPages = new ArrayList<>();
    for (long block = 1028; block < 1028 + fullTailEntries; block++) {
      fullPages.add(diff(block, Collections.singletonList(intKey(200))));
    }
    legacyWindows.add(fullPages);
    legacyWindows.add(blocks(5101, 2, 0));
    legacyWindows.add(Arrays.asList(diff(5103, Collections.singletonList(intKey(300))),
        diff(5104, Collections.singletonList(intKey(300))),
        diff(5105, Collections.singletonList(intKey(301))),
        diff(5106, Collections.singletonList(intKey(302))),
        diff(5107, Collections.singletonList(intKey(302))),
        diff(5108, Collections.singletonList(intKey(302)))));

    // The continuation exercises every compressed-format transition: append to a partial tail,
    // open a new page after a full one, stay INLINE, and promote INLINE to a directory.
    List<BlockReverseDiff> continuation = new ArrayList<>(blocks(5109, 5, 4));
    continuation.add(diff(5114, Collections.singletonList(intKey(200))));
    continuation.add(diff(5115, Collections.singletonList(intKey(300))));
    continuation.add(diff(5116, Collections.singletonList(intKey(302))));
    continuation.add(diff(5117, Collections.singletonList(intKey(302))));

    Path legacyDirectory = temporaryFolder.newFolder().toPath();
    Path cleanDirectory = temporaryFolder.newFolder().toPath();
    List<String> legacyRows;
    long legacyChanges;
    try (ServingIndexStore legacy = open(legacyDirectory)) {
      for (List<BlockReverseDiff> window : legacyWindows) {
        legacy.commit(plan(legacy, window), false);
      }
      legacyChanges = legacy.keyChanges();
      try (ArchiveIndexStorage.Reader snapshot = legacy.snapshot()) {
        legacyRows = dataDump(snapshot);
      }
    }

    assumeTrue(Runtime.getRuntime().availableProcessors() >= 4);
    String previousThreads = setBuildThreads(4);
    try {
      try (ServingIndexStore continued = open(legacyDirectory)) {
        // Reopening an existing index neither rewrites nor re-indexes anything.
        assertEquals(5108, continued.indexedThrough());
        assertEquals(legacyChanges, continued.keyChanges());
        try (ArchiveIndexStorage.Reader snapshot = continued.snapshot()) {
          assertEquals(legacyRows, dataDump(snapshot));
          assertEquals(OptionalLong.of(1L),
              view(legacyDirectory, snapshot).firstChangeAfter("code", intKey(0), 0, 5108));
          assertEquals(OptionalLong.of(1028L),
              view(legacyDirectory, snapshot).firstChangeAfter("code", intKey(200), 1027, 5108));
        }
        continued.commit(accumulate(continued, continuation), false, 1);
        assertEquals(5117, continued.indexedThrough());
        assertNull(continued.pendingFlushIntent());
      }
      try (ServingIndexStore clean = open(cleanDirectory)) {
        List<List<BlockReverseDiff>> all = new ArrayList<>(legacyWindows);
        all.add(continuation);
        for (List<BlockReverseDiff> window : all) {
          clean.commit(accumulate(clean, window), false, Long.MAX_VALUE);
        }
      }
      reopenAndCompare(cleanDirectory, legacyDirectory);
      try (ServingIndexStore continued = open(legacyDirectory);
          ArchiveIndexStorage.Reader snapshot = continued.snapshot()) {
        PersistentServingKeyIndexGeneration index = view(legacyDirectory, snapshot);
        List<ServingIndexRecordCodec.PageDescriptor> key200Pages =
            ServingIndexRecordCodec.decodePageDirectory(snapshot.get(
                ServingIndexKeyCodec.keyPageDirectoryKey("code", intKey(200))), 4074, 5114);
        assertEquals(2, key200Pages.size());
        assertEquals(4073, key200Pages.get(0).entries());
        assertEquals(1, key200Pages.get(1).entries());
        assertEquals(5114, key200Pages.get(1).maxEpoch());
        assertEquals(OptionalLong.of(5114L),
            index.firstChangeAfter("code", intKey(200), 5101, 5117));
        assertEquals(OptionalLong.of(5116L),
            index.firstChangeAfter("code", intKey(302), 5108, 5117));
        assertEquals(OptionalLong.of(5109L),
            index.firstChangeAfter("code", intKey(3), 5108, 5117));
        assertEquals(OptionalLong.empty(),
            index.firstChangeAfter("code", intKey(7), 5108, 5117));
      }
    } finally {
      restoreBuildThreads(previousThreads);
    }
  }

  /**
   * Closing while a pending flush is being recovered stops the replay between two History
   * windows: the uninstalled writer is closed and the intent stays for the next open.
   */
  @Test
  public void closeDuringFlushRecoveryStopsBetweenHistoryWindows() throws Exception {
    Path root = temporaryFolder.newFolder().toPath();
    History history = new History(root, root.resolve("serving"), 1);
    AtomicInteger failAt = new AtomicInteger(-1);
    ServingIndexServiceTest.GatedSource gate =
        new ServingIndexServiceTest.GatedSource(history.source);
    try (Writer ignored = history.writer;
        ServingIndexService service = service(history, root, gate,
            streamed().setMaxBlocks(4).setRetryInitialBackoffMillis(300), new Hooks() {
              @Override
              public void afterDataBatch(int index) throws IOException {
                if (index == failAt.get()) {
                  throw new IOException("injected failure after durable data batch " + index);
                }
              }
            })) {
      history.publishWithoutNotify(1, 12);
      failAt.set(0);
      service.start();
      ServingIndexServiceTest.awaitFailure(service, Reason.TRANSIENT_IO);
      // Recovery replays 1-4, then parks inside its second window while close() is requested.
      failAt.set(-1);
      gate.parkAfterRead(5);
      assertTrue(gate.entered.await(10, TimeUnit.SECONDS));
      closeWhileParked(service, gate.release);
    }
    assertWriterReleased(history);
    try (ServingIndexStore reopened = open(history.servingRoot.resolve("single-v1"))) {
      assertNotNull(reopened.pendingFlushIntent());
      assertEquals(0, reopened.indexedThrough());
    }
  }

  /**
   * Closing while recovery is between two of its data batches stops it before the next one;
   * the batches already durable stay guarded by the intent.
   */
  @Test
  public void closeDuringFlushRecoveryStopsBeforeTheNextDataBatch() throws Exception {
    Path root = temporaryFolder.newFolder().toPath();
    History history = new History(root, root.resolve("serving"), 1);
    AtomicInteger dataBatches = new AtomicInteger();
    CountDownLatch parked = new CountDownLatch(1);
    CountDownLatch unpark = new CountDownLatch(1);
    try (Writer ignored = history.writer;
        ServingIndexService service = service(history, root, streamed(), new Hooks() {
          @Override
          public void afterDataBatch(int index) throws IOException {
            if (dataBatches.incrementAndGet() == 1) {
              throw new IOException("injected failure after durable data batch " + index);
            }
            // The reopen parks right after its first recovery data batch is durable.
            parked.countDown();
            awaitLatch(unpark);
          }
        })) {
      history.publishWithoutNotify(1, 12);
      service.start();
      ServingIndexServiceTest.awaitFailure(service, Reason.TRANSIENT_IO);
      assertTrue(parked.await(10, TimeUnit.SECONDS));
      closeWhileParked(service, unpark);
    }
    assertWriterReleased(history);
    try (ServingIndexStore reopened = open(history.servingRoot.resolve("single-v1"))) {
      assertNotNull(reopened.pendingFlushIntent());
      assertEquals(0, reopened.indexedThrough());
    }
  }

  /**
   * Closing while a streamed flush is between two data batches stops it before the next one;
   * nothing is published and the intent stays for the next open.
   */
  @Test
  public void closeDuringStreamedFlushStopsBeforeTheNextDataBatch() throws Exception {
    Path root = temporaryFolder.newFolder().toPath();
    History history = new History(root, root.resolve("serving"), 1);
    CountDownLatch parked = new CountDownLatch(1);
    CountDownLatch unpark = new CountDownLatch(1);
    try (Writer ignored = history.writer;
        ServingIndexService service = service(history, root, streamed(), new Hooks() {
          @Override
          public void afterDataBatch(int index) {
            // The first flush parks right after its first data batch is durable.
            parked.countDown();
            awaitLatch(unpark);
          }
        })) {
      history.publishWithoutNotify(1, 12);
      service.start();
      assertTrue(parked.await(10, TimeUnit.SECONDS));
      closeWhileParked(service, unpark);
    }
    assertWriterReleased(history);
    try (ServingIndexStore reopened = open(history.servingRoot.resolve("single-v1"))) {
      assertNotNull(reopened.pendingFlushIntent());
      assertEquals(0, reopened.indexedThrough());
    }
  }

  /** An Error thrown while recovery runs closes the writer that was never installed. */
  @Test
  public void errorDuringFlushRecoveryClosesTheUninstalledWriter() throws Exception {
    Path root = temporaryFolder.newFolder().toPath();
    History history = new History(root, root.resolve("serving"), 1);
    AtomicInteger dataBatches = new AtomicInteger();
    try (Writer ignored = history.writer;
        ServingIndexService service = service(history, root, streamed(), new Hooks() {
          @Override
          public void afterDataBatch(int index) throws IOException {
            if (dataBatches.incrementAndGet() == 1) {
              throw new IOException("injected failure after durable data batch " + index);
            }
            throw new AssertionError("injected error during flush recovery");
          }
        })) {
      history.publishWithoutNotify(1, 12);
      service.start();
      ServingIndexServiceTest.awaitFailure(service, Reason.TRANSIENT_IO);
      ServingIndexServiceTest.awaitFailure(service, Reason.JVM_ERROR);
    }
    // Writers are shared per directory and reference-counted, so reopening proves nothing: the
    // writer that was never installed must have been closed by the failed open itself.
    assertWriterReleased(history);
    try (ServingIndexStore reopened = open(history.servingRoot.resolve("single-v1"))) {
      assertNotNull(reopened.pendingFlushIntent());
      assertEquals(0, reopened.indexedThrough());
    }
  }

  /** Commits the prefix and crashes a streamed flush after its first data batch. */
  private static void crashAfterFirstDataBatch(Path directory) throws IOException {
    try (ServingIndexStore crashed = open(directory)) {
      crashed.commit(plan(crashed, blocks(1, 511, 8)), false);
      crashed.setFlushFaultHook(InjectionPoint.AFTER_FIRST_DATA.hook());
      assertThrows(IOException.class,
          () -> crashed.commit(accumulate(crashed, flushWindow()), false, 1));
    }
  }

  /** The flush window: eight hot keys plus one late fresh INLINE key on the first block. */
  private static List<BlockReverseDiff> flushWindow() {
    List<BlockReverseDiff> flush = new ArrayList<>(blocks(512, 3, 8));
    List<byte[]> first = new ArrayList<>();
    for (int key = 0; key < 8; key++) {
      first.add(intKey(key));
    }
    first.add(intKey(200));
    flush.set(0, diff(512, first));
    return flush;
  }

  private static ServingIndexStore.GroupedAppend accumulateWindows(ServingIndexStore store,
      List<List<BlockReverseDiff>> windows) throws IOException {
    ServingChangeAccumulator accumulator = accumulator(store);
    for (List<BlockReverseDiff> window : windows) {
      addWindow(accumulator, store, window);
    }
    return accumulator.seal();
  }

  private static ServingIndexStore.GroupedAppend accumulate(ServingIndexStore store,
      List<BlockReverseDiff> window) throws IOException {
    ServingChangeAccumulator accumulator = accumulator(store);
    addWindow(accumulator, store, window);
    return accumulator.seal();
  }

  private static void addWindow(ServingChangeAccumulator accumulator, ServingIndexStore store,
      List<BlockReverseDiff> window) {
    for (BlockReverseDiff diff : window) {
      accumulator.addBlock(diff, stepDigest(diff));
    }
  }

  /** The plan path's per-diff step digest: SHA-256 of the complete diff encoding. */
  private static byte[] stepDigest(BlockReverseDiff diff) {
    try {
      return java.security.MessageDigest.getInstance("SHA-256")
          .digest(new org.tron.core.db2.archive.history.codec.BlockHistoryCodec().encode(diff));
    } catch (java.security.NoSuchAlgorithmException unavailable) {
      throw new IllegalStateException("SHA-256 is unavailable", unavailable);
    }
  }

  private static ServingChangeAccumulator accumulator(ServingIndexStore store) {
    return new ServingChangeAccumulator(store.indexedThrough(), store.headHash(),
        store.sourceDigest(), store.latestIdentityDigest(), store.participantsList());
  }

  private static ServingIndexService service(History history, Path root,
      ServingIndexService.Config config, Hooks hooks) {
    return service(history, root, history.source, config, hooks);
  }

  private static ServingIndexService service(History history, Path root,
      ServingHistorySource source, ServingIndexService.Config config, Hooks hooks) {
    config.setPollMillis(10).setCloseTimeoutMillis(10_000);
    return new ServingIndexService(history.servingRoot, root, null, Engine.ROCKSDB,
        source, config, hooks, System::currentTimeMillis);
  }

  /**
   * Twelve blocks over three keys make three chunks of roughly 170 to 220 estimated bytes
   * each; a 128-byte batch budget streams them through a durable intent and data batches.
   */
  private static ServingIndexService.Config streamed() {
    return new ServingIndexService.Config().setDataBatchBytes(128);
  }

  /**
   * Closes the service from another thread while the build thread is parked, then unparks it:
   * the build thread must stop at its next check instead of running into the close timeout.
   */
  private static void closeWhileParked(ServingIndexService service, CountDownLatch unpark)
      throws Exception {
    ExecutorService closer = Executors.newSingleThreadExecutor();
    try {
      Future<?> closed = closer.submit(service::close);
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      while (service.status().getState() != ServingState.CLOSED
          && System.nanoTime() < deadline) {
        Thread.sleep(5);
      }
      long started = System.nanoTime();
      unpark.countDown();
      closed.get(10, TimeUnit.SECONDS);
      assertTrue("the build thread ran into the close timeout",
          TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started) < 5_000);
    } finally {
      unpark.countDown();
      closer.shutdownNow();
    }
  }

  private static void awaitLatch(CountDownLatch latch) {
    try {
      assertTrue("test latch timed out", latch.await(30, TimeUnit.SECONDS));
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(interrupted);
    }
  }

  /** No writer reference may outlive a closed service, installed or not. */
  private static void assertWriterReleased(History history) {
    Path database = history.servingRoot.resolve(ServingIndexStore.DIRECTORY)
        .resolve(ServingIndexStore.DATABASE);
    assertEquals(0, IndexStorageTestSupport.openReferenceCount(database, Engine.ROCKSDB));
  }

  private static ServingIndexStore open(Path directory) throws IOException {
    return ServingIndexStore.open(directory, Engine.ROCKSDB, 1, hash(0), false, 1);
  }

  private static byte[] intKey(int key) {
    return ByteBuffer.allocate(4).putInt(key).array();
  }

  private static PersistentServingKeyIndexGeneration view(Path directory,
      ArchiveIndexStorage.Reader snapshot) throws IOException {
    return PersistentServingKeyIndexGeneration.overSnapshot(directory,
        ServingIndexStore.readDescriptor(snapshot), Engine.ROCKSDB, snapshot);
  }

  private static OptionalLong firstChangeAfter(ServingIndexStore store, Path directory,
      byte[] rawKey, long target, long upperBound) throws IOException {
    try (ArchiveIndexStorage.Reader snapshot = store.snapshot()) {
      return view(directory, snapshot).firstChangeAfter("code", rawKey, target, upperBound);
    }
  }

  private static void reopenAndCompare(Path expected, Path actual) throws IOException {
    try (ServingIndexStore left = open(expected);
        ServingIndexStore right = open(actual);
        ArchiveIndexStorage.Reader leftSnapshot = left.snapshot();
        ArchiveIndexStorage.Reader rightSnapshot = right.snapshot()) {
      // Data rows (meta, pages, directories) are batch-independent; coverage and descriptor
      // legitimately embed the per-commit generation identity, so digests are compared directly.
      assertEquals(dataDump(leftSnapshot), dataDump(rightSnapshot));
      assertArrayEquals(ServingIndexStore.readDescriptor(leftSnapshot).sourceDigest(),
          ServingIndexStore.readDescriptor(rightSnapshot).sourceDigest());
      assertArrayEquals(ServingIndexStore.readDescriptor(leftSnapshot)
          .latestSourceIdentityDigest(),
          ServingIndexStore.readDescriptor(rightSnapshot).latestSourceIdentityDigest());
      assertEquals(left.indexedThrough(), right.indexedThrough());
      assertEquals(left.keyChanges(), right.keyChanges());
      assertNull(right.pendingFlushIntent());
    }
  }

  private static List<String> dataDump(ArchiveIndexStorage.Reader snapshot) throws IOException {
    List<String> rows = new ArrayList<>();
    try (ArchiveIndexStorage.Cursor cursor = snapshot.cursor()) {
      cursor.seek(new byte[0]);
      KeyValue row;
      while ((row = cursor.next()) != null) {
        String hex = Hex.toHexString(row.getKey());
        if (hex.startsWith("03") || hex.startsWith("04") || hex.startsWith("06")) {
          rows.add(hex + "=" + Hex.toHexString(row.getValue()));
        }
      }
    }
    return rows;
  }

  private enum InjectionPoint {
    AFTER_INTENT, AFTER_FIRST_DATA, BEFORE_FINAL;

    ServingIndexStore.FlushFaultHook hook() {
      InjectionPoint point = this;
      return new ServingIndexStore.FlushFaultHook() {
        @Override
        public void afterIntent() throws IOException {
          if (point == AFTER_INTENT) {
            throw new IOException("injected AFTER_INTENT");
          }
        }

        @Override
        public void afterDataBatch(int index) throws IOException {
          if (point == AFTER_FIRST_DATA && index == 0) {
            throw new IOException("injected AFTER_FIRST_DATA");
          }
        }

        @Override
        public void beforeFinalPublish() throws IOException {
          if (point == BEFORE_FINAL) {
            throw new IOException("injected BEFORE_FINAL");
          }
        }
      };
    }
  }
}
