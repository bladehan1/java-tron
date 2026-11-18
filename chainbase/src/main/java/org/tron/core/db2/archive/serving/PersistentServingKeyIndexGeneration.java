package org.tron.core.db2.archive.serving;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.stream.Stream;
import org.tron.common.math.StrictMathWrapper;
import org.tron.core.db2.archive.ArchivePersistenceException;
import org.tron.core.db2.archive.ArchiveStoreScope;
import org.tron.core.db2.archive.BlockSnapshotMeta;
import org.tron.core.db2.archive.contract.ArchiveQueryLimitExceededException;
import org.tron.core.db2.archive.history.format.V5HistoryTail;
import org.tron.core.db2.archive.history.io.ArchiveFileDurability;
import org.tron.core.db2.archive.history.model.HistoryCommitMarker;
import org.tron.core.db2.archive.history.model.HistoryIndexRecord;
import org.tron.core.db2.archive.history.model.HistoryLocation;
import org.tron.core.db2.archive.serving.format.ServingIndexKeyCodec;
import org.tron.core.db2.archive.serving.format.ServingIndexRecordCodec;
import org.tron.core.db2.archive.serving.index.PinnedServingKeyIndex;
import org.tron.core.db2.archive.serving.index.ServingIndexIncrementalPlan;
import org.tron.core.db2.archive.serving.index.ServingKeyIndexGeneration;
import org.tron.core.db2.archive.serving.telemetry.ServingIndexTiming;
import org.tron.core.db2.archive.storage.index.ArchiveIndexStorage;
import org.tron.core.db2.archive.storage.index.StateArchiveIndexEngineManifest;
import org.tron.core.db2.checkpoint.common.materialize.CommonCheckpointTarget;
import org.tron.core.db2.stateroot.format.PathStateStoreManifest.Engine;

/** Persistent immutable exact-key serving generation backed by the configured database engine. */
public final class PersistentServingKeyIndexGeneration implements PinnedServingKeyIndex {

  private static final short VERSION = ServingIndexRecordCodec.VERSION;
  static final short EXACT_VERSION = ServingIndexRecordCodec.EXACT_VERSION;
  private static final byte DATA_PREFIX = ServingIndexKeyCodec.DATA_PREFIX;
  private static final byte RANGE_DATA_PREFIX = ServingIndexKeyCodec.RANGE_DATA_PREFIX;
  private static final byte KEY_META_PREFIX = ServingIndexKeyCodec.KEY_META_PREFIX;
  private static final byte KEY_PAGE_PREFIX = ServingIndexKeyCodec.KEY_PAGE_PREFIX;
  private static final byte STORE_COVERAGE_PREFIX = ServingIndexKeyCodec.STORE_COVERAGE_PREFIX;
  static final byte[] ARCHIVE_TAIL_KEY_V5 = V5HistoryTail.key();
  /** Single-DB progress descriptor key (exact v5), ch04 §3.2.1. */
  static final byte[] PROGRESS_KEY = new byte[]{0x7f, 'S', 'I', 1};
  private static final int INLINE_EPOCH_LIMIT = ServingIndexRecordCodec.INLINE_EPOCH_LIMIT;
  private static final int EPOCHS_PER_PAGE = ServingIndexRecordCodec.EPOCHS_PER_PAGE;
  private static final byte INLINE = ServingIndexRecordCodec.INLINE;
  private static final byte PAGED = ServingIndexRecordCodec.PAGED;
  private static final byte PAGED_DIRECTORY = ServingIndexRecordCodec.PAGED_DIRECTORY;
  private static final byte[] PRESENT = new byte[]{1};
  private static final String MANIFEST = "generation.meta";
  private static final String MANIFEST_TEMP = "generation.meta.tmp";
  private static final String DATABASE = "keys";
  private static final String ESTIMATED_LIVE_DATA_SIZE =
      "rocksdb.estimate-live-data-size";
  private static final String TOTAL_SST_FILES_SIZE = "rocksdb.total-sst-files-size";
  private static final String PENDING_COMPACTION_BYTES =
      "rocksdb.estimate-pending-compaction-bytes";

  private final Path directory;
  private final Descriptor descriptor;
  private final Engine engine;
  private final ArchiveIndexStorage.Reader database;
  private final Runnable release;
  private boolean closed;

  private PersistentServingKeyIndexGeneration(Path directory, Descriptor descriptor,
      Engine engine, boolean validateEngine, Runnable release) throws IOException {
    this.directory = directory;
    this.descriptor = descriptor;
    this.engine = Objects.requireNonNull(engine, "engine");
    this.release = Objects.requireNonNull(release, "release");
    if (validateEngine) {
      StateArchiveIndexEngineManifest.openOrCreateLegacy(directory, engine);
    }
    ArchiveIndexStorage.Reader opened = null;
    try {
      opened = ArchiveIndexStorage.openImmutableReader(directory.resolve(DATABASE), engine);
      if (descriptor.formatVersion == EXACT_VERSION) {
        validateExactStoreCoverage(opened, descriptor);
      }
      this.database = opened;
    } catch (IOException | RuntimeException failure) {
      if (opened != null) {
        opened.close();
      }
      throw new IOException("Failed to open serving index generation", failure);
    }
  }

  public static PersistentServingKeyIndexGeneration build(Path directory, String generationId,
      long baseEpoch, byte[] baseHash, Iterable<HistoryCommitMarker> committed,
      ServingKeyIndexGeneration.AuthoritativeIndexReader reader,
      List<String> participatingDatabases) throws IOException {
    return build(directory, generationId, baseEpoch, baseHash, committed, reader,
        participatingDatabases, new byte[32]);
  }

  public static PersistentServingKeyIndexGeneration build(Path directory, String generationId,
      long baseEpoch, byte[] baseHash, Iterable<HistoryCommitMarker> committed,
      ServingKeyIndexGeneration.AuthoritativeIndexReader reader,
      List<String> participatingDatabases, byte[] latestSourceIdentityDigest) throws IOException {
    Objects.requireNonNull(directory, "directory");
    Objects.requireNonNull(committed, "committed");
    Objects.requireNonNull(reader, "reader");
    List<String> participants = sortedParticipants(participatingDatabases);
    String scopeIdentity = ArchiveStoreScope.scopeIdentity(participants);
    if (generationId == null || generationId.isEmpty() || baseEpoch < 0) {
      throw new IllegalArgumentException("Invalid serving generation identity");
    }
    requireHash(baseHash, "baseHash");
    requireHash(latestSourceIdentityDigest, "latestSourceIdentityDigest");
    if (Files.exists(directory)) {
      throw new IllegalArgumentException("Serving generation directory already exists");
    }
    Files.createDirectories(directory);
    Engine engine = configuredEngine();
    StateArchiveIndexEngineManifest.openOrCreate(directory, engine);

    MessageDigest sourceDigest = sha256();
    updateLong(sourceDigest, baseEpoch);
    sourceDigest.update(baseHash);
    updateStringDigest(sourceDigest, scopeIdentity);
    updateParticipantDigest(sourceDigest, participants);
    long previousEpoch = baseEpoch;
    long previousBlock = baseEpoch;
    byte[] previousHash = Arrays.copyOf(baseHash, baseHash.length);
    long keyChanges = 0;
    try (ArchiveIndexStorage.Writer target =
        ArchiveIndexStorage.openWriter(directory.resolve(DATABASE), engine)) {
      for (HistoryCommitMarker marker : committed) {
        BlockSnapshotMeta meta = marker.getMeta();
        validateNext(marker, previousEpoch, previousBlock, previousHash, participants);
        HistoryIndexRecord record = reader.read(marker.getIndexLocation());
        validateMarker(marker, record, participants);
        List<ArchiveIndexStorage.Mutation> mutations = new ArrayList<>();
        for (HistoryIndexRecord.KeyGroup group : record.getGroups()) {
          for (byte[] key : group.getKeys()) {
            mutations.add(ArchiveIndexStorage.put(
                dataKey(group.getDbName(), key, meta.getEpoch()), PRESENT));
            mutations.add(ArchiveIndexStorage.put(
                rangeDataKey(group.getDbName(), key, meta.getEpoch()), PRESENT));
            keyChanges++;
          }
        }
        target.write(mutations, false);
        updateSourceDigest(sourceDigest, marker);
        previousEpoch = meta.getEpoch();
        previousBlock = meta.getBlockNumber();
        previousHash = meta.getBlockHash();
      }
      target.write(Collections.singletonList(
          ArchiveIndexStorage.put(new byte[]{0}, new byte[]{1})), true);
    }

    Descriptor descriptor = new Descriptor(VERSION, scopeIdentity, generationId, baseEpoch,
        previousEpoch,
        previousHash, sourceDigest.digest(), latestSourceIdentityDigest, participants, keyChanges);
    persistDescriptor(directory, descriptor);
    ArchiveFileDurability.syncDirectory(directory);
    return open(directory, engine);
  }

  public static PersistentServingKeyIndexGeneration open(Path directory) throws IOException {
    return open(directory, () -> { });
  }

  static PersistentServingKeyIndexGeneration open(Path directory, Runnable release)
      throws IOException {
    return open(directory, configuredEngine(), release);
  }

  static PersistentServingKeyIndexGeneration open(Path directory, Engine engine)
      throws IOException {
    return open(directory, engine, () -> { });
  }

  static PersistentServingKeyIndexGeneration open(Path directory, Engine engine,
      Runnable release) throws IOException {
    return new PersistentServingKeyIndexGeneration(directory, loadDescriptor(directory), engine,
        true, release);
  }

  static PersistentServingKeyIndexGeneration openTrusted(Path directory, Engine engine,
      Runnable release) throws IOException {
    return new PersistentServingKeyIndexGeneration(directory, loadDescriptor(directory), engine,
        false, release);
  }

  /** Creates one approved v5 exact-only generation from a validated logical increment plan. */
  public static PersistentServingKeyIndexGeneration buildExact(Path directory,
      String generationId, ServingIndexIncrementalPlan plan,
      byte[] latestSourceIdentityDigest) throws IOException {
    return buildExact(directory, generationId, plan, latestSourceIdentityDigest, () -> { });
  }

  static PersistentServingKeyIndexGeneration buildExact(Path directory, String generationId,
      ServingIndexIncrementalPlan plan, byte[] latestSourceIdentityDigest,
      ExactWriteFaultHook faultHook) throws IOException {
    return buildExact(directory, generationId, plan, latestSourceIdentityDigest,
        configuredEngine(), faultHook);
  }

  static PersistentServingKeyIndexGeneration buildExact(Path directory, String generationId,
      ServingIndexIncrementalPlan plan, byte[] latestSourceIdentityDigest, Engine engine,
      ExactWriteFaultHook faultHook) throws IOException {
    Objects.requireNonNull(directory, "directory");
    Objects.requireNonNull(plan, "plan");
    Objects.requireNonNull(faultHook, "faultHook");
    validateExactIdentity(generationId, plan, latestSourceIdentityDigest);
    if (Files.exists(directory)) {
      throw new IllegalArgumentException("Serving generation directory already exists");
    }
    Files.createDirectories(directory);
    StateArchiveIndexEngineManifest.openOrCreate(directory, engine);
    byte[] sourceDigest = rollSourceDigest(plan.getSourceSeedDigest(),
        plan.getSourceStepDigests());
    long keyChanges;
    try (ArchiveIndexStorage.Writer target =
        ArchiveIndexStorage.openWriter(directory.resolve(DATABASE), engine)) {
      keyChanges = applyExactPlan(target, generationId, plan, plan.getIndexedFrom(),
          sourceDigest, faultHook);
    }
    Descriptor descriptor = new Descriptor(EXACT_VERSION,
        ArchiveStoreScope.getFormatId(), generationId, plan.getIndexedFrom(),
        plan.getIndexedThrough(), plan.getHeadHash(), sourceDigest, latestSourceIdentityDigest,
        plan.getParticipatingDatabases(), keyChanges);
    persistDescriptor(directory, descriptor);
    ArchiveFileDurability.syncDirectory(directory);
    return open(directory, engine);
  }

  /** Checkpoints this immutable v5 generation and applies only the validated {@code (I,H]} plan. */
  public synchronized PersistentServingKeyIndexGeneration extendExact(Path directory,
      String generationId, ServingIndexIncrementalPlan plan,
      byte[] latestSourceIdentityDigest) throws IOException {
    return extendExact(directory, generationId, plan, latestSourceIdentityDigest, () -> { });
  }

  synchronized PersistentServingKeyIndexGeneration extendExact(Path directory,
      String generationId, ServingIndexIncrementalPlan plan,
      byte[] latestSourceIdentityDigest, ExactWriteFaultHook faultHook) throws IOException {
    ensureOpen();
    Objects.requireNonNull(directory, "directory");
    Objects.requireNonNull(plan, "plan");
    Objects.requireNonNull(faultHook, "faultHook");
    validateExactIdentity(generationId, plan, latestSourceIdentityDigest);
    if (descriptor.formatVersion != EXACT_VERSION
        || plan.getIndexedFrom() != descriptor.indexedThrough
        || !Arrays.equals(plan.getIndexedFromHash(), descriptor.headHash)
        || !plan.getParticipatingDatabases().equals(descriptor.participants)) {
      throw new IllegalArgumentException("Exact serving increment does not extend current I");
    }
    if (Files.exists(directory)) {
      throw new IllegalArgumentException("Serving generation directory already exists");
    }
    Files.createDirectories(directory);
    StateArchiveIndexEngineManifest.openOrCreate(directory, engine);
    ArchiveIndexStorage.checkpointImmutable(this.directory.resolve(DATABASE),
        directory.resolve(DATABASE), engine);
    byte[] sourceDigest = rollSourceDigest(descriptor.sourceDigest,
        plan.getSourceStepDigests());
    long added;
    try (ArchiveIndexStorage.Writer target =
        ArchiveIndexStorage.openWriter(directory.resolve(DATABASE), engine)) {
      added = applyExactPlan(target, generationId, plan, descriptor.indexedFrom,
          sourceDigest, faultHook);
    }
    Descriptor replacement = new Descriptor(EXACT_VERSION, descriptor.scopeIdentity,
        generationId, descriptor.indexedFrom, plan.getIndexedThrough(), plan.getHeadHash(),
        sourceDigest, latestSourceIdentityDigest, descriptor.participants,
        descriptor.keyChanges + added);
    persistDescriptor(directory, replacement);
    ArchiveFileDurability.syncDirectory(directory);
    return open(directory, engine);
  }

  /**
   * Creates a process-owned mutable copy used to publish immutable generations without reopening
   * the write database for every checkpoint target.
   */
  synchronized RuntimeBuilder openRuntimeBuilder(Path builderDirectory) throws IOException {
    ensureOpen();
    if (descriptor.formatVersion != EXACT_VERSION) {
      throw new IllegalStateException("Serving runtime builder requires exact-only format");
    }
    return RuntimeBuilder.open(builderDirectory, this);
  }

  @Override
  public synchronized OptionalLong firstChangeAfter(String dbName, byte[] rawKey,
      long targetBlock, long upperBound) throws IOException {
    ensureOpen();
    Objects.requireNonNull(dbName, "dbName");
    Objects.requireNonNull(rawKey, "rawKey");
    validateCoverage(dbName, targetBlock, upperBound);
    if (targetBlock == Long.MAX_VALUE) {
      return OptionalLong.empty();
    }
    if (descriptor.formatVersion == EXACT_VERSION) {
      return firstExactChangeAfter(dbName, rawKey, targetBlock, upperBound);
    }
    byte[] prefix = dataPrefix(dbName, rawKey);
    byte[] seek = ByteBuffer.allocate(prefix.length + Long.BYTES).put(prefix)
        .putLong(targetBlock + 1).array();
    try (ArchiveIndexStorage.Cursor iterator = database.cursor()) {
      iterator.seek(seek);
      ArchiveIndexStorage.KeyValue entry = iterator.next();
      if (entry == null) {
        return OptionalLong.empty();
      }
      byte[] found = entry.getKey();
      if (found.length != prefix.length + Long.BYTES || !startsWith(found, prefix)) {
        return OptionalLong.empty();
      }
      long epoch = ByteBuffer.wrap(found, prefix.length, Long.BYTES).getLong();
      return epoch <= upperBound ? OptionalLong.of(epoch) : OptionalLong.empty();
    }
  }

  @Override
  public synchronized List<ServingKeyIndexGeneration.ChangedKey> changesInRange(String dbName,
      byte[] lowerInclusive, byte[] upperExclusive, long targetBlock, long upperBound,
      int maxChangedKeys) throws IOException {
    ensureOpen();
    Objects.requireNonNull(dbName, "dbName");
    Objects.requireNonNull(lowerInclusive, "lowerInclusive");
    if (maxChangedKeys <= 0) {
      throw new IllegalArgumentException("maxChangedKeys must be positive");
    }
    if (upperExclusive != null
        && com.google.common.primitives.UnsignedBytes.lexicographicalComparator()
            .compare(lowerInclusive, upperExclusive) > 0) {
      throw new IllegalArgumentException("lowerInclusive must not exceed upperExclusive");
    }
    if (!supportsRangeQueries()) {
      throw new ArchivePersistenceException(
          "Serving index generation must be upgraded before range queries");
    }
    validateCoverage(dbName, targetBlock, upperBound);
    if (targetBlock == Long.MAX_VALUE) {
      return Collections.emptyList();
    }

    byte[] databasePrefix = rangeDatabasePrefix(dbName);
    List<ServingKeyIndexGeneration.ChangedKey> result = new ArrayList<>();
    try (ArchiveIndexStorage.Cursor iterator = database.cursor()) {
      iterator.seek(concat(databasePrefix, encodeRangeRawKey(lowerInclusive)));
      ArchiveIndexStorage.KeyValue entry;
      while ((entry = iterator.next()) != null) {
        RangeDataKey found = decodeRangeDataKey(entry.getKey(), databasePrefix);
        if (found == null) {
          break;
        }
        if (upperExclusive != null
            && com.google.common.primitives.UnsignedBytes.lexicographicalComparator()
                .compare(found.rawKey, upperExclusive) >= 0) {
          break;
        }
        if (found.epoch <= targetBlock) {
          iterator.seek(rangeDataKey(dbName, found.rawKey, targetBlock + 1));
          entry = iterator.next();
          if (entry == null) {
            break;
          }
          RangeDataKey candidate = decodeRangeDataKey(entry.getKey(), databasePrefix);
          if (candidate == null || !Arrays.equals(candidate.rawKey, found.rawKey)) {
            continue;
          }
          found = candidate;
        }
        if (found.epoch <= upperBound) {
          if (result.size() == maxChangedKeys) {
            throw new ArchiveQueryLimitExceededException("changed-key budget exceeded");
          }
          result.add(ServingKeyIndexGeneration.ChangedKey.copyOf(found.rawKey, found.epoch));
        }
        iterator.seek(rangeAfterRawKey(databasePrefix, found.rawKey));
      }
    }
    return Collections.unmodifiableList(result);
  }

  @Override
  public String getGenerationId() {
    return descriptor.generationId;
  }

  @Override
  public long getIndexedFrom() {
    return descriptor.indexedFrom;
  }

  @Override
  public long getIndexedThrough() {
    return descriptor.indexedThrough;
  }

  @Override
  public byte[] getHeadHash() {
    return Arrays.copyOf(descriptor.headHash, descriptor.headHash.length);
  }

  @Override
  public byte[] getAuthoritativePrefixDigest() {
    return Arrays.copyOf(descriptor.sourceDigest, descriptor.sourceDigest.length);
  }

  public List<String> getParticipatingDatabases() {
    return descriptor.participants;
  }

  public String getScopeIdentity() {
    return descriptor.scopeIdentity;
  }

  public long getKeyChangeCount() {
    return descriptor.keyChanges;
  }

  public byte[] getLatestSourceIdentityDigest() {
    return Arrays.copyOf(descriptor.latestSourceIdentityDigest,
        descriptor.latestSourceIdentityDigest.length);
  }

  public boolean isLatestSourceIdentityBound() {
    for (byte value : descriptor.latestSourceIdentityDigest) {
      if (value != 0) {
        return true;
      }
    }
    return false;
  }

  public boolean supportsRangeQueries() {
    return descriptor.formatVersion == VERSION;
  }

  public boolean isExactOnlyFormat() {
    return descriptor.formatVersion == EXACT_VERSION;
  }

  public PersistentStoreCoverage getPersistentStoreCoverage(String dbName) throws IOException {
    ensureOpen();
    if (!isExactOnlyFormat()) {
      throw new ArchivePersistenceException("Serving generation has no durable Store coverage");
    }
    byte[] encoded = database.get(storeCoverageKey(dbName));
    PersistentStoreCoverage coverage = decodeCoverage(encoded);
    if (!coverage.dbName.equals(dbName)
        || coverage.indexedFrom != descriptor.indexedFrom
        || coverage.indexedThrough != descriptor.indexedThrough
        || !Arrays.equals(coverage.headHash, descriptor.headHash)
        || !Arrays.equals(coverage.sourceDigest, descriptor.sourceDigest)
        || !coverage.generationId.equals(descriptor.generationId)) {
      throw new ArchivePersistenceException("Serving Store coverage identity mismatch");
    }
    return coverage;
  }

  /** Performs an explicit read-only scan of v5 metadata for measured observability. */
  public synchronized GenerationStatistics inspectStatistics() throws IOException {
    return inspectStatistics(this::readLongProperty);
  }

  synchronized GenerationStatistics inspectStatistics(RocksPropertyReader propertyReader)
      throws IOException {
    ensureOpen();
    Objects.requireNonNull(propertyReader, "propertyReader");
    if (!isExactOnlyFormat()) {
      throw new ArchivePersistenceException("Serving statistics require exact-only format");
    }
    Map<String, StoreStatistics> stores = new LinkedHashMap<>();
    for (String participant : descriptor.participants) {
      stores.put(participant, inspectStore(participant));
    }
    long measuredChanges = stores.values().stream()
        .mapToLong(StoreStatistics::getChangeEntryCount).sum();
    if (measuredChanges != descriptor.keyChanges) {
      throw new ArchivePersistenceException(
          "Serving statistics differ from generation change count");
    }
    FileSizeMeasurement files = measureGenerationFiles(directory);
    EngineStatistics engine = new EngineStatistics(
        readProperty(propertyReader, ESTIMATED_LIVE_DATA_SIZE),
        readProperty(propertyReader, TOTAL_SST_FILES_SIZE),
        readProperty(propertyReader, PENDING_COMPACTION_BYTES));
    return new GenerationStatistics(descriptor.generationId, descriptor.indexedFrom,
        descriptor.indexedThrough, stores, files.apparentBytes, files.allocatedBytes,
        files.allocatedExact, engine);
  }

  Path getDirectory() {
    return directory;
  }

  Engine getEngine() {
    return engine;
  }

  @Override
  public synchronized void close() throws IOException {
    if (!closed) {
      closed = true;
      try {
        database.close();
      } finally {
        release.run();
      }
    }
  }

  private void validateCoverage(String dbName, long targetBlock, long upperBound) {
    if (Collections.binarySearch(descriptor.participants, dbName) < 0) {
      throw new IllegalArgumentException("Database is outside serving index coverage: " + dbName);
    }
    if (targetBlock < descriptor.indexedFrom || targetBlock > upperBound
        || upperBound > descriptor.indexedThrough) {
      throw new IllegalArgumentException("Query range is outside serving index coverage");
    }
  }

  private void ensureOpen() {
    if (closed) {
      throw new IllegalStateException("Serving index generation is closed");
    }
  }

  private StoreStatistics inspectStore(String dbName) throws IOException {
    byte[] metaPrefix = exactPartitionPrefix(KEY_META_PREFIX, dbName);
    byte[] pagePrefix = exactPartitionPrefix(KEY_PAGE_PREFIX, dbName);
    long keyMetadata = 0;
    long inlineKeys = 0;
    long pagedKeys = 0;
    long changeEntries = 0;
    long expectedPagedEntries = 0;
    long pages = 0;
    long pagedEntries = 0;
    long logicalBytes = 0;
    try (ArchiveIndexStorage.Cursor iterator = database.cursor()) {
      iterator.seek(metaPrefix);
      ArchiveIndexStorage.KeyValue entry;
      while ((entry = iterator.next()) != null && startsWith(entry.getKey(), metaPrefix)) {
        byte[] key = entry.getKey();
        byte[] value = entry.getValue();
        KeyMeta meta = decodeKeyMeta(value);
        if (meta.mode == PAGED_DIRECTORY) {
          byte[] directoryKey = Arrays.copyOf(key, key.length);
          directoryKey[0] = ServingIndexKeyCodec.KEY_PAGE_DIRECTORY_PREFIX;
          ServingIndexRecordCodec.decodePageDirectory(database.get(directoryKey),
              pageCount(meta.count), meta.lastEpoch);
        }
        keyMetadata++;
        changeEntries += meta.count;
        logicalBytes += key.length + value.length;
        if (meta.mode == INLINE) {
          inlineKeys++;
        } else {
          pagedKeys++;
          expectedPagedEntries += meta.count;
        }
      }
    }
    try (ArchiveIndexStorage.Cursor iterator = database.cursor()) {
      iterator.seek(pagePrefix);
      ArchiveIndexStorage.KeyValue entry;
      while ((entry = iterator.next()) != null && startsWith(entry.getKey(), pagePrefix)) {
        byte[] key = entry.getKey();
        byte[] value = entry.getValue();
        pages++;
        pagedEntries += decodeEpochPage(value).length;
        logicalBytes += key.length + value.length;
      }
    }
    if (pagedEntries != expectedPagedEntries) {
      throw new ArchivePersistenceException(
          "Serving statistics found inconsistent paged entry totals: " + dbName);
    }
    byte[] directoryPrefix = exactPartitionPrefix(
        ServingIndexKeyCodec.KEY_PAGE_DIRECTORY_PREFIX, dbName);
    try (ArchiveIndexStorage.Cursor iterator = database.cursor()) {
      iterator.seek(directoryPrefix);
      ArchiveIndexStorage.KeyValue entry;
      while ((entry = iterator.next()) != null && startsWith(entry.getKey(), directoryPrefix)) {
        byte[] key = entry.getKey();
        byte[] metaKey = Arrays.copyOf(key, key.length);
        metaKey[0] = KEY_META_PREFIX;
        KeyMeta meta = decodeKeyMeta(database.get(metaKey));
        if (meta.mode != PAGED_DIRECTORY) {
          throw new ArchivePersistenceException("Orphan serving page directory");
        }
        byte[] value = entry.getValue();
        ServingIndexRecordCodec.decodePageDirectory(value, pageCount(meta.count), meta.lastEpoch);
        logicalBytes += key.length + value.length;
      }
    }
    byte[] coverageKey = storeCoverageKey(dbName);
    byte[] coverageValue = database.get(coverageKey);
    decodeCoverage(coverageValue);
    logicalBytes += coverageKey.length + coverageValue.length;
    return new StoreStatistics(dbName, keyMetadata, inlineKeys, pagedKeys, pages,
        changeEntries, logicalBytes);
  }

  private static byte[] exactPartitionPrefix(byte prefix, String dbName) {
    return ServingIndexKeyCodec.exactPartitionPrefix(prefix, dbName);
  }

  private static FileSizeMeasurement measureGenerationFiles(Path root) throws IOException {
    long apparent = 0;
    long allocated = 0;
    boolean exact = true;
    try (Stream<Path> paths = Files.walk(root)) {
      Iterator<Path> iterator = paths.filter(Files::isRegularFile).iterator();
      while (iterator.hasNext()) {
        Path file = iterator.next();
        apparent += Files.size(file);
        if (exact) {
          try {
            Number blocks = (Number) Files.getAttribute(file, "unix:blocks",
                LinkOption.NOFOLLOW_LINKS);
            allocated += blocks.longValue() * 512L;
          } catch (UnsupportedOperationException | IllegalArgumentException failure) {
            exact = false;
          }
        }
      }
    }
    return new FileSizeMeasurement(apparent, exact ? allocated : apparent, exact);
  }

  private OptionalLong readLongProperty(String name) {
    try {
      return database.readLongProperty(name);
    } catch (IOException | IllegalArgumentException failure) {
      return OptionalLong.empty();
    }
  }

  private static LongPropertyMeasurement readProperty(RocksPropertyReader reader, String name)
      throws IOException {
    OptionalLong value = Objects.requireNonNull(reader.read(name), "property value");
    if (value.isPresent() && value.getAsLong() < 0) {
      throw new ArchivePersistenceException("Negative RocksDB property: " + name);
    }
    return value.isPresent()
        ? LongPropertyMeasurement.available(value.getAsLong())
        : LongPropertyMeasurement.unavailable();
  }

  private OptionalLong firstExactChangeAfter(String dbName, byte[] rawKey, long targetBlock,
      long upperBound) throws IOException {
    KeyMeta meta;
    byte[] encoded = database.get(keyMetaKey(dbName, rawKey));
    if (encoded == null) {
      return OptionalLong.empty();
    }
    meta = decodeKeyMeta(encoded);
    if (meta.lastEpoch <= targetBlock || meta.firstEpoch > upperBound) {
      return OptionalLong.empty();
    }
    if (meta.mode == INLINE) {
      return firstChange(meta.inlineEpochs, targetBlock, upperBound);
    }
    int pageCount = pageCount(meta.count);
    if (meta.mode == PAGED) {
      int low = 0;
      int high = pageCount;
      while (low < high) {
        int middle = (low + high) >>> 1;
        if (ServingIndexRecordCodec.lastEpochOf(
            readPageBytes(dbName, rawKey, middle)) <= targetBlock) {
          low = middle + 1;
        } else {
          high = middle;
        }
      }
      if (low == pageCount) {
        return OptionalLong.empty();
      }
      return bounded(ServingIndexRecordCodec.firstEpochGreaterThan(
          readPageBytes(dbName, rawKey, low), targetBlock), upperBound);
    }
    if (meta.mode == PAGED_DIRECTORY) {
      long[] pageMaxHeights = ServingIndexRecordCodec.decodePageDirectory(
          database.get(ServingIndexKeyCodec.keyPageDirectoryKey(dbName, rawKey)),
          pageCount, meta.lastEpoch);
      int pageIndex = firstGreaterIndex(pageMaxHeights, targetBlock);
      if (pageIndex == pageCount) {
        throw new ArchivePersistenceException("Serving directory has no successor page");
      }
      byte[] encodedPage = readPageBytes(dbName, rawKey, pageIndex);
      int expectedCount = pageIndex == pageCount - 1
          ? (int) ((meta.count - 1) % EPOCHS_PER_PAGE + 1) : EPOCHS_PER_PAGE;
      if (ServingIndexRecordCodec.pageEpochCount(encodedPage) != expectedCount
          || ServingIndexRecordCodec.lastEpochOf(encodedPage) != pageMaxHeights[pageIndex]
          || (pageIndex == 0
              ? ServingIndexRecordCodec.firstEpochOf(encodedPage) != meta.firstEpoch
              : ServingIndexRecordCodec.firstEpochOf(encodedPage)
                  <= pageMaxHeights[pageIndex - 1])) {
        throw new ArchivePersistenceException("Serving directory differs from its page");
      }
      return bounded(ServingIndexRecordCodec.firstEpochGreaterThan(
          encodedPage, targetBlock), upperBound);
    }
    throw new ArchivePersistenceException("Unknown serving key metadata mode");
  }

  private static OptionalLong bounded(OptionalLong first, long upperBound) {
    return first.isPresent() && first.getAsLong() <= upperBound
        ? first : OptionalLong.empty();
  }

  V5HistoryTail archiveTailV5(CommonCheckpointTarget target) throws IOException {
    ensureOpen();
    byte[] encoded = database.get(ARCHIVE_TAIL_KEY_V5);
    if (encoded == null) {
      throw new ArchivePersistenceException("Serving index has no committed V5 Archive tail");
    }
    V5HistoryTail tail = V5HistoryTail.decode(encoded);
    tail.requireTarget(target);
    return tail;
  }

  private byte[] readPageBytes(String dbName, byte[] rawKey, int pageIndex) throws IOException {
    byte[] encoded = database.get(keyPageKey(dbName, rawKey, pageIndex));
    if (encoded == null) {
      throw new ArchivePersistenceException("Exact serving epoch page is missing");
    }
    return encoded;
  }

  private static long applyExactPlan(ArchiveIndexStorage.Writer target,
      String generationId,
      ServingIndexIncrementalPlan plan, long coverageFrom, byte[] sourceDigest,
      ExactWriteFaultHook faultHook) throws IOException {
    return applyExactPlan(target, generationId, plan, coverageFrom, sourceDigest, faultHook,
        null);
  }

  private static long applyExactPlan(ArchiveIndexStorage.Writer target,
      String generationId, ServingIndexIncrementalPlan plan, long coverageFrom, byte[] sourceDigest,
      ExactWriteFaultHook faultHook,
      java.util.function.LongFunction<ArchiveIndexStorage.Mutation> publication)
      throws IOException {
    long groupStarted = System.nanoTime();
    Map<ExactKey, List<Long>> changes = new LinkedHashMap<>();
    for (Map.Entry<String, List<ServingIndexIncrementalPlan.KeyChange>> database
        : plan.getChangesByDatabase().entrySet()) {
      for (ServingIndexIncrementalPlan.KeyChange change : database.getValue()) {
        ExactKey key = new ExactKey(database.getKey(), change.getRawKey());
        changes.computeIfAbsent(key, ignored -> new ArrayList<>()).add(change.getEpoch());
      }
    }
    ServingIndexTiming.record(ServingIndexTiming.Stage.GROUP, groupStarted);
    long buildStarted = System.nanoTime();
    List<ArchiveIndexStorage.Mutation> mutations = publication == null
        ? new ArrayList<>() : new BoundedMutations();
    for (Map.Entry<ExactKey, List<Long>> entry : changes.entrySet()) {
      appendExactChanges(target, mutations, entry.getKey(), entry.getValue(), Long.MAX_VALUE);
    }
    for (String database : plan.getParticipatingDatabases()) {
      PersistentStoreCoverage coverage = new PersistentStoreCoverage(database,
          coverageFrom, plan.getIndexedThrough(), plan.getHeadHash(), sourceDigest,
          generationId, comparatorId(database));
      mutations.add(ArchiveIndexStorage.put(storeCoverageKey(database),
          encodeCoverage(coverage)));
    }
    long added = changes.values().stream().mapToLong(List::size).sum();
    if (publication != null) {
      mutations.add(publication.apply(added));
    }
    ServingIndexTiming.record(ServingIndexTiming.Stage.BUILD, buildStarted);
    ServingIndexTiming.work(added, changes.size(), mutations.stream()
        .mapToLong(ArchiveIndexStorage.Mutation::estimatedBytes).sum());
    faultHook.beforeWrite();
    long writeStarted = System.nanoTime();
    try {
      target.write(mutations, true);
    } finally {
      ServingIndexTiming.record(ServingIndexTiming.Stage.WRITE_SYNC, writeStarted);
    }
    return added;
  }

  /** A single physical sync batch, including its durable progress record. */
  private static final class BoundedMutations
      extends ArrayList<ArchiveIndexStorage.Mutation> {
    private long bytes;

    @Override
    public boolean add(ArchiveIndexStorage.Mutation mutation) {
      if (size() >= 500_000 || mutation.estimatedBytes() > 64L * 1024 * 1024 - bytes) {
        throw new IllegalArgumentException("Serving write batch budget exceeded");
      }
      bytes += mutation.estimatedBytes();
      return super.add(mutation);
    }
  }

  /** Removes only the obsolete authority alias, without reading derived serving progress. */
  static void retireLegacyArchiveTail(Path directory, Engine engine) throws IOException {
    if (!Files.isDirectory(directory.resolve(DATABASE), LinkOption.NOFOLLOW_LINKS)) {
      return;
    }
    StateArchiveIndexEngineManifest.require(directory, engine);
    try (ArchiveIndexStorage.Writer writer =
        ArchiveIndexStorage.openWriter(directory.resolve(DATABASE), engine)) {
      if (writer.get(ARCHIVE_TAIL_KEY_V5) != null) {
        writer.write(Collections.singletonList(
            ArchiveIndexStorage.delete(ARCHIVE_TAIL_KEY_V5)), true);
      }
    }
  }

  /**
   * Versioned single-DB layout. Pages and the descriptor commit in the same sync batch;
   * no filesystem generation or second database is involved in normal advancement.
   */
  static final class MutableIndex implements java.io.Closeable {
    private final Path directory;
    private final Engine engine;
    private final ArchiveIndexStorage.Writer writer;
    private volatile Descriptor descriptor;
    private volatile boolean failed;
    private volatile boolean closed;

    MutableIndex(Path directory, Engine engine) throws IOException {
      this.directory = directory;
      this.engine = engine;
      Files.createDirectories(directory);
      StateArchiveIndexEngineManifest.openOrCreate(directory, engine);
      writer = ArchiveIndexStorage.openWriter(directory.resolve(DATABASE), engine);
      try {
        byte[] encoded = writer.get(PROGRESS_KEY);
        if (encoded != null) {
          descriptor = decodeDescriptor(encoded);
          if (descriptor.formatVersion != EXACT_VERSION) {
            throw new IOException("Unsupported mutable serving descriptor");
          }
          try (PersistentServingKeyIndexGeneration ignored = pin()) {
            // Validate coverage against the progress in the same database snapshot.
          }
        } else {
          try (ArchiveIndexStorage.Reader reader =
              ArchiveIndexStorage.openReader(directory.resolve(DATABASE), engine);
              ArchiveIndexStorage.Cursor cursor = reader.cursor()) {
            cursor.seek(new byte[0]);
            ArchiveIndexStorage.KeyValue entry;
            while ((entry = cursor.next()) != null) {
              if (Arrays.equals(entry.getKey(), ARCHIVE_TAIL_KEY_V5)) {
                V5HistoryTail.decode(entry.getValue());
              } else {
                throw new IOException("Serving data exists without atomic progress");
              }
            }
          }
        }
        ArchiveFileDurability.syncDirectory(directory);
        ArchiveFileDurability.syncDirectory(directory.getParent());
      } catch (IOException | RuntimeException failure) {
        writer.close();
        throw failure;
      }
    }

    long indexedFrom() {
      return descriptor == null ? -1 : descriptor.indexedFrom;
    }

    long indexedThrough() {
      return descriptor == null ? -1 : descriptor.indexedThrough;
    }

    byte[] headHash() {
      return descriptor == null ? null : descriptor.headHash.clone();
    }

    String identity() {
      return descriptor == null ? "empty" : descriptor.generationId;
    }

    synchronized void retireLegacyArchiveTail() throws IOException {
      if (writer.get(ARCHIVE_TAIL_KEY_V5) != null) {
        writer.write(Collections.singletonList(
            ArchiveIndexStorage.delete(ARCHIVE_TAIL_KEY_V5)), true);
      }
    }

    synchronized void publishArchiveTailV5(V5HistoryTail tail) throws IOException {
      publishArchiveTailV5(tail, () -> { });
    }

    synchronized void publishArchiveTailV5(V5HistoryTail tail,
        ExactWriteFaultHook beforeWrite) throws IOException {
      requireHealthy();
      V5HistoryTail replacement = Objects.requireNonNull(tail, "tail");
      ExactWriteFaultHook admittedHook = Objects.requireNonNull(beforeWrite, "beforeWrite");
      byte[] encoded = replacement.encode();
      byte[] existing;
      try {
        existing = writer.get(ARCHIVE_TAIL_KEY_V5);
      } catch (IOException | RuntimeException failure) {
        failed = true;
        throw failure;
      }
      if (Arrays.equals(existing, encoded)) {
        return;
      }
      if (existing != null) {
        V5HistoryTail current = V5HistoryTail.decode(existing);
        if (replacement.getFirstBlockNumber() != current.getFirstBlockNumber()
            || replacement.getCommonBlockNumber() <= current.getCommonBlockNumber()) {
          throw new ArchivePersistenceException("V5 Archive tail publication is not monotonic");
        }
      }
      try {
        admittedHook.beforeWrite();
        writer.write(Collections.singletonList(
            ArchiveIndexStorage.put(ARCHIVE_TAIL_KEY_V5, encoded)), true);
      } catch (IOException | RuntimeException failure) {
        failed = true;
        throw failure;
      }
    }

    synchronized V5HistoryTail archiveTailV5(CommonCheckpointTarget target)
        throws IOException {
      requireHealthy();
      byte[] encoded = writer.get(ARCHIVE_TAIL_KEY_V5);
      if (encoded == null) {
        throw new ArchivePersistenceException("Serving index has no committed V5 Archive tail");
      }
      V5HistoryTail tail = V5HistoryTail.decode(encoded);
      tail.requireTarget(target);
      return tail;
    }

    synchronized void append(String identity, ServingIndexIncrementalPlan plan,
        byte[] latestSourceIdentity, ExactWriteFaultHook beforeWrite,
        ExactWriteFaultHook afterWrite) throws IOException {
      requireHealthy();
      validateExactIdentity(identity, plan, latestSourceIdentity);
      if (descriptor != null && (plan.getIndexedFrom() != descriptor.indexedThrough
          || !Arrays.equals(plan.getIndexedFromHash(), descriptor.headHash)
          || !plan.getParticipatingDatabases().equals(descriptor.participants))) {
        throw new IOException("Serving increment does not extend durable I");
      }
      long from = descriptor == null ? plan.getIndexedFrom() : descriptor.indexedFrom;
      long oldChanges = descriptor == null ? 0 : descriptor.keyChanges;
      byte[] digest = rollSourceDigest(descriptor == null ? plan.getSourceSeedDigest()
          : descriptor.sourceDigest, plan.getSourceStepDigests());
      Descriptor[] replacement = new Descriptor[1];
      try {
        applyExactPlan(writer, identity, plan, from, digest, beforeWrite, added -> {
          replacement[0] = new Descriptor(EXACT_VERSION, ArchiveStoreScope.getFormatId(),
              identity, from, plan.getIndexedThrough(), plan.getHeadHash(), digest,
              latestSourceIdentity, plan.getParticipatingDatabases(), oldChanges + added);
          return ArchiveIndexStorage.put(PROGRESS_KEY, encodeDescriptor(replacement[0]));
        });
        afterWrite.beforeWrite();
        descriptor = replacement[0];
      } catch (IOException | RuntimeException failure) {
        // A lost acknowledgement may have committed. Only reopening may resolve durable I.
        failed = true;
        throw failure;
      }
    }

    /**
     * Lock-free lease capture (P04 pattern extended to the serving-index build side): pages and
     * the descriptor commit as one atomic sync batch, so a request-owned snapshot reader never
     * observes a torn state, and pinning never waits behind {@link #append}'s write I/O.
     * Only volatile fields and the request-owned snapshot are touched; a concurrent close()
     * may still fail this call closed, which callers must treat as unavailable.
     */
    PersistentServingKeyIndexGeneration pin() throws IOException {
      requireHealthy();
      ArchiveIndexStorage.Reader reader =
          ArchiveIndexStorage.openReader(directory.resolve(DATABASE), engine);
      try {
        byte[] encoded = reader.get(PROGRESS_KEY);
        if (encoded == null) {
          throw new IOException("Serving index has no committed coverage");
        }
        Descriptor snapshot = decodeDescriptor(encoded);
        validateExactStoreCoverage(reader, snapshot);
        return new PersistentServingKeyIndexGeneration(directory, snapshot, engine, reader);
      } catch (IOException | RuntimeException failure) {
        reader.close();
        throw failure;
      }
    }

    private void requireHealthy() throws IOException {
      if (closed || failed) {
        throw new IOException("Serving index requires close and recovery");
      }
    }

    @Override
    public synchronized void close() throws IOException {
      if (!closed) {
        closed = true;
        writer.close();
      }
    }
  }

  /** A query generation over a caller-owned snapshot reader (serving lease, ch04 §3.10.1). */
  static PersistentServingKeyIndexGeneration overSnapshot(Path directory, Descriptor descriptor,
      Engine engine, ArchiveIndexStorage.Reader reader) {
    return new PersistentServingKeyIndexGeneration(directory, descriptor, engine, reader);
  }

  private PersistentServingKeyIndexGeneration(Path directory, Descriptor descriptor,
      Engine engine, ArchiveIndexStorage.Reader reader) {
    this.directory = directory;
    this.descriptor = descriptor;
    this.engine = engine;
    this.database = reader;
    this.release = () -> { };
  }

  static PersistentServingKeyIndexGeneration overSnapshot(Path directory, Descriptor descriptor,
      Engine engine, ArchiveIndexStorage.Reader reader, Runnable release) {
    return new PersistentServingKeyIndexGeneration(directory, descriptor, engine, reader, release);
  }

  private PersistentServingKeyIndexGeneration(Path directory, Descriptor descriptor,
      Engine engine, ArchiveIndexStorage.Reader reader, Runnable release) {
    this.directory = directory;
    this.descriptor = descriptor;
    this.engine = engine;
    this.database = reader;
    this.release = release;
  }

  static final class RuntimeBuilder implements ServingRuntimeAccess.Builder {

    private final Path directory;
    private final Engine engine;
    private final ArchiveIndexStorage.Writer writer;
    private Descriptor descriptor;
    private boolean closed;

    private RuntimeBuilder(Path directory, Engine engine,
        ArchiveIndexStorage.Writer writer, Descriptor descriptor) {
      this.directory = directory;
      this.engine = engine;
      this.writer = writer;
      this.descriptor = descriptor;
    }

    private static RuntimeBuilder open(Path directory,
        PersistentServingKeyIndexGeneration source) throws IOException {
      Objects.requireNonNull(directory, "directory");
      requireReplaceableBuilderDirectory(directory);
      deleteBuilderDirectory(directory);
      Files.createDirectories(directory);
      StateArchiveIndexEngineManifest.openOrCreate(directory, source.engine);
      ArchiveIndexStorage.Writer writer = null;
      try {
        ArchiveIndexStorage.checkpointImmutable(source.directory.resolve(DATABASE),
            directory.resolve(DATABASE), source.engine);
        writer = ArchiveIndexStorage.openWriter(directory.resolve(DATABASE), source.engine);
        return new RuntimeBuilder(directory, source.engine, writer, source.descriptor);
      } catch (IOException | RuntimeException failure) {
        if (writer != null) {
          try {
            writer.close();
          } catch (IOException closeFailure) {
            failure.addSuppressed(closeFailure);
          }
        }
        throw failure;
      }
    }

    @Override
    public synchronized PersistentServingKeyIndexGeneration extendExact(Path shadow,
        String generationId, ServingIndexIncrementalPlan plan,
        byte[] latestSourceIdentityDigest) throws IOException {
      ensureOpen();
      validateExactIdentity(generationId, plan, latestSourceIdentityDigest);
      if (plan.getIndexedFrom() != descriptor.indexedThrough
          || !Arrays.equals(plan.getIndexedFromHash(), descriptor.headHash)
          || !plan.getParticipatingDatabases().equals(descriptor.participants)) {
        throw new IllegalArgumentException("Exact serving increment does not extend runtime I");
      }
      if (Files.exists(shadow, LinkOption.NOFOLLOW_LINKS)) {
        throw new IllegalArgumentException("Serving generation directory already exists");
      }
      byte[] sourceDigest = rollSourceDigest(descriptor.sourceDigest,
          plan.getSourceStepDigests());
      long added = applyExactPlan(writer, generationId, plan, descriptor.indexedFrom,
          sourceDigest, () -> { });
      Descriptor replacement = new Descriptor(EXACT_VERSION, descriptor.scopeIdentity,
          generationId, descriptor.indexedFrom, plan.getIndexedThrough(), plan.getHeadHash(),
          sourceDigest, latestSourceIdentityDigest, descriptor.participants,
          descriptor.keyChanges + added);
      descriptor = replacement;

      Files.createDirectories(shadow);
      StateArchiveIndexEngineManifest.openOrCreate(shadow, engine);
      ArchiveIndexStorage.checkpoint(directory.resolve(DATABASE),
          shadow.resolve(DATABASE), engine);
      persistDescriptor(shadow, replacement);
      ArchiveFileDurability.syncDirectory(shadow);
      return PersistentServingKeyIndexGeneration.open(shadow, engine);
    }

    @Override
    public synchronized void close() throws IOException {
      if (!closed) {
        closed = true;
        writer.close();
      }
    }

    private void ensureOpen() {
      if (closed) {
        throw new IllegalStateException("Serving runtime builder is closed");
      }
    }

    private static void requireReplaceableBuilderDirectory(Path directory) throws IOException {
      if (!Files.exists(directory, LinkOption.NOFOLLOW_LINKS)) {
        return;
      }
      if (Files.isSymbolicLink(directory)
          || !Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) {
        throw new ArchivePersistenceException(
            "Serving runtime builder path is not a direct directory");
      }
    }

    private static void deleteBuilderDirectory(Path directory) throws IOException {
      if (!Files.exists(directory, LinkOption.NOFOLLOW_LINKS)) {
        return;
      }
      List<Path> paths = new ArrayList<>();
      try (Stream<Path> walk = Files.walk(directory)) {
        walk.sorted(java.util.Comparator.reverseOrder()).forEach(paths::add);
      }
      for (Path path : paths) {
        if (Files.isSymbolicLink(path)) {
          throw new ArchivePersistenceException(
              "Serving runtime builder contains a symbolic link");
        }
        Files.delete(path);
      }
    }
  }

  /**
   * Appends {@code appended} epochs of one key. All mutations of the key (its pages and its
   * KeyMeta, KeyMeta last) are added to {@code batch} together (S-INV-13).
   *
   * <p>R-IDEM (ch04 §3.5.4): with durable progress {@code durableI}, a KeyMeta whose last epoch
   * exceeds {@code durableI} can only be the residue of an interrupted solo batch of block
   * {@code durableI + 1}; that epoch is then already durable together with its pages and is
   * dropped from {@code appended}. Any other {@code lastEpoch > durableI} is INDEX_CORRUPT.
   * {@code Long.MAX_VALUE} disables the rule (legacy generation builders).
   */
  /**
   * Crash recovery for one key of an interrupted multi-batch flush, which wrote whole
   * key-atomic data batches before the final progress publish: the durable state either still
   * sits at or below {@code baseI} (append the replayed epochs normally) or already carries
   * exactly the replayed epochs of {@code (baseI, target]} (verify the suffix and skip).
   * Anything ahead of {@code target} or differing from the replay is corruption.
   */
  static List<ArchiveIndexStorage.Mutation> recoverExactChanges(
      ArchiveIndexStorage.Writer target, ExactKey key, long[] epochs, long baseI,
      long targetThrough) throws IOException {
    byte[] existing;
    long started = System.nanoTime();
    try {
      existing = target.get(keyMetaKey(key.dbName, key.rawKey));
    } finally {
      ServingIndexTiming.record(ServingIndexTiming.Stage.META_GET, started);
    }
    KeyMeta meta = existing == null ? null : decodeKeyMeta(existing);
    // lastEpoch == baseI + 1 is either this flush's already-written single-epoch group
    // (R-IDEM drops it and nothing remains to append) or the legacy solo residue of an
    // earlier version that R-IDEM also absorbs; both must recover, never report corruption.
    if (meta == null || meta.lastEpoch <= baseI || meta.lastEpoch == baseI + 1) {
      List<ArchiveIndexStorage.Mutation> mutations = new ArrayList<>();
      appendExactChanges(target, mutations, key, epochs, baseI);
      return mutations;
    }
    if (meta.lastEpoch > targetThrough) {
      throw new ArchivePersistenceException(
          "Serving flush residue is ahead of the interrupted flush target");
    }
    verifyFlushResidue(target, key, meta, epochs, baseI);
    return new ArrayList<>();
  }

  /** The last {@code expected.length} durable epochs must equal the replay and start above I. */
  private static void verifyFlushResidue(ArchiveIndexStorage.Writer target, ExactKey key,
      KeyMeta meta, long[] expected, long baseI) throws IOException {
    if (meta.count < expected.length) {
      throw residueCorrupt();
    }
    if (meta.mode == INLINE) {
      verifyResidueSuffix(meta.inlineEpochs, meta.inlineEpochs.length - expected.length,
          expected, baseI);
      return;
    }
    if (meta.mode != PAGED) {
      throw new ArchivePersistenceException("Unknown serving key metadata mode");
    }
    // Fixed-size pages: the suffix starts at entry (count - expected.length). When that is a
    // page start, the predecessor lives in the previous page, which is read as well so the
    // "nothing else above I" check still has an entry to look at.
    long suffixStart = meta.count - expected.length;
    int firstPage = (int) (suffixStart / EPOCHS_PER_PAGE);
    if (suffixStart % EPOCHS_PER_PAGE == 0 && firstPage > 0) {
      firstPage--;
    }
    long[] region = new long[(int) (meta.count - (long) firstPage * EPOCHS_PER_PAGE)];
    int filled = 0;
    for (int page = firstPage, pageCount = pageCount(meta.count); page < pageCount; page++) {
      long started = System.nanoTime();
      byte[] encoded;
      try {
        encoded = target.get(keyPageKey(key.dbName, key.rawKey, page));
      } finally {
        ServingIndexTiming.record(ServingIndexTiming.Stage.TAIL_GET, started);
      }
      if (encoded == null) {
        throw new ArchivePersistenceException("Exact serving epoch page is missing");
      }
      long[] epochs = decodeEpochPage(encoded);
      if (filled + epochs.length > region.length) {
        throw residueCorrupt();
      }
      System.arraycopy(epochs, 0, region, filled, epochs.length);
      filled += epochs.length;
    }
    if (filled != region.length) {
      throw residueCorrupt();
    }
    verifyResidueSuffix(region, region.length - expected.length, expected, baseI);
  }

  private static void verifyResidueSuffix(long[] region, int offset, long[] expected,
      long baseI) {
    if (offset < 0) {
      throw residueCorrupt();
    }
    // The entry before the suffix must not already belong to this flush's block range.
    if (offset > 0 && region[offset - 1] > baseI) {
      throw residueCorrupt();
    }
    for (int index = 0; index < expected.length; index++) {
      if (region[offset + index] != expected[index]) {
        throw residueCorrupt();
      }
    }
  }

  private static ArchivePersistenceException residueCorrupt() {
    return new ArchivePersistenceException(
        "Serving flush residue differs from the replayed batch");
  }

  /**
   * Appends {@code appended} epochs of one key. All mutations of the key (its pages and its
   * KeyMeta, KeyMeta last) are added to {@code batch} together (S-INV-13).
   *
   * <p>R-IDEM (ch04 §3.5.4): with durable progress {@code durableI}, a KeyMeta whose last epoch
   * exceeds {@code durableI} can only be the residue of an interrupted solo batch of block
   * {@code durableI + 1}; that epoch is then already durable together with its pages and is
   * dropped from {@code appended}. Any other {@code lastEpoch > durableI} is INDEX_CORRUPT.
   * {@code Long.MAX_VALUE} disables the rule (legacy generation builders).
   */
  static void appendExactChanges(ArchiveIndexStorage.Writer target,
      List<ArchiveIndexStorage.Mutation> batch, ExactKey key,
      List<Long> suppliedEpochs, long durableI) throws IOException {
    List<Long> appended = suppliedEpochs;
    byte[] metaKey = keyMetaKey(key.dbName, key.rawKey);
    long metaStarted = System.nanoTime();
    byte[] existing;
    try {
      existing = target.get(metaKey);
    } finally {
      ServingIndexTiming.record(ServingIndexTiming.Stage.META_GET, metaStarted);
    }
    KeyMeta meta = existing == null ? null : decodeKeyMeta(existing);
    if (meta != null && meta.lastEpoch > durableI) {
      if (durableI == Long.MAX_VALUE || meta.lastEpoch != durableI + 1 || appended.isEmpty()
          || appended.get(0) != durableI + 1) {
        throw new ArchivePersistenceException(
            "Serving R-IDEM violated: KeyMeta last epoch is ahead of durable progress");
      }
      if (meta.mode == PAGED_DIRECTORY) {
        ServingIndexRecordCodec.decodePageDirectory(target.get(
            ServingIndexKeyCodec.keyPageDirectoryKey(key.dbName, key.rawKey)),
            pageCount(meta.count), meta.lastEpoch);
      }
      appended = appended.subList(1, appended.size());
      if (appended.isEmpty()) {
        return;
      }
    }
    if (meta == null) {
      requireStrictEpochs(appended, Long.MIN_VALUE);
      if (appended.size() <= INLINE_EPOCH_LIMIT) {
        batch.add(ArchiveIndexStorage.put(metaKey,
            encodeKeyMeta(KeyMeta.inline(toArray(appended)))));
        return;
      }
      Map<Integer, Long> rewrittenPageMaxHeights = new LinkedHashMap<>();
      writeAllPages(batch, key, appended, 0, rewrittenPageMaxHeights);
      appendDirectory(target, batch, key, null, appended.size(),
          appended.get(appended.size() - 1), rewrittenPageMaxHeights);
      batch.add(ArchiveIndexStorage.put(metaKey,
          encodeKeyMeta(KeyMeta.paged(appended.size(), appended.get(0),
              appended.get(appended.size() - 1)))));
      return;
    }
    requireStrictEpochs(appended, meta.lastEpoch);
    if (meta.mode == INLINE && meta.count + appended.size() <= INLINE_EPOCH_LIMIT) {
      List<Long> combined = asList(meta.inlineEpochs);
      combined.addAll(appended);
      batch.add(ArchiveIndexStorage.put(metaKey,
          encodeKeyMeta(KeyMeta.inline(toArray(combined)))));
      return;
    }
    long newCount = meta.count + appended.size();
    if (newCount > (long) Integer.MAX_VALUE * EPOCHS_PER_PAGE) {
      throw new ArchivePersistenceException("Serving page count exceeds addressable range");
    }
    Map<Integer, Long> rewrittenPageMaxHeights = new LinkedHashMap<>();
    if (meta.mode == INLINE) {
      List<Long> combined = asList(meta.inlineEpochs);
      combined.addAll(appended);
      writeAllPages(batch, key, combined, 0, rewrittenPageMaxHeights);
    } else {
      if (meta.count % EPOCHS_PER_PAGE == 0) {
        // A full previous page is immutable; do not read or rewrite it merely to append.
        writeAllPages(batch, key, appended, pageCount(meta.count), rewrittenPageMaxHeights);
      } else {
        // Geth-aligned tail append: reuse the encoded prefix, never decode the old page.
        int lastPageIndex = pageCount(meta.count) - 1;
        long tailStarted = System.nanoTime();
        byte[] encodedPage;
        try {
          encodedPage = target.get(keyPageKey(key.dbName, key.rawKey, lastPageIndex));
        } finally {
          ServingIndexTiming.record(ServingIndexTiming.Stage.TAIL_GET, tailStarted);
        }
        int tailCount = (int) ((meta.count - 1) % EPOCHS_PER_PAGE + 1);
        int fit = StrictMathWrapper.min(appended.size(), EPOCHS_PER_PAGE - tailCount);
        batch.add(ArchiveIndexStorage.put(keyPageKey(key.dbName, key.rawKey, lastPageIndex),
            ServingIndexRecordCodec.appendEpochPage(encodedPage,
                appended.subList(0, fit), tailCount, meta.lastEpoch)));
        rewrittenPageMaxHeights.put(lastPageIndex, appended.get(fit - 1));
        if (appended.size() > fit) {
          writeAllPages(batch, key, appended.subList(fit, appended.size()),
              lastPageIndex + 1, rewrittenPageMaxHeights);
        }
      }
    }
    appendDirectory(target, batch, key, meta, newCount,
        appended.get(appended.size() - 1), rewrittenPageMaxHeights);
    batch.add(ArchiveIndexStorage.put(metaKey,
        encodeKeyMeta(KeyMeta.paged(newCount,
            meta.firstEpoch, appended.get(appended.size() - 1)))));
  }

  /** Primitive-height form used by the parallel appender; the page encoding is unchanged. */
  static void appendExactChanges(ArchiveIndexStorage.Writer target,
      List<ArchiveIndexStorage.Mutation> batch, ExactKey key,
      long[] suppliedEpochs, long durableI) throws IOException {
    appendExactChanges(target, batch, key, asList(suppliedEpochs), durableI);
  }

  private static void writeAllPages(List<ArchiveIndexStorage.Mutation> batch,
      ExactKey key, List<Long> epochs, int firstPageIndex,
      Map<Integer, Long> rewrittenPageMaxHeights) {
    for (int start = 0, page = firstPageIndex; start < epochs.size();
        start += EPOCHS_PER_PAGE, page++) {
      int end = StrictMathWrapper.min(start + EPOCHS_PER_PAGE, epochs.size());
      batch.add(ArchiveIndexStorage.put(keyPageKey(key.dbName, key.rawKey, page),
          encodeEpochPage(toArray(epochs.subList(start, end)))));
      rewrittenPageMaxHeights.put(page, epochs.get(end - 1));
    }
  }

  /** Directory, rewritten pages and KeyMeta are always emitted into the same key-atomic group. */
  private static void appendDirectory(ArchiveIndexStorage.Writer target,
      List<ArchiveIndexStorage.Mutation> batch, ExactKey key, KeyMeta previous,
      long count, long lastEpoch, Map<Integer, Long> rewrittenPageMaxHeights) throws IOException {
    int newPageCount = pageCount(count);
    if (newPageCount < ServingIndexRecordCodec.DIRECTORY_MIN_PAGES) {
      return;
    }
    byte[] directoryKey = ServingIndexKeyCodec.keyPageDirectoryKey(key.dbName, key.rawKey);
    long[] pageMaxHeights = new long[newPageCount];
    int previousPageCount = previous == null || previous.mode == INLINE
        ? 0 : pageCount(previous.count);
    if (previous != null && previous.mode == PAGED_DIRECTORY) {
      long[] previousPageMaxHeights = ServingIndexRecordCodec.decodePageDirectory(
          target.get(directoryKey), previousPageCount, previous.lastEpoch);
      System.arraycopy(previousPageMaxHeights, 0, pageMaxHeights, 0,
          previousPageMaxHeights.length);
    } else {
      // First directory: read only the anchor/last heights of pages not rewritten here.
      for (int index = 0; index < previousPageCount; index++) {
        if (!rewrittenPageMaxHeights.containsKey(index)) {
          byte[] encodedPage = target.get(keyPageKey(key.dbName, key.rawKey, index));
          int expectedCount = index == previousPageCount - 1
              ? (int) ((previous.count - 1) % EPOCHS_PER_PAGE + 1) : EPOCHS_PER_PAGE;
          if (ServingIndexRecordCodec.pageEpochCount(encodedPage) != expectedCount
              || index == 0
                  && ServingIndexRecordCodec.firstEpochOf(encodedPage) != previous.firstEpoch
              || index == previousPageCount - 1
                  && ServingIndexRecordCodec.lastEpochOf(encodedPage) != previous.lastEpoch
              || index > 0
                  && ServingIndexRecordCodec.firstEpochOf(encodedPage)
                      <= pageMaxHeights[index - 1]) {
            throw new ArchivePersistenceException("Serving page differs from metadata");
          }
          pageMaxHeights[index] = ServingIndexRecordCodec.lastEpochOf(encodedPage);
        }
      }
    }
    rewrittenPageMaxHeights.forEach((index, maxHeight) -> pageMaxHeights[index] = maxHeight);
    if (pageMaxHeights[newPageCount - 1] != lastEpoch) {
      throw new ArchivePersistenceException("Serving append directory endpoint differs");
    }
    batch.add(ArchiveIndexStorage.put(directoryKey,
        ServingIndexRecordCodec.encodePageDirectory(pageMaxHeights, count)));
  }

  static byte[] keyMetaKey(String dbName, byte[] rawKey) {
    return ServingIndexKeyCodec.keyMetaKey(dbName, rawKey);
  }

  private static byte[] keyPageKey(String dbName, byte[] rawKey, int pageIndex) {
    return ServingIndexKeyCodec.keyPageKey(dbName, rawKey, pageIndex);
  }

  private static byte[] exactKey(byte prefix, String dbName, byte[] rawKey, Integer pageIndex) {
    return ServingIndexKeyCodec.exactKey(prefix, dbName, rawKey, pageIndex);
  }

  static byte[] storeCoverageKey(String dbName) {
    return ServingIndexKeyCodec.storeCoverageKey(dbName);
  }

  private static byte[] encodeKeyMeta(KeyMeta meta) {
    return ServingIndexRecordCodec.encodeKeyMeta(meta);
  }

  private static KeyMeta decodeKeyMeta(byte[] encoded) {
    return ServingIndexRecordCodec.decodeKeyMeta(encoded, KeyMeta::new);
  }

  private static byte[] encodeEpochPage(long[] epochs) {
    return ServingIndexRecordCodec.encodeEpochPage(epochs);
  }

  private static long[] decodeEpochPage(byte[] encoded) {
    return ServingIndexRecordCodec.decodeEpochPage(encoded);
  }

  static byte[] encodeCoverage(PersistentStoreCoverage coverage) {
    return ServingIndexRecordCodec.encodeCoverage(coverage);
  }

  static PersistentStoreCoverage decodeCoverage(byte[] encoded) {
    return ServingIndexRecordCodec.decodeCoverage(encoded, PersistentStoreCoverage::new);
  }

  static void validateExactStoreCoverage(ArchiveIndexStorage.Reader database,
      Descriptor descriptor) throws IOException {
    for (String participant : descriptor.participants) {
      PersistentStoreCoverage coverage = decodeCoverage(database.get(
          storeCoverageKey(participant)));
      if (!participant.equals(coverage.dbName)
          || coverage.indexedFrom != descriptor.indexedFrom
          || coverage.indexedThrough != descriptor.indexedThrough
          || !Arrays.equals(coverage.headHash, descriptor.headHash)
          || !Arrays.equals(coverage.sourceDigest, descriptor.sourceDigest)
          || !coverage.generationId.equals(descriptor.generationId)
          || !coverage.comparatorId.equals(comparatorId(participant))) {
        throw new ArchivePersistenceException("Serving Store coverage identity mismatch");
      }
    }
  }

  private static void requireStrictEpochs(List<Long> epochs, long previous) {
    ServingIndexRecordCodec.requireStrictEpochs(epochs, previous);
  }

  private static int pageCount(long count) {
    if (count <= 0 || (count - 1) / EPOCHS_PER_PAGE >= Integer.MAX_VALUE) {
      throw new ArchivePersistenceException("Invalid serving page count");
    }
    return (int) ((count - 1) / EPOCHS_PER_PAGE + 1);
  }

  private static long[] toArray(List<Long> epochs) {
    long[] result = new long[epochs.size()];
    for (int i = 0; i < epochs.size(); i++) {
      result[i] = epochs.get(i);
    }
    return result;
  }

  private static List<Long> asList(long[] epochs) {
    List<Long> result = new ArrayList<>(epochs.length);
    for (long epoch : epochs) {
      result.add(epoch);
    }
    return result;
  }

  private static OptionalLong firstChange(long[] epochs, long target, long upperBound) {
    int index = firstGreaterIndex(epochs, target);
    return index < epochs.length && epochs[index] <= upperBound
        ? OptionalLong.of(epochs[index]) : OptionalLong.empty();
  }

  private static int firstGreaterIndex(long[] epochs, long target) {
    int low = 0;
    int high = epochs.length;
    while (low < high) {
      int middle = (low + high) >>> 1;
      if (epochs[middle] <= target) {
        low = middle + 1;
      } else {
        high = middle;
      }
    }
    return low;
  }

  private static byte[] rollingDigest(byte[] previous, byte[] delta) {
    MessageDigest digest = sha256();
    digest.update(previous);
    digest.update(delta);
    return digest.digest();
  }

  static byte[] rollSourceDigest(byte[] seed, List<byte[]> steps) {
    byte[] result = Arrays.copyOf(seed, seed.length);
    for (byte[] step : steps) {
      result = rollingDigest(result, step);
    }
    return result;
  }

  static byte[] sourceDigestForRebuild(ServingIndexIncrementalPlan plan) {
    Objects.requireNonNull(plan, "plan");
    return rollSourceDigest(plan.getSourceSeedDigest(), plan.getSourceStepDigests());
  }

  static String comparatorId(String dbName) {
    return "market_pair_price_to_order".equals(dbName)
        ? "MARKET_PRICE_V1" : "UNSIGNED_RAW_V1";
  }

  private static Engine configuredEngine() {
    return ArchiveIndexStorage.configuredEngine();
  }

  private static void validateExactIdentity(String generationId,
      ServingIndexIncrementalPlan plan, byte[] latestSourceIdentityDigest) {
    if (generationId == null || generationId.isEmpty()) {
      throw new IllegalArgumentException("generationId must not be empty");
    }
    requireHash(latestSourceIdentityDigest, "latestSourceIdentityDigest");
    ArchiveStoreScope.requireExactParticipants(
        plan.getParticipatingDatabases());
  }

  private static byte[] dataKey(String dbName, byte[] rawKey, long epoch) {
    return ServingIndexKeyCodec.dataKey(dbName, rawKey, epoch);
  }

  private static byte[] dataPrefix(String dbName, byte[] rawKey) {
    return ServingIndexKeyCodec.dataPrefix(dbName, rawKey);
  }

  private static byte[] rangeDataKey(String dbName, byte[] rawKey, long epoch) {
    return ServingIndexKeyCodec.rangeDataKey(dbName, rawKey, epoch);
  }

  private static byte[] rangeDatabasePrefix(String dbName) {
    return ServingIndexKeyCodec.rangeDatabasePrefix(dbName);
  }

  private static byte[] encodeRangeRawKey(byte[] rawKey) {
    return ServingIndexKeyCodec.encodeRangeRawKey(rawKey);
  }

  private static byte[] rangeAfterRawKey(byte[] databasePrefix, byte[] rawKey) {
    return ServingIndexKeyCodec.rangeAfterRawKey(databasePrefix, rawKey);
  }

  private static RangeDataKey decodeRangeDataKey(byte[] key, byte[] databasePrefix) {
    return ServingIndexKeyCodec.decodeRangeDataKey(key, databasePrefix, RangeDataKey::new);
  }

  private static byte[] concat(byte[] left, byte[] right) {
    return ServingIndexKeyCodec.concat(left, right);
  }

  private static final class RangeDataKey {
    private final byte[] rawKey;
    private final long epoch;

    private RangeDataKey(byte[] rawKey, long epoch) {
      this.rawKey = rawKey;
      this.epoch = epoch;
    }
  }

  private static boolean startsWith(byte[] value, byte[] prefix) {
    return ServingIndexKeyCodec.startsWith(value, prefix);
  }

  private static void validateNext(HistoryCommitMarker marker, long previousEpoch,
      long previousBlock, byte[] previousHash, List<String> participants) {
    BlockSnapshotMeta meta = marker.getMeta();
    if (marker.getPreviousEpoch() != previousEpoch || meta.getEpoch() != previousEpoch + 1
        || meta.getBlockNumber() != previousBlock + 1
        || !Arrays.equals(meta.getParentHash(), previousHash)
        || !participants.equals(marker.getDatabases())) {
      throw new IllegalArgumentException("Serving index source commit prefix is inconsistent");
    }
  }

  private static void validateMarker(HistoryCommitMarker marker, HistoryIndexRecord record,
      List<String> participants) {
    if (record == null || !marker.getMeta().equals(record.getMeta())
        || !same(marker.getHistoryLocation(), record.getHistoryLocation())) {
      throw new IllegalArgumentException(
          "Commit marker does not match authoritative history index record");
    }
    for (HistoryIndexRecord.KeyGroup group : record.getGroups()) {
      if (Collections.binarySearch(participants, group.getDbName()) < 0) {
        throw new IllegalArgumentException("History index contains an unknown database");
      }
    }
  }

  private static boolean same(HistoryLocation left, HistoryLocation right) {
    return left.getSegmentId() == right.getSegmentId()
        && left.getOffset() == right.getOffset()
        && left.getRecordLength() == right.getRecordLength()
        && left.getBodyChecksum() == right.getBodyChecksum()
        && Arrays.equals(left.getBodyDigest(), right.getBodyDigest());
  }

  private static List<String> sortedParticipants(List<String> databases) {
    return ServingIndexRecordCodec.sortedParticipants(databases);
  }

  private static void updateSourceDigest(MessageDigest digest, HistoryCommitMarker marker) {
    updateLong(digest, marker.getMeta().getEpoch());
    updateLong(digest, marker.getMeta().getBlockNumber());
    digest.update(marker.getMeta().getBlockHash());
    digest.update(marker.getMeta().getParentHash());
    updateLong(digest, marker.getIndexLocation().getOffset());
    updateLong(digest, marker.getIndexLocation().getRecordLength());
    digest.update(marker.getIndexLocation().getDigest());
    digest.update(marker.getHistoryLocation().getBodyDigest());
  }

  private static void updateParticipantDigest(MessageDigest digest, List<String> databases) {
    updateLong(digest, databases.size());
    for (String database : databases) {
      byte[] encoded = database.getBytes(StandardCharsets.UTF_8);
      updateLong(digest, encoded.length);
      digest.update(encoded);
    }
  }

  private static void updateStringDigest(MessageDigest digest, String value) {
    byte[] encoded = value.getBytes(StandardCharsets.UTF_8);
    updateLong(digest, encoded.length);
    digest.update(encoded);
  }

  private static void updateLong(MessageDigest digest, long value) {
    digest.update(ByteBuffer.allocate(Long.BYTES).putLong(value).array());
  }

  private static MessageDigest sha256() {
    try {
      return MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("SHA-256 is unavailable", impossible);
    }
  }

  private static void requireHash(byte[] hash, String name) {
    if (hash == null || hash.length != 32) {
      throw new IllegalArgumentException(name + " must be exactly 32 bytes");
    }
  }

  private static void persistDescriptor(Path directory, Descriptor descriptor) throws IOException {
    byte[] encoded = encodeDescriptor(descriptor);
    Path temporary = directory.resolve(MANIFEST_TEMP);
    try (FileChannel channel = FileChannel.open(temporary, StandardOpenOption.CREATE,
        StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
      ByteBuffer buffer = ByteBuffer.wrap(encoded);
      while (buffer.hasRemaining()) {
        channel.write(buffer);
      }
      channel.force(true);
    }
    try {
      Files.move(temporary, directory.resolve(MANIFEST), StandardCopyOption.ATOMIC_MOVE);
    } catch (AtomicMoveNotSupportedException unsupported) {
      throw new ArchivePersistenceException(
          "Serving index filesystem does not support atomic manifests", unsupported);
    }
  }

  private static Descriptor loadDescriptor(Path directory) throws IOException {
    Path manifest = directory.resolve(MANIFEST);
    if (!Files.isRegularFile(manifest)) {
      throw new ArchivePersistenceException("Serving index generation manifest is missing");
    }
    try {
      return decodeDescriptor(Files.readAllBytes(manifest));
    } catch (IllegalArgumentException invalid) {
      throw new ArchivePersistenceException("Serving index generation manifest is corrupt",
          invalid);
    }
  }

  static byte[] encodeDescriptor(Descriptor descriptor) {
    return ServingIndexRecordCodec.encodeDescriptor(descriptor);
  }

  static Descriptor decodeDescriptor(byte[] encoded) {
    return ServingIndexRecordCodec.decodeDescriptor(encoded, Descriptor::new);
  }

  static final class Descriptor implements ServingIndexRecordCodec.DescriptorView {
    private final short formatVersion;
    private final String scopeIdentity;
    private final String generationId;
    private final long indexedFrom;
    private final long indexedThrough;
    private final byte[] headHash;
    private final byte[] sourceDigest;
    private final byte[] latestSourceIdentityDigest;
    private final List<String> participants;
    private final long keyChanges;

    Descriptor(short formatVersion, String scopeIdentity, String generationId,
        long indexedFrom,
        long indexedThrough,
        byte[] headHash, byte[] sourceDigest, byte[] latestSourceIdentityDigest,
        List<String> participants, long keyChanges) {
      this.formatVersion = formatVersion;
      this.scopeIdentity = scopeIdentity;
      this.generationId = generationId;
      this.indexedFrom = indexedFrom;
      this.indexedThrough = indexedThrough;
      this.headHash = Arrays.copyOf(headHash, headHash.length);
      this.sourceDigest = Arrays.copyOf(sourceDigest, sourceDigest.length);
      this.latestSourceIdentityDigest = Arrays.copyOf(latestSourceIdentityDigest,
          latestSourceIdentityDigest.length);
      this.participants = participants;
      this.keyChanges = keyChanges;
    }

    @Override
    public short formatVersion() {
      return formatVersion;
    }

    @Override
    public String scopeIdentity() {
      return scopeIdentity;
    }

    @Override
    public String generationId() {
      return generationId;
    }

    @Override
    public long indexedFrom() {
      return indexedFrom;
    }

    @Override
    public long indexedThrough() {
      return indexedThrough;
    }

    @Override
    public byte[] headHash() {
      return Arrays.copyOf(headHash, headHash.length);
    }

    @Override
    public byte[] sourceDigest() {
      return Arrays.copyOf(sourceDigest, sourceDigest.length);
    }

    @Override
    public byte[] latestSourceIdentityDigest() {
      return Arrays.copyOf(latestSourceIdentityDigest, latestSourceIdentityDigest.length);
    }

    @Override
    public List<String> participants() {
      return participants;
    }

    @Override
    public long keyChanges() {
      return keyChanges;
    }
  }

  @FunctionalInterface
  interface ExactWriteFaultHook {
    void beforeWrite() throws IOException;
  }

  /** Durable completeness identity for one exact-27 Store partition. */
  public static final class PersistentStoreCoverage
      implements ServingIndexRecordCodec.CoverageView {
    private final String dbName;
    private final long indexedFrom;
    private final long indexedThrough;
    private final byte[] headHash;
    private final byte[] sourceDigest;
    private final String generationId;
    private final String comparatorId;

    PersistentStoreCoverage(String dbName, long indexedFrom, long indexedThrough,
        byte[] headHash, byte[] sourceDigest, String generationId, String comparatorId) {
      this.dbName = dbName;
      this.indexedFrom = indexedFrom;
      this.indexedThrough = indexedThrough;
      this.headHash = Arrays.copyOf(headHash, headHash.length);
      this.sourceDigest = Arrays.copyOf(sourceDigest, sourceDigest.length);
      this.generationId = generationId;
      this.comparatorId = comparatorId;
    }

    public String getDbName() {
      return dbName;
    }

    public long getIndexedFrom() {
      return indexedFrom;
    }

    public long getIndexedThrough() {
      return indexedThrough;
    }

    public byte[] getHeadHash() {
      return Arrays.copyOf(headHash, headHash.length);
    }

    public byte[] getSourceDigest() {
      return Arrays.copyOf(sourceDigest, sourceDigest.length);
    }

    public String getGenerationId() {
      return generationId;
    }

    public String getComparatorId() {
      return comparatorId;
    }
  }

  /** Read-only measured statistics for one immutable v5 generation. */
  public static final class GenerationStatistics {
    private final String generationId;
    private final long indexedFrom;
    private final long indexedThrough;
    private final Map<String, StoreStatistics> stores;
    private final long apparentBytes;
    private final long allocatedBytes;
    private final boolean allocatedBytesExact;
    private final EngineStatistics engine;

    private GenerationStatistics(String generationId, long indexedFrom, long indexedThrough,
        Map<String, StoreStatistics> stores, long apparentBytes, long allocatedBytes,
        boolean allocatedBytesExact, EngineStatistics engine) {
      this.generationId = generationId;
      this.indexedFrom = indexedFrom;
      this.indexedThrough = indexedThrough;
      this.stores = Collections.unmodifiableMap(new LinkedHashMap<>(stores));
      this.apparentBytes = apparentBytes;
      this.allocatedBytes = allocatedBytes;
      this.allocatedBytesExact = allocatedBytesExact;
      this.engine = engine;
    }

    public String getGenerationId() {
      return generationId;
    }

    public long getIndexedFrom() {
      return indexedFrom;
    }

    public long getIndexedThrough() {
      return indexedThrough;
    }

    public Map<String, StoreStatistics> getStores() {
      return stores;
    }

    public long getApparentBytes() {
      return apparentBytes;
    }

    public long getAllocatedBytes() {
      return allocatedBytes;
    }

    public boolean isAllocatedBytesExact() {
      return allocatedBytesExact;
    }

    public EngineStatistics getEngine() {
      return engine;
    }
  }

  /** RocksDB properties sampled from the pinned immutable generation. */
  public static final class EngineStatistics {
    private final LongPropertyMeasurement estimatedLiveDataBytes;
    private final LongPropertyMeasurement totalSstBytes;
    private final LongPropertyMeasurement pendingCompactionBytes;

    private EngineStatistics(LongPropertyMeasurement estimatedLiveDataBytes,
        LongPropertyMeasurement totalSstBytes,
        LongPropertyMeasurement pendingCompactionBytes) {
      this.estimatedLiveDataBytes = estimatedLiveDataBytes;
      this.totalSstBytes = totalSstBytes;
      this.pendingCompactionBytes = pendingCompactionBytes;
    }

    public LongPropertyMeasurement getEstimatedLiveDataBytes() {
      return estimatedLiveDataBytes;
    }

    public LongPropertyMeasurement getTotalSstBytes() {
      return totalSstBytes;
    }

    public LongPropertyMeasurement getPendingCompactionBytes() {
      return pendingCompactionBytes;
    }
  }

  /** One property value with an explicit unsupported/unavailable state. */
  public static final class LongPropertyMeasurement {
    private final boolean available;
    private final long value;

    private LongPropertyMeasurement(boolean available, long value) {
      this.available = available;
      this.value = value;
    }

    private static LongPropertyMeasurement available(long value) {
      return new LongPropertyMeasurement(true, value);
    }

    private static LongPropertyMeasurement unavailable() {
      return new LongPropertyMeasurement(false, 0);
    }

    public boolean isAvailable() {
      return available;
    }

    public long getValue() {
      if (!available) {
        throw new IllegalStateException("RocksDB property is unavailable");
      }
      return value;
    }
  }

  /** Logical RocksDB entry statistics for one exact Store partition. */
  public static final class StoreStatistics {
    private final String dbName;
    private final long keyMetadataCount;
    private final long inlineKeyCount;
    private final long pagedKeyCount;
    private final long pageCount;
    private final long changeEntryCount;
    private final long logicalBytes;

    private StoreStatistics(String dbName, long keyMetadataCount, long inlineKeyCount,
        long pagedKeyCount, long pageCount, long changeEntryCount, long logicalBytes) {
      this.dbName = dbName;
      this.keyMetadataCount = keyMetadataCount;
      this.inlineKeyCount = inlineKeyCount;
      this.pagedKeyCount = pagedKeyCount;
      this.pageCount = pageCount;
      this.changeEntryCount = changeEntryCount;
      this.logicalBytes = logicalBytes;
    }

    public String getDbName() {
      return dbName;
    }

    public long getKeyMetadataCount() {
      return keyMetadataCount;
    }

    public long getInlineKeyCount() {
      return inlineKeyCount;
    }

    public long getPagedKeyCount() {
      return pagedKeyCount;
    }

    public long getPageCount() {
      return pageCount;
    }

    public long getChangeEntryCount() {
      return changeEntryCount;
    }

    public long getLogicalBytes() {
      return logicalBytes;
    }
  }

  private static final class FileSizeMeasurement {
    private final long apparentBytes;
    private final long allocatedBytes;
    private final boolean allocatedExact;

    private FileSizeMeasurement(long apparentBytes, long allocatedBytes,
        boolean allocatedExact) {
      this.apparentBytes = apparentBytes;
      this.allocatedBytes = allocatedBytes;
      this.allocatedExact = allocatedExact;
    }
  }

  @FunctionalInterface
  interface RocksPropertyReader {
    OptionalLong read(String name) throws IOException;
  }

  private static final class KeyMeta implements ServingIndexRecordCodec.KeyMetadataView {
    private final byte mode;
    private final long count;
    private final long firstEpoch;
    private final long lastEpoch;
    private final long[] inlineEpochs;

    private KeyMeta(byte mode, long count, long firstEpoch, long lastEpoch,
        long[] inlineEpochs) {
      this.mode = mode;
      this.count = count;
      this.firstEpoch = firstEpoch;
      this.lastEpoch = lastEpoch;
      this.inlineEpochs = inlineEpochs;
    }

    @Override
    public byte mode() {
      return mode;
    }

    @Override
    public long count() {
      return count;
    }

    @Override
    public long firstEpoch() {
      return firstEpoch;
    }

    @Override
    public long lastEpoch() {
      return lastEpoch;
    }

    @Override
    public int inlineEpochCount() {
      return inlineEpochs.length;
    }

    @Override
    public long inlineEpoch(int index) {
      return inlineEpochs[index];
    }

    private static KeyMeta inline(long[] epochs) {
      return new KeyMeta(INLINE, epochs.length, epochs[0], epochs[epochs.length - 1], epochs);
    }

    private static KeyMeta paged(long count, long firstEpoch, long lastEpoch) {
      return new KeyMeta(pageCount(count) >= ServingIndexRecordCodec.DIRECTORY_MIN_PAGES
          ? PAGED_DIRECTORY : PAGED, count, firstEpoch, lastEpoch, null);
    }
  }

  static final class ExactKey {
    private final String dbName;
    private final byte[] rawKey;

    ExactKey(String dbName, byte[] rawKey) {
      this(dbName, rawKey, false);
    }

    /**
     * Takes ownership of a caller-private key copy, e.g. the defensive copy returned by
     * KeyChange.getRawKey(), so grouping copies each changed key once instead of twice.
     */
    static ExactKey owned(String dbName, byte[] privateCopy) {
      return new ExactKey(dbName, privateCopy, true);
    }

    private ExactKey(String dbName, byte[] rawKey, boolean owned) {
      this.dbName = dbName;
      this.rawKey = owned ? rawKey : Arrays.copyOf(rawKey, rawKey.length);
    }

    @Override
    public boolean equals(Object other) {
      if (this == other) {
        return true;
      }
      if (!(other instanceof ExactKey)) {
        return false;
      }
      ExactKey that = (ExactKey) other;
      return dbName.equals(that.dbName) && Arrays.equals(rawKey, that.rawKey);
    }

    @Override
    public int hashCode() {
      return 31 * dbName.hashCode() + Arrays.hashCode(rawKey);
    }
  }
}
