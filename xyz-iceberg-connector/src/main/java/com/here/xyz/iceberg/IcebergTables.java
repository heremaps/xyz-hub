/*
 * Copyright (C) 2017-2026 HERE Europe B.V.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * SPDX-License-Identifier: Apache-2.0
 * License-Filename: LICENSE
 */

package com.here.xyz.iceberg;

import static com.here.xyz.iceberg.FeatureScan.IML_DEPTH;
import static com.here.xyz.responses.XyzError.EXCEPTION;
import static com.here.xyz.responses.XyzError.NOT_IMPLEMENTED;
import static com.here.xyz.responses.XyzError.TIMEOUT;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Expiry;
import com.github.benmanes.caffeine.cache.RemovalCause;
import com.github.benmanes.caffeine.cache.Scheduler;
import com.here.xyz.iceberg.IcebergConnectorConfig.CatalogKey;
import com.here.xyz.models.hub.IcebergLocation;
import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.ToLongFunction;
import java.util.stream.Stream;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.BaseDeleteLoader;
import org.apache.iceberg.data.DeleteLoader;
import org.apache.iceberg.deletes.PositionDeleteIndex;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.types.Type.TypeID;
import org.apache.iceberg.types.Types.NestedField;
import org.apache.iceberg.util.ContentFileUtil;
import org.apache.iceberg.util.StructLikeSet;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.internal.hadoop.metadata.IndexReference;

/**
 * The catalog and the caches of one connector configuration. The Hub creates a new connector instance per request, so the instances
 * of this class are kept in a static cache. An instance which was not used for {@code catalogIdleTimeoutSeconds} is closed and
 * removed, so a changed configuration (or a rotated placeholder value) does not keep the catalog, the thread pool and the caches of
 * the old one.
 */
final class IcebergTables {

  private static final Logger logger = LogManager.getLogger(IcebergTables.class);

  /**
   * The columns whose statistics are kept in the planned scans, used for pruning files, in addition to the filter columns.
   */
  static final List<String> BBOX_STATS_COLUMNS = List.of("bbox.xmin", "bbox.ymin", "bbox.xmax", "bbox.ymax");
  /**
   * The table property of a composite table with the table whose files its seed lists
   */
  static final String BASE_TABLE = "here.base.table";
  /**
   * The table property of a composite table with its depth in the composite chain, the {@code iml_depth} of its own rows: 1 for a
   * composite of a base, 2 for a composite of a composite
   */
  static final String COMPOSITE_DEPTH = "here.composite.depth";
  /**
   * The composite tables without {@link #COMPOSITE_DEPTH} which were logged, so that each is logged once
   */
  private static final Set<String> OLD_COMPOSITES = ConcurrentHashMap.newKeySet();
  private static final int TASK_WEIGHT_BYTES = 2048;
  private static final int MAX_MISSING_ENTRIES = 10_000;
  private static final int MAX_ROW_GROUP_SIZE_ENTRIES = 10_000;
  /**
   * The weight of a cached deletion vector in addition to its serialized size
   */
  private static final int DELETION_VECTOR_OVERHEAD_BYTES = 64;
  private static final Cache<CatalogKey, IcebergTables> INSTANCES = Caffeine.newBuilder()
      .expireAfter(new IdleTimeout())
      .scheduler(Scheduler.systemScheduler())
      .<CatalogKey, IcebergTables>removalListener((key, instance, cause) -> {
        if (instance != null && cause != RemovalCause.REPLACED)
          instance.close();
      })
      .build();

  private final CatalogKey key;
  private final AtomicBoolean closed = new AtomicBoolean();
  private final Catalog catalog;
  private final ExecutorService planningPool;
  private final ExecutorService rangeReadPool;
  private final RangeReader rangeReader;
  private final Cache<TableIdentifier, Table> tables;
  private final Cache<ScanKey, List<FileScanTask>> scans;
  private final Cache<String, byte[]> footers;
  private final Cache<String, PageIndex> pageIndexes;
  /**
   * The deletion vectors by the location, offset and length of their blob
   */
  private final Cache<String, CachedDeletes> deletionVectors;
  /**
   * Tables (by identifier) and refs (by identifier and ref name) which do not exist
   */
  private final Cache<String, Boolean> missing;
  /**
   * The largest projected row group of a snapshot (see {@link FeatureScan#maxRowGroupBytes(long)})
   */
  private final Cache<RowGroupSizeKey, Long> maxRowGroupBytes;

  private IcebergTables(CatalogKey key) {
    this.key = key;
    catalog = CatalogUtil.buildIcebergCatalog(key.catalogName(), key.catalogProperties(), new Configuration());
    planningPool = Executors.newFixedThreadPool(key.planningThreads(), daemonThreads("iceberg-planning-" + key.catalogName()));
    rangeReadPool = Executors.newFixedThreadPool(key.rangeReadThreads(), daemonThreads("iceberg-range-read-" + key.catalogName()));
    rangeReader = new RangeReader(rangeReadPool);
    long maxMemory = Runtime.getRuntime().maxMemory();
    tables = Caffeine.newBuilder()
        .expireAfterWrite(Duration.ofSeconds(key.tableCacheTtlSeconds()))
        .build();
    scans = Caffeine.newBuilder()
        .maximumWeight((long) (maxMemory * key.scanCacheHeapShare()))
        .<ScanKey, List<FileScanTask>>weigher((scanKey, tasks) -> (int) Math.min(Integer.MAX_VALUE,
            (long) Math.max(1, tasks.size()) * TASK_WEIGHT_BYTES))
        .build();
    footers = Caffeine.newBuilder()
        .maximumWeight((long) (maxMemory * key.footerCacheHeapShare()))
        .<String, byte[]>weigher((location, tail) -> tail.length)
        .build();
    pageIndexes = Caffeine.newBuilder()
        .maximumWeight((long) (maxMemory * key.pageIndexCacheHeapShare()))
        .<String, PageIndex>weigher((location, index) -> index.bytes().length)
        .build();
    deletionVectors = Caffeine.newBuilder()
        .maximumWeight((long) (maxMemory * key.deletionVectorCacheHeapShare()))
        .<String, CachedDeletes>weigher((blob, deletes) -> (int) Math.min(Integer.MAX_VALUE,
            deletes.bytes() + DELETION_VECTOR_OVERHEAD_BYTES))
        .build();
    missing = Caffeine.newBuilder()
        .expireAfterWrite(Duration.ofSeconds(key.missingCacheTtlSeconds()))
        .maximumSize(MAX_MISSING_ENTRIES)
        .build();
    maxRowGroupBytes = Caffeine.newBuilder()
        .maximumSize(MAX_ROW_GROUP_SIZE_ENTRIES)
        .build();
  }

  /**
   * Expires an instance {@code catalogIdleTimeoutSeconds} of its key after its last use.
   */
  private static final class IdleTimeout implements Expiry<CatalogKey, IcebergTables> {
    @Override
    public long expireAfterCreate(CatalogKey key, IcebergTables instance, long currentTime) {
      return TimeUnit.SECONDS.toNanos(key.catalogIdleTimeoutSeconds());
    }

    @Override
    public long expireAfterUpdate(CatalogKey key, IcebergTables instance, long currentTime, long currentDuration) {
      return expireAfterCreate(key, instance, currentTime);
    }

    @Override
    public long expireAfterRead(CatalogKey key, IcebergTables instance, long currentTime, long currentDuration) {
      return expireAfterCreate(key, instance, currentTime);
    }
  }

  static IcebergTables forConfig(IcebergConnectorConfig config) {
    return INSTANCES.get(config.catalogKey(), IcebergTables::new);
  }

  /**
   * Removes the instance of the configuration, if there is one, and closes it before it returns (the removal listener closes
   * asynchronously).
   */
  static void close(IcebergConnectorConfig config) {
    IcebergTables instance = INSTANCES.asMap().remove(config.catalogKey());
    if (instance != null)
      instance.close();
  }

  private void close() {
    if (!closed.compareAndSet(false, true))
      return;
    logger.info("Closing the idle Iceberg catalog {}", key);
    planningPool.shutdown();
    rangeReadPool.shutdown();
    tables.invalidateAll();
    scans.invalidateAll();
    footers.invalidateAll();
    pageIndexes.invalidateAll();
    deletionVectors.invalidateAll();
    missing.invalidateAll();
    maxRowGroupBytes.invalidateAll();
    if (catalog instanceof Closeable closeable) {
      try {
        closeable.close();
      }
      catch (IOException | RuntimeException e) {
        logger.warn("Unable to close the Iceberg catalog {}", key, e);
      }
    }
  }

  /**
   * Resolves the tag of the location to its snapshot and returns the data files of that snapshot, with the depth of the table
   * (see {@link #depth(Table, Schema)}).
   * Only tags are accepted: the Hub caches the responses of a version as immutable, and a branch can move.
   * A missing table or ref is remembered for {@code missingCacheTtlSeconds}.
   *
   * @throws NotFoundException if the ref does not exist in the table
   * @throws NoSuchTableException if the table does not exist
   * @throws IllegalArgumentException if the ref is a branch
   * @throws ScanException with NOT_IMPLEMENTED for a composite table exported before {@code iml_depth}, with EXCEPTION for invalid
   *     composite properties
   */
  SnapshotFiles resolve(IcebergLocation location) {
    TableIdentifier identifier = TableIdentifier.of(Namespace.of(location.namespace().split("\\.")), location.table());
    String tableKey = identifier.toString();
    String refKey = tableKey + "@" + location.ref();
    if (missing.getIfPresent(tableKey) != null)
      throw new NoSuchTableException("Table does not exist: %s", identifier);
    if (missing.getIfPresent(refKey) != null)
      throw new NotFoundException("Ref %s does not exist in the Iceberg table %s", location.ref(), identifier);

    Table table = loadTable(identifier, tableKey);
    SnapshotRef ref = table.refs().get(location.ref());
    if (ref == null) {
      //The ref might have been created after the table was cached
      tables.invalidate(identifier);
      table = loadTable(identifier, tableKey);
      ref = table.refs().get(location.ref());
    }
    if (ref == null) {
      missing.put(refKey, Boolean.TRUE);
      throw new NotFoundException("Ref %s does not exist in the Iceberg table %s", location.ref(), identifier);
    }
    if (!ref.isTag())
      throw new IllegalArgumentException("The ref " + location.ref() + " of the Iceberg table " + identifier + " is not a tag");

    long snapshotId = ref.snapshotId();
    Snapshot snapshot = table.snapshot(snapshotId);
    Schema schema = snapshot != null && snapshot.schemaId() != null && table.schemas().containsKey(snapshot.schemaId())
        ? table.schemas().get(snapshot.schemaId())
        : table.schema();
    int depth = depth(table, schema);
    Table scanTable = table;
    List<FileScanTask> tasks = scans.get(new ScanKey(identifier, snapshotId), k -> planFiles(scanTable, schema, snapshotId, depth));
    return new SnapshotFiles(table, schema, snapshotId, tasks, depth, depth > 0 ? schema.findField(IML_DEPTH).fieldId() : -1);
  }

  /**
   * The depth of a table in the composite chain, which is the {@code iml_depth} of the rows it wrote itself: 0 for a base table
   * (no {@value #BASE_TABLE} and no {@value #COMPOSITE_DEPTH}), else the value of {@value #COMPOSITE_DEPTH}, 1 or 2. A row of a
   * composite table with a lower {@code iml_depth} is a feature the composite inherits.
   *
   * @param schema The schema of the snapshot
   * @throws ScanException with NOT_IMPLEMENTED for a composite table exported before {@code iml_depth} (no
   *     {@value #COMPOSITE_DEPTH}), which is logged once per table. With EXCEPTION, logged as an error, for a
   *     {@value #COMPOSITE_DEPTH} without {@value #BASE_TABLE} or other than 1 or 2, or a composite without the {@code INT} column
   *     {@code iml_depth}.
   */
  static int depth(Table table, Schema schema) {
    Map<String, String> properties = table.properties();
    String baseTable = properties.get(BASE_TABLE), depth = properties.get(COMPOSITE_DEPTH);
    if (baseTable == null) {
      if (depth == null)
        return 0;
      throw invalid(table, COMPOSITE_DEPTH + " " + depth + " without " + BASE_TABLE);
    }
    if (depth == null) {
      if (OLD_COMPOSITES.add(table.name()))
        logger.warn("The composite table {} has no {}, it was exported before iml_depth: its reads are not supported until it is "
            + "re-exported", table.name(), COMPOSITE_DEPTH);
      throw new ScanException(NOT_IMPLEMENTED, "Reading the composite table " + table.name() + ", which was exported before "
          + IML_DEPTH + ", is not supported by the Iceberg connector");
    }
    if (!depth.equals("1") && !depth.equals("2"))
      throw invalid(table, COMPOSITE_DEPTH + " " + depth + ", expected 1 or 2");
    NestedField column = schema.findField(IML_DEPTH);
    if (column == null || column.type().typeId() != TypeID.INTEGER)
      throw invalid(table, "the composite table has no INT column " + IML_DEPTH);
    return Integer.parseInt(depth);
  }

  private static ScanException invalid(Table table, String problem) {
    String message = "Invalid Iceberg table " + table.name() + ": " + problem;
    logger.error(message);
    return new ScanException(EXCEPTION, message);
  }

  private Table loadTable(TableIdentifier identifier, String tableKey) {
    try {
      return tables.get(identifier, catalog::loadTable);
    }
    catch (NoSuchTableException | NoSuchNamespaceException e) {
      missing.put(tableKey, Boolean.TRUE);
      throw e;
    }
  }

  /**
   * Opens a data file so that the bytes read count against the budget and the Parquet footer comes from the footer cache.
   */
  TailCachingInputFile dataFile(InputFile file, ReadBudget budget) {
    return new TailCachingInputFile(new CountingInputFile(file, budget), footers, key.footerReadBytes());
  }

  /**
   * The size up to which the two-step reader reads a data file whole, see {@link IcebergConnectorConfig#smallFileBytes()}
   */
  long smallFileBytes() {
    return key.smallFileBytes();
  }

  /**
   * Caches the footer of a data file which was read whole.
   *
   * @param bytes All bytes of the file
   */
  void cacheFooter(String location, byte[] bytes) {
    byte[] tail = TailCachingInputFile.footerTail(bytes);
    if (tail != null)
      footers.put(location, tail);
  }

  /**
   * Loads the position deletes of a data file. A single deletion vector (format version 3) is cached by the location, offset and
   * length of its blob, as it is immutable, so it is read from storage only once.
   *
   * @param open Opens a delete file, so that its reads count against the budget; it is called only for reads from storage
   */
  PositionDeleteIndex positionDeletes(Iterable<DeleteFile> deletes, CharSequence dataFile, Function<DeleteFile, InputFile> open) {
    return positionDeletes(deletes, dataFile, new BaseDeleteLoader(open));
  }

  /**
   * A delete loader for Iceberg's delete filter, which takes deletion vectors from the cache, see
   * {@link #positionDeletes(Iterable, CharSequence, Function)}.
   */
  DeleteLoader deleteLoader(Function<DeleteFile, InputFile> open) {
    BaseDeleteLoader loader = new BaseDeleteLoader(open);
    return new DeleteLoader() {
      @Override
      public StructLikeSet loadEqualityDeletes(Iterable<DeleteFile> deleteFiles, Schema projection) {
        return loader.loadEqualityDeletes(deleteFiles, projection);
      }

      @Override
      public PositionDeleteIndex loadPositionDeletes(Iterable<DeleteFile> deleteFiles, CharSequence filePath) {
        return positionDeletes(deleteFiles, filePath, loader);
      }
    };
  }

  private PositionDeleteIndex positionDeletes(Iterable<DeleteFile> deletes, CharSequence dataFile, BaseDeleteLoader loader) {
    if (!ContentFileUtil.containsSingleDV(deletes))
      return loader.loadPositionDeletes(deletes, dataFile);
    DeleteFile dv = deletes.iterator().next();
    String blob = dv.location() + "#" + dv.contentOffset() + "#" + dv.contentSizeInBytes();
    CachedDeletes cached = deletionVectors.getIfPresent(blob);
    if (cached != null)
      return cached.index();
    PositionDeleteIndex index = loader.loadPositionDeletes(deletes, dataFile);
    deletionVectors.put(blob, new CachedDeletes(index, dv.contentSizeInBytes()));
    return index;
  }

  /**
   * The parallel range reads of the two-step reader
   */
  RangeReader rangeReader() {
    return rangeReader;
  }

  /**
   * The cached tail of a data file (its Parquet footer, see {@link TailCachingInputFile}), or null.
   */
  byte[] cachedTail(String location) {
    return footers.getIfPresent(location);
  }

  /**
   * The cached page index of a data file, or null.
   */
  PageIndex cachedPageIndex(String location) {
    return pageIndexes.getIfPresent(location);
  }

  /**
   * Returns the page index of a data file: the bytes of all its column indexes and offset indexes, which Parquet writes as one
   * region between the last row group and the footer. They are read with one range read, which counts against the budget before
   * it starts, and cached by file location (data files are immutable).
   *
   * @param file The data file, not counting its reads (the bytes count against the budget before the read)
   * @return The page index, or null if the file has none
   */
  PageIndex pageIndex(InputFile file, ParquetMetadata footer, ReadBudget budget) {
    return pageIndex(file, footer, budget, null);
  }

  /**
   * Like {@link #pageIndex(InputFile, ParquetMetadata, ReadBudget)}, but takes the page index from bytes at the end of the file
   * which were read already, if they contain it.
   *
   * @param tail Bytes which end at the end of the file, already counted against the budget, or null
   */
  PageIndex pageIndex(InputFile file, ParquetMetadata footer, ReadBudget budget, byte[] tail) {
    PageIndex cached = pageIndexes.getIfPresent(file.location());
    if (cached != null)
      return cached;
    long[] region = pageIndexRegion(footer);
    if (region == null)
      return null;
    long start = region[0];
    int length = (int) region[1];
    long tailStart = tail == null ? Long.MAX_VALUE : file.getLength() - tail.length;
    byte[] bytes;
    if (start >= tailStart)
      bytes = Arrays.copyOfRange(tail, (int) (start - tailStart), (int) (start - tailStart) + length);
    else {
      budget.reserve(length);
      bytes = rangeReader.read(file, start, length);
    }
    PageIndex index = new PageIndex(start, bytes);
    pageIndexes.put(file.location(), index);
    return index;
  }

  /**
   * The region of the page index of a file: all its column indexes and offset indexes.
   *
   * @return {offset, length}, or null if the file has no page index
   */
  static long[] pageIndexRegion(ParquetMetadata footer) {
    long start = Long.MAX_VALUE, end = 0;
    for (BlockMetaData block : footer.getBlocks())
      for (ColumnChunkMetaData chunk : block.getColumns())
        for (IndexReference reference : new IndexReference[] {chunk.getColumnIndexReference(), chunk.getOffsetIndexReference()})
          if (reference != null) {
            start = Math.min(start, reference.getOffset());
            end = Math.max(end, reference.getOffset() + reference.getLength());
          }
    if (end <= start || end - start > Integer.MAX_VALUE)
      return null;
    return new long[] {start, end - start};
  }

  /**
   * Returns the maximum of {@code fileMax} over the data files of the snapshot, cached per snapshot and projection. The files are
   * evaluated in parallel on the planning pool.
   *
   * @param columns The projected columns, part of the cache key
   * @param fileMax The value of one data file
   * @param deadlineMillis The time after which the files are no longer awaited
   * @throws ScanException with TIMEOUT if not all files were evaluated before the deadline; nothing is cached then
   */
  long maxRowGroupBytes(SnapshotFiles files, Set<String> columns, ToLongFunction<FileScanTask> fileMax, long deadlineMillis) {
    RowGroupSizeKey key = new RowGroupSizeKey(files.table().name(), files.snapshotId(), columns);
    Long cached = maxRowGroupBytes.getIfPresent(key);
    if (cached != null)
      return cached;

    List<Future<Long>> futures = new ArrayList<>();
    Set<String> locations = new HashSet<>();
    for (FileScanTask task : files.tasks())
      if (locations.add(task.file().location()))
        futures.add(planningPool.submit(() -> fileMax.applyAsLong(task)));
    long max = 0;
    try {
      for (Future<Long> future : futures) {
        long wait = deadlineMillis - System.currentTimeMillis();
        if (wait <= 0)
          throw new TimeoutException();
        max = Math.max(max, future.get(wait, MILLISECONDS));
      }
    }
    catch (TimeoutException e) {
      futures.forEach(future -> future.cancel(false));
      throw new ScanException(TIMEOUT, "The Iceberg read did not finish in time");
    }
    catch (InterruptedException e) {
      futures.forEach(future -> future.cancel(false));
      Thread.currentThread().interrupt();
      throw new ScanException(TIMEOUT, "The Iceberg read was interrupted");
    }
    catch (ExecutionException e) {
      futures.forEach(future -> future.cancel(false));
      if (e.getCause() instanceof RuntimeException runtimeException)
        throw runtimeException;
      throw new IllegalStateException(e.getCause());
    }
    maxRowGroupBytes.put(key, max);
    return max;
  }

  /**
   * @param depth The depth of the table: for a composite table, the bounds of {@code iml_depth} are kept, see {@link TwoStepScan}
   */
  private List<FileScanTask> planFiles(Table table, Schema schema, long snapshotId, int depth) {
    List<String> statsColumns = Stream.of(BBOX_STATS_COLUMNS.stream(), key.statsColumns().stream(),
            depth > 0 ? Stream.of(IML_DEPTH) : Stream.<String>empty())
        .flatMap(columns -> columns)
        .filter(column -> schema.findField(column) != null).toList();
    List<FileScanTask> tasks = new ArrayList<>();
    try (CloseableIterable<FileScanTask> planned = table.newScan()
        .useSnapshot(snapshotId)
        .planWith(planningPool)
        .includeColumnStats(statsColumns)
        .planFiles()) {
      planned.forEach(tasks::add);
    }
    catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    tasks.sort(Comparator.<FileScanTask, String>comparing(task -> task.file().location()).thenComparingLong(FileScanTask::start));
    return List.copyOf(tasks);
  }

  private static java.util.concurrent.ThreadFactory daemonThreads(String prefix) {
    AtomicInteger counter = new AtomicInteger();
    return runnable -> {
      Thread thread = new Thread(runnable, prefix + "-" + counter.incrementAndGet());
      thread.setDaemon(true);
      return thread;
    };
  }

  /**
   * The data files of a snapshot, sorted by location. The position of a file in the list is stable for the snapshot, so it can be
   * used in page tokens.
   *
   * @param depth The depth of the table, see {@link #depth(Table, Schema)}
   * @param depthFieldId The field id of {@code iml_depth} in a composite table, -1 in a base table
   */
  record SnapshotFiles(Table table, Schema schema, long snapshotId, List<FileScanTask> tasks, int depth, int depthFieldId) {}

  /**
   * The column indexes and offset indexes of a Parquet file.
   *
   * @param offset The position of the first byte in the file
   */
  record PageIndex(long offset, byte[] bytes) {}

  /**
   * @param bytes The serialized size of the deletion vector
   */
  private record CachedDeletes(PositionDeleteIndex index, long bytes) {}

  private record ScanKey(TableIdentifier table, long snapshotId) {}

  private record RowGroupSizeKey(String table, long snapshotId, Set<String> columns) {}
}
