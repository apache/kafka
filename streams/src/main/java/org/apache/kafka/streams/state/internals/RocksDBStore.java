/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.kafka.streams.state.internals;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.metrics.Sensor.RecordingLevel;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.common.utils.internals.ByteUtils;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.errors.InvalidStateStoreException;
import org.apache.kafka.streams.errors.ProcessorStateException;
import org.apache.kafka.streams.errors.StreamsException;
import org.apache.kafka.streams.errors.TaskCorruptedException;
import org.apache.kafka.streams.processor.StateStore;
import org.apache.kafka.streams.processor.StateStoreContext;
import org.apache.kafka.streams.processor.TaskId;
import org.apache.kafka.streams.processor.internals.ChangelogRecordDeserializationHelper;
import org.apache.kafka.streams.processor.internals.RecordBatchingStateRestoreCallback;
import org.apache.kafka.streams.query.Position;
import org.apache.kafka.streams.query.PositionBound;
import org.apache.kafka.streams.query.Query;
import org.apache.kafka.streams.query.QueryConfig;
import org.apache.kafka.streams.query.QueryResult;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.apache.kafka.streams.state.RocksDBConfigSetter;
import org.apache.kafka.streams.state.internals.metrics.RocksDBMetricsRecorder;

import org.rocksdb.BlockBasedTableConfig;
import org.rocksdb.BloomFilter;
import org.rocksdb.Cache;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.CompactionStyle;
import org.rocksdb.CompressionType;
import org.rocksdb.DBOptions;
import org.rocksdb.FlushOptions;
import org.rocksdb.InfoLogLevel;
import org.rocksdb.LRUCache;
import org.rocksdb.Options;
import org.rocksdb.ReadOptions;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksIterator;
import org.rocksdb.Snapshot;
import org.rocksdb.Statistics;
import org.rocksdb.TableFormatConfig;
import org.rocksdb.WriteBatch;
import org.rocksdb.WriteBatchInterface;
import org.rocksdb.WriteBatchWithIndex;
import org.rocksdb.WriteOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

import static org.apache.kafka.streams.StreamsConfig.EXACTLY_ONCE_V2;
import static org.apache.kafka.streams.StreamsConfig.InternalConfig.IQ_CONSISTENCY_OFFSET_VECTOR_ENABLED;
import static org.apache.kafka.streams.StreamsConfig.METRICS_RECORDING_LEVEL_CONFIG;
import static org.apache.kafka.streams.StreamsConfig.PROCESSING_GUARANTEE_CONFIG;
import static org.apache.kafka.streams.processor.internals.ProcessorContextUtils.metricsImpl;

/**
 * A persistent key-value store based on RocksDB.
 */
public class RocksDBStore implements KeyValueStore<Bytes, byte[]>, BatchWritingStore {
    private static final Logger log = LoggerFactory.getLogger(RocksDBStore.class);

    private static final CompressionType COMPRESSION_TYPE = CompressionType.NO_COMPRESSION;
    private static final CompactionStyle COMPACTION_STYLE = CompactionStyle.UNIVERSAL;
    protected static final byte[] OFFSETS_COLUMN_FAMILY_NAME = "offsets".getBytes(StandardCharsets.UTF_8);
    private static final long WRITE_BUFFER_SIZE = 16 * 1024 * 1024L;
    private static final long BLOCK_CACHE_SIZE = 50 * 1024 * 1024L;
    private static final long BLOCK_SIZE = 4096L;
    private static final int MAX_WRITE_BUFFERS = 3;
    static final String DB_FILE_DIR = "rocksdb";
    private static final String NUM_ENTRIES_ACTIVE_MEMTABLE = "rocksdb.num-entries-active-mem-table";
    private static final String NUM_ENTRIES_IMMUTABLE_MEMTABLES = "rocksdb.num-entries-imm-mem-tables";

    final String name;
    private final String parentDir;
    final Set<KeyValueIterator<Bytes, byte[]>> openIterators = Collections.synchronizedSet(new HashSet<>());
    private boolean consistencyEnabled = false;

    // VisibleForTesting
    protected File dbDir;
    RocksDB db;
    DBAccessor dbAccessor;
    ColumnFamilyAccessor cfAccessor;
    protected final AtomicBoolean open = new AtomicBoolean(false);
    // true while init() is running: the database is already open, but the store has not registered
    // itself yet, so it must not be reported as open (ready to use) until registration is done
    private volatile boolean registering = false;
    // package-private: read by DualColumnFamilyAccessor
    boolean isTransactional;
    // Under EOS without transactional stores, a store flushed while open carries an "open" status marker,
    // so a crash wipes it anyway and flushing on commit would only turn more crashes into a full restore.
    // Set once in openDB() from configs that do not change while the application runs.
    private boolean skipFlushOnCommit;

    // the following option objects will be created in openDB and closed in the close() method
    private RocksDBGenericOptionsToDbOptionsColumnFamilyOptionsAdapter userSpecifiedOptions;
    WriteOptions wOptions;
    FlushOptions fOptions;
    private Cache cache;
    private BloomFilter filter;
    private Statistics statistics;
    private ColumnFamilyOptions offsetsCfOptions;

    private RocksDBConfigSetter configSetter;
    private boolean userSpecifiedStatistics = false;

    private final RocksDBMetricsRecorder metricsRecorder;
    // if true, then open iterators (for range, prefix scan, and other operations) will be
    // managed automatically (by this store instance). if false, then these iterators must be
    // managed elsewhere (by the caller of those methods).
    private final boolean autoManagedIterators;


    protected StateStoreContext context;
    // VisibleForTesting
    Position position;
    private TaskId taskId;

    public RocksDBStore(final String name,
                        final String metricsScope) {
        this(name, DB_FILE_DIR, new RocksDBMetricsRecorder(metricsScope, name));
    }

    RocksDBStore(final String name,
                 final String parentDir,
                 final RocksDBMetricsRecorder metricsRecorder) {
        this(name, parentDir, metricsRecorder, true);
    }

    RocksDBStore(final String name,
                 final String parentDir,
                 final RocksDBMetricsRecorder metricsRecorder,
                 final boolean autoManagedIterators) {
        this.name = name;
        this.parentDir = parentDir;
        this.metricsRecorder = metricsRecorder;
        this.autoManagedIterators = autoManagedIterators;
    }

    @Override
    public void init(final StateStoreContext stateStoreContext,
                     final StateStore root) {
        this.taskId = stateStoreContext.taskId();
        registering = true;
        // open the DB dir
        metricsRecorder.init(metricsImpl(stateStoreContext), stateStoreContext.taskId());
        openDB(stateStoreContext.appConfigs(), stateStoreContext.stateDir());
        StoreQueryUtils.maybeMigrateExistingPositionFile(stateStoreContext.stateDir(), name(), position);

        // value getter should always read directly from rocksDB
        // since it is only for values that are already flushed
        this.context = stateStoreContext;
        stateStoreContext.register(
            root,
            (RecordBatchingStateRestoreCallback) this::restoreBatch,
            this::writePosition
        );
        registering = false;
        consistencyEnabled = StreamsConfig.InternalConfig.getBoolean(
            stateStoreContext.appConfigs(),
            IQ_CONSISTENCY_OFFSET_VECTOR_ENABLED,
            false);
    }

    @SuppressWarnings("unchecked")
    void openDB(final Map<String, Object> configs, final File stateDir) {
        final boolean eosEnabled = Objects.equals(configs.get(PROCESSING_GUARANTEE_CONFIG), EXACTLY_ONCE_V2);
        // initialize the default rocksdb options
        final DBOptions dbOptions = new DBOptions();
        // Defaults to true. Supports offset managements: KAFKA-20212
        dbOptions.setAtomicFlush(true);
        final ColumnFamilyOptions columnFamilyOptions = new ColumnFamilyOptions();
        userSpecifiedOptions = new RocksDBGenericOptionsToDbOptionsColumnFamilyOptionsAdapter(dbOptions, columnFamilyOptions);

        final BlockBasedTableConfigWithAccessibleCache tableConfig = new BlockBasedTableConfigWithAccessibleCache();
        cache = new LRUCache(BLOCK_CACHE_SIZE);
        tableConfig.setBlockCache(cache);
        tableConfig.setBlockSize(BLOCK_SIZE);

        filter = new BloomFilter();
        tableConfig.setFilterPolicy(filter);

        userSpecifiedOptions.setOptimizeFiltersForHits(true);
        userSpecifiedOptions.setTableFormatConfig(tableConfig);
        userSpecifiedOptions.setWriteBufferSize(WRITE_BUFFER_SIZE);
        userSpecifiedOptions.setCompressionType(COMPRESSION_TYPE);
        userSpecifiedOptions.setCompactionStyle(COMPACTION_STYLE);
        userSpecifiedOptions.setMaxWriteBufferNumber(MAX_WRITE_BUFFERS);
        userSpecifiedOptions.setCreateIfMissing(true);
        userSpecifiedOptions.setErrorIfExists(false);
        userSpecifiedOptions.setInfoLogLevel(InfoLogLevel.ERROR_LEVEL);
        // this is the recommended way to increase parallelism in RocksDb
        // note that the current implementation of setIncreaseParallelism affects the number
        // of compaction threads but not flush threads (the latter remains one). Also,
        // the parallelism value needs to be at least two because of the code in
        // https://github.com/facebook/rocksdb/blob/62ad0a9b19f0be4cefa70b6b32876e764b7f3c11/util/options.cc#L580
        // subtracts one from the value passed to determine the number of compaction threads
        // (this could be a bug in the RocksDB code and their devs have been contacted).
        userSpecifiedOptions.setIncreaseParallelism(Math.max(Runtime.getRuntime().availableProcessors(), 2));

        wOptions = new WriteOptions();
        wOptions.setDisableWAL(true);

        fOptions = new FlushOptions();
        fOptions.setWaitForFlush(true);

        // The offsets CF stores only a small number of key-value pairs (one per changelog
        // partition), so it does not need the heavyweight options used for the data CF;
        offsetsCfOptions = new ColumnFamilyOptions();
        offsetsCfOptions.setCompressionType(CompressionType.NO_COMPRESSION);
        offsetsCfOptions.setWriteBufferSize(1024 * 1024L); // 1MB — sufficient for offset metadata

        final Class<RocksDBConfigSetter> configSetterClass =
                (Class<RocksDBConfigSetter>) configs.get(StreamsConfig.ROCKSDB_CONFIG_SETTER_CLASS_CONFIG);

        if (configSetterClass != null) {
            configSetter = Utils.newInstance(configSetterClass);
            configSetter.setConfig(name, userSpecifiedOptions, configs);
        }

        // Atomic flush switches both CFs' memtables, so the offsets CF must allow the same flush backlog as the data CF.
        offsetsCfOptions.setMaxWriteBufferNumber(columnFamilyOptions.maxWriteBufferNumber());

        dbDir = new File(new File(stateDir, parentDir), name);
        try {
            Files.createDirectories(dbDir.getParentFile().toPath());
            Files.createDirectories(dbDir.getAbsoluteFile().toPath());
        } catch (final IOException fatal) {
            throw new ProcessorStateException(fatal);
        }

        isTransactional = StreamsConfig.InternalConfig.getBoolean(configs, StreamsConfig.TRANSACTIONAL_STATE_STORES_CONFIG, false);
        skipFlushOnCommit = eosEnabled && !isTransactional;

        // Setup statistics before the database is opened, otherwise the statistics are not updated
        // with the measurements from Rocks DB
        setupStatistics(configs, dbOptions);
        try {
            openRocksDB(dbOptions, columnFamilyOptions);
            dbAccessor = new DirectDBAccessor(db, fOptions, wOptions);
            try {
                final Position existingPositionOrEmpty = cfAccessor.open(dbAccessor, !eosEnabled);
                if (position == null) {
                    position = existingPositionOrEmpty;
                } else {
                    // For segmented stores, the overall position is composed of multiple underlying stores, so merge this store's position into it.
                    position.merge(existingPositionOrEmpty);
                }
            } catch (final ProcessorStateException e) {
                final String message = "State store " + name + " didn't find a valid state, since under EOS it has the risk of getting uncommitted data in stores";
                throw new TaskCorruptedException(Set.of(taskId), new ProcessorStateException(message, e));
            }  catch (final StreamsException fatal) {
                final String fatalMessage = "Fatal error while opening store " + name;
                throw new ProcessorStateException(fatalMessage, fatal);
            } catch (final RocksDBException fatal) {
                final String fatalMessage = "Error opening store " + name;
                throw new ProcessorStateException(fatalMessage, fatal);
            }
        } catch (final RuntimeException e) {
            closeNativeResources();
            throw e;
        }

        if (isTransactional) {
            dbAccessor = new TransactionalDBAccessor(dbAccessor, db, cfAccessor.dataColumnFamily(), cfAccessor.offsetsColumnFamily(), wOptions, name);
        }

        addValueProvidersToMetricsRecorder();
    }

    private void setupStatistics(final Map<String, Object> configs, final DBOptions dbOptions) {
        statistics = userSpecifiedOptions.statistics();
        if (statistics == null) {
            if (RecordingLevel.forName((String) configs.get(METRICS_RECORDING_LEVEL_CONFIG)) == RecordingLevel.DEBUG) {
                statistics = new Statistics();
                dbOptions.setStatistics(statistics);
            }
            userSpecifiedStatistics = false;
        } else {
            userSpecifiedStatistics = true;
        }
    }

    void setTaskId(final TaskId taskId) {
        this.taskId = taskId;
    }

    private void addValueProvidersToMetricsRecorder() {
        final TableFormatConfig tableFormatConfig = userSpecifiedOptions.tableFormatConfig();
        if (tableFormatConfig instanceof BlockBasedTableConfigWithAccessibleCache) {
            final Cache cache = ((BlockBasedTableConfigWithAccessibleCache) tableFormatConfig).blockCache();
            metricsRecorder.addValueProviders(name, db, cache, userSpecifiedStatistics ? null : statistics);
        } else if (tableFormatConfig instanceof BlockBasedTableConfig) {
            throw new ProcessorStateException("The used block-based table format configuration does not expose the " +
                    "block cache. Use the BlockBasedTableConfig instance provided by Options#tableFormatConfig() to configure " +
                    "the block-based table format of RocksDB. Do not provide a new instance of BlockBasedTableConfig to " +
                    "the RocksDB options.");
        } else {
            metricsRecorder.addValueProviders(name, db, null, userSpecifiedStatistics ? null : statistics);
        }
    }

    /**
     * Returns the single read-only {@link ColumnFamilyOptions} instance used for the offsets CF.
     *
     * <p>The instance is created in {@link #openDB} before the open path runs
     * {@code ColumnFamilyDescriptor} and is freed once in {@link #close()} /
     * {@link #closeNativeResources()}.
     */
    protected ColumnFamilyOptions offsetsCFOptions() {
        return offsetsCfOptions;
    }

    void openRocksDB(final DBOptions dbOptions,
                     final ColumnFamilyOptions columnFamilyOptions) {
        final List<ColumnFamilyHandle> columnFamilies = openRocksDB(
                dbOptions,
                new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY, columnFamilyOptions),
                new ColumnFamilyDescriptor(OFFSETS_COLUMN_FAMILY_NAME, offsetsCFOptions())
        );

        cfAccessor = new SingleColumnFamilyAccessor(columnFamilies.get(1), columnFamilies.get(0));
    }

    /**
     * Open RocksDB while automatically creating any requested column families that don't yet exist.
     */
    protected List<ColumnFamilyHandle> openRocksDB(final DBOptions dbOptions,
                                                   final ColumnFamilyDescriptor defaultColumnFamilyDescriptor,
                                                   final ColumnFamilyDescriptor... columnFamilyDescriptors) {
        final String absolutePath = dbDir.getAbsolutePath();
        final List<ColumnFamilyDescriptor> extraDescriptors = Arrays.asList(columnFamilyDescriptors);
        final List<ColumnFamilyDescriptor> allDescriptors = new ArrayList<>(1 + columnFamilyDescriptors.length);
        allDescriptors.add(defaultColumnFamilyDescriptor);
        allDescriptors.addAll(extraDescriptors);

        try {
            final List<byte[]> allExisting = RocksDB.listColumnFamilies(userSpecifiedOptions, absolutePath);

            // Check for unexpected column families
            for (final byte[] existingFamily : allExisting) {
                final boolean isExpected = allDescriptors.stream()
                        .anyMatch(descriptor -> Arrays.equals(descriptor.getName(), existingFamily));
                if (!isExpected) {
                    if (Arrays.equals(existingFamily, RocksDBTimestampedStore.TIMESTAMPED_VALUES_COLUMN_FAMILY_NAME)) {
                        throw new ProcessorStateException(
                                "Store " + name + " is a timestamped key-value store and cannot be opened as a regular key-value store. " +
                                "Downgrade from timestamped to regular store is not supported directly. " +
                                "To downgrade, you can delete the local state in the state directory, and rebuild the store as regular key-value store from the changelog.");
                    }
                    if (Arrays.equals(existingFamily, RocksDBTimestampedStoreWithHeaders.TIMESTAMPED_VALUES_WITH_HEADERS_CF_NAME)) {
                        final boolean openingAsTimestampedStore = allDescriptors.stream()
                                .anyMatch(descriptor -> Arrays.equals(descriptor.getName(), RocksDBTimestampedStore.TIMESTAMPED_VALUES_COLUMN_FAMILY_NAME));
                        if (openingAsTimestampedStore) {
                            throw new ProcessorStateException(
                                    "Store " + name + " is a headers-aware store and cannot be opened as a timestamped store. " +
                                    "Downgrade from headers-aware to timestamped store is not supported. " +
                                    "To downgrade, you can delete the local state in the state directory, and rebuild the store as timestamped store from the changelog.");
                        } else {
                            throw new ProcessorStateException(
                                    "Store " + name + " is a headers-aware store and cannot be opened as a regular key-value store. " +
                                    "Downgrade from headers-aware to regular store is not supported.");
                        }
                    }

                    final String unexpectedFamily = new String(existingFamily, StandardCharsets.UTF_8);
                    throw new ProcessorStateException(
                            "Unexpected column family '" + unexpectedFamily + "' found in store " + name + ". " +
                            "The store may have been created with incompatible settings.");
                }
            }

            final List<ColumnFamilyDescriptor> existingDescriptors = new LinkedList<>();
            existingDescriptors.add(defaultColumnFamilyDescriptor);
            existingDescriptors.addAll(extraDescriptors.stream()
                    .filter(descriptor -> allExisting.stream().anyMatch(existing -> Arrays.equals(existing, descriptor.getName())))
                    .collect(Collectors.toList()));
            final List<ColumnFamilyDescriptor> toCreate = extraDescriptors.stream()
                    .filter(descriptor -> allExisting.stream().noneMatch(existing -> Arrays.equals(existing, descriptor.getName())))
                    .collect(Collectors.toList());
            final List<ColumnFamilyHandle> existingColumnFamilies = new ArrayList<>(existingDescriptors.size());
            final List<ColumnFamilyHandle> createdColumnFamilies = new ArrayList<>();
            try {
                db = RocksDB.open(dbOptions, absolutePath, existingDescriptors, existingColumnFamilies);
                createdColumnFamilies.addAll(db.createColumnFamilies(toCreate));
                return mergeColumnFamilyHandleLists(existingColumnFamilies, createdColumnFamilies, allDescriptors);
            } catch (final Exception e) {
                for (final ColumnFamilyHandle handle : existingColumnFamilies) {
                    handle.close();
                }
                for (final ColumnFamilyHandle handle : createdColumnFamilies) {
                    handle.close();
                }
                throw e;
            }

        } catch (final RocksDBException e) {
            throw new ProcessorStateException("Error opening store " + name + " at location " + dbDir.toString(), e);
        }
    }

    /**
     * match up the existing and created ColumnFamilyHandles with the existing/created ColumnFamilyDescriptors
     * so that the order of the resultant List matches the order of the allDescriptors argument
     */
    private List<ColumnFamilyHandle> mergeColumnFamilyHandleLists(final List<ColumnFamilyHandle> existingColumnFamilyHandles,
                                                                  final List<ColumnFamilyHandle> createdColumnFamilyHandles,
                                                                  final List<ColumnFamilyDescriptor> allDescriptors) throws RocksDBException {
        final List<ColumnFamilyHandle> columnFamilies = new ArrayList<>(allDescriptors.size());
        int existing = 0;
        int created = 0;

        while (existing + created < allDescriptors.size()) {
            final ColumnFamilyHandle existingHandle = existing < existingColumnFamilyHandles.size() ? existingColumnFamilyHandles.get(existing) : null;
            final ColumnFamilyHandle createdHandle = created < createdColumnFamilyHandles.size() ? createdColumnFamilyHandles.get(created) : null;
            if (existingHandle != null && Arrays.equals(existingHandle.getName(), allDescriptors.get(existing + created).getName())) {
                columnFamilies.add(existingHandle);
                existing++;
            } else if (createdHandle != null && Arrays.equals(createdHandle.getName(), allDescriptors.get(existing + created).getName())) {
                columnFamilies.add(createdHandle);
                created++;
            } else {
                throw new IllegalStateException("Unable to match up column family handles with descriptors.");
            }
        }
        return columnFamilies;
    }

    public final void writePosition() {
        // Position is now committed atomically inside commit(); this method is a no-op.
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public boolean persistent() {
        return true;
    }

    @Override
    public boolean isOpen() {
        return open.get() && !registering;
    }

    private void validateStoreOpen() {
        if (!isOpen()) {
            throw new InvalidStateStoreException("Store " + name + " is currently closed");
        }
    }

    public Snapshot snapshot() {
        return db.getSnapshot();
    }

    public void releaseSnapshot(final Snapshot snapshot) {
        db.releaseSnapshot(snapshot);
    }

    @Override
    public synchronized void put(final Bytes key,
                                 final byte[] value) {
        Objects.requireNonNull(key, "key cannot be null");
        validateStoreOpen();

        synchronized (position) {
            cfAccessor.put(dbAccessor, key.get(), value);
            dbAccessor.updatePosition(position, context);
        }
    }

    @Override
    public synchronized byte[] putIfAbsent(final Bytes key,
                                           final byte[] value) {
        Objects.requireNonNull(key, "key cannot be null");
        final byte[] originalValue = get(key);
        if (originalValue == null && value != null) {
            put(key, value);
        }
        return originalValue;
    }

    @Override
    public synchronized void putAll(final List<KeyValue<Bytes, byte[]>> entries) {
        Objects.requireNonNull(entries, "entries cannot be null");
        // Validate up front so a null key rejects the whole batch. An accessor may apply the entries
        // one at a time, and failing part-way through would otherwise leave the batch half-applied.
        for (final KeyValue<Bytes, byte[]> entry : entries) {
            Objects.requireNonNull(entry, "entry cannot be null");
            Objects.requireNonNull(entry.key, "key cannot be null");
        }
        validateStoreOpen();
        synchronized (position) {
            try {
                dbAccessor.putAll(cfAccessor, entries);
                dbAccessor.updatePosition(position, context);
            } catch (final RocksDBException e) {
                throw new ProcessorStateException("Error while batch writing to store " + name, e);
            }
        }
    }

    @Override
    public <R> QueryResult<R> query(
        final Query<R> query,
        final PositionBound positionBound,
        final QueryConfig config) {

        // Snapshot under the position lock only: holding it into handleBasicQueries
        // would invert its store-then-position order (KAFKA-19629).
        final Position queryPosition;
        synchronized (position) {
            if (config.getIsolationLevel() == IsolationLevel.READ_COMMITTED) {
                queryPosition = position;
            } else {
                queryPosition = position.copy().merge(dbAccessor.uncommittedPositionDeltas());
            }
        }
        return StoreQueryUtils.handleBasicQueries(
            query,
            positionBound,
            config,
            this,
            queryPosition,
            context
        );
    }

    @Override
    public <PS extends Serializer<P>, P> KeyValueIterator<Bytes, byte[]> prefixScan(final P prefix,
                                                                                    final PS prefixKeySerializer) {
        if (!autoManagedIterators) {
            throw new IllegalStateException("Must specify openIterators in call to prefixScan()");
        }
        return doPrefixScan(prefix, prefixKeySerializer, openIterators);
    }

    <PS extends Serializer<P>, P> KeyValueIterator<Bytes, byte[]> prefixScan(final P prefix,
                                                                             final PS prefixKeySerializer,
                                                                             final Set<KeyValueIterator<Bytes, byte[]>> openIterators) {
        if (autoManagedIterators) {
            throw new IllegalStateException("Cannot specify openIterators when using auto-managed iterators");
        }
        return doPrefixScan(prefix, prefixKeySerializer, openIterators);
    }

    <PS extends Serializer<P>, P> KeyValueIterator<Bytes, byte[]> doPrefixScan(final P prefix,
                                                                               final PS prefixKeySerializer,
                                                                               final Set<KeyValueIterator<Bytes, byte[]>> openIterators) {
        validateStoreOpen();
        Objects.requireNonNull(prefix, "prefix cannot be null");
        Objects.requireNonNull(prefixKeySerializer, "prefixKeySerializer cannot be null");
        final Bytes prefixBytes = Bytes.wrap(prefixKeySerializer.serialize(null, prefix));

        final ManagedKeyValueIterator<Bytes, byte[]> rocksDbPrefixSeekIterator = cfAccessor.prefixScan(dbAccessor, prefixBytes);
        openIterators.add(rocksDbPrefixSeekIterator);
        rocksDbPrefixSeekIterator.onClose(() -> openIterators.remove(rocksDbPrefixSeekIterator));

        return rocksDbPrefixSeekIterator;
    }

    @Override
    public synchronized byte[] get(final Bytes key) {
        return get(key, Optional.empty());
    }

    public synchronized byte[] get(final Bytes key, final ReadOptions readOptions) {
        return get(key, Optional.of(readOptions));
    }

    private synchronized byte[] get(final Bytes key, final Optional<ReadOptions> readOptions) {
        validateStoreOpen();
        try {
            return readOptions.isPresent() ? cfAccessor.get(dbAccessor, key.get(), readOptions.get()) : cfAccessor.get(dbAccessor, key.get());
        } catch (final RocksDBException e) {
            // String format is happening in wrapping stores. So formatted message is thrown from wrapping stores.
            throw new ProcessorStateException("Error while getting value for key from store " + name, e);
        }
    }

    @Override
    public synchronized byte[] delete(final Bytes key) {
        Objects.requireNonNull(key, "key cannot be null");
        final byte[] oldValue;
        try {
            oldValue = cfAccessor.getOnly(dbAccessor, key.get());
        } catch (final RocksDBException e) {
            // String format is happening in wrapping stores. So formatted message is thrown from wrapping stores.
            throw new ProcessorStateException("Error while getting value for key from store " + name, e);
        }
        put(key, null);
        return oldValue;
    }

    void deleteRange(final Bytes keyFrom, final Bytes keyTo) {
        Objects.requireNonNull(keyFrom, "keyFrom cannot be null");
        Objects.requireNonNull(keyTo, "keyTo cannot be null");

        validateStoreOpen();

        // End of key is exclusive, so we increment it by 1 byte to make keyTo inclusive.
        // RocksDB's deleteRange() does not support a null upper bound so in the event
        // of overflow from increment(), the operation cannot be performed and an
        // IndexOutOfBoundsException will be thrown.
        cfAccessor.deleteRange(dbAccessor, keyFrom.get(), ByteUtils.increment(keyTo).get());
    }

    @Override
    public synchronized KeyValueIterator<Bytes, byte[]> range(final Bytes from,
                                                              final Bytes to) {
        if (!autoManagedIterators) {
            throw new IllegalStateException("Must specify openIterators in call to range()");
        }
        return range(from, to, true, openIterators);
    }

    synchronized KeyValueIterator<Bytes, byte[]> range(final Bytes from,
                                                       final Bytes to,
                                                       final Set<KeyValueIterator<Bytes, byte[]>> openIterators) {
        if (autoManagedIterators) {
            throw new IllegalStateException("Cannot specify openIterators when using auto-managed iterators");
        }
        return range(from, to, true, openIterators);
    }

    @Override
    public synchronized KeyValueIterator<Bytes, byte[]> reverseRange(final Bytes from,
                                                                     final Bytes to) {
        if (!autoManagedIterators) {
            throw new IllegalStateException("Must specify openIterators in call to reverseRange()");
        }
        return range(from, to, false, openIterators);
    }

    synchronized KeyValueIterator<Bytes, byte[]> reverseRange(final Bytes from,
                                                              final Bytes to,
                                                              final Set<KeyValueIterator<Bytes, byte[]>> openIterators) {
        if (autoManagedIterators) {
            throw new IllegalStateException("Cannot specify openIterators when using auto-managed iterators");
        }
        return range(from, to, false, openIterators);
    }

    private KeyValueIterator<Bytes, byte[]> range(final Bytes from,
                                                  final Bytes to,
                                                  final boolean forward,
                                                  final Set<KeyValueIterator<Bytes, byte[]>> openIterators) {
        if (Objects.nonNull(from) && Objects.nonNull(to) && from.compareTo(to) > 0) {
            log.warn("Returning empty iterator for fetch with invalid key range: from > to. "
                    + "This may be due to range arguments set in the wrong order, " +
                    "or serdes that don't preserve ordering when lexicographically comparing the serialized bytes. " +
                    "Note that the built-in numerical serdes do not follow this for negative numbers");
            return KeyValueIterators.emptyIterator();
        }

        validateStoreOpen();

        final ManagedKeyValueIterator<Bytes, byte[]> rocksDBRangeIterator = cfAccessor.range(dbAccessor, from, to, forward);
        openIterators.add(rocksDBRangeIterator);
        rocksDBRangeIterator.onClose(() -> openIterators.remove(rocksDBRangeIterator));

        return rocksDBRangeIterator;
    }

    @Override
    public synchronized KeyValueIterator<Bytes, byte[]> all() {
        if (!autoManagedIterators) {
            throw new IllegalStateException("Must specify openIterators in call to all()");
        }
        return all(true, openIterators);
    }

    synchronized KeyValueIterator<Bytes, byte[]> all(final Set<KeyValueIterator<Bytes, byte[]>> openIterators) {
        if (autoManagedIterators) {
            throw new IllegalStateException("Cannot specify openIterators when using auto-managed iterators");
        }
        return all(true, openIterators);
    }

    @Override
    public KeyValueIterator<Bytes, byte[]> reverseAll() {
        if (!autoManagedIterators) {
            throw new IllegalStateException("Must specify openIterators in call to reverseAll()");
        }
        return all(false, openIterators);
    }

    KeyValueIterator<Bytes, byte[]> reverseAll(final Set<KeyValueIterator<Bytes, byte[]>> openIterators) {
        if (autoManagedIterators) {
            throw new IllegalStateException("Cannot specify openIterators when using auto-managed iterators");
        }
        return all(false, openIterators);
    }

    private KeyValueIterator<Bytes, byte[]> all(final boolean forward,
                                                final Set<KeyValueIterator<Bytes, byte[]>> openIterators) {
        validateStoreOpen();
        final ManagedKeyValueIterator<Bytes, byte[]> rocksDbIterator = cfAccessor.all(dbAccessor, forward);
        openIterators.add(rocksDbIterator);
        rocksDbIterator.onClose(() -> openIterators.remove(rocksDbIterator));
        return rocksDbIterator;
    }

    /**
     * Return an approximate count of key-value mappings in this store.
     *
     * <code>RocksDB</code> cannot return an exact entry count without doing a
     * full scan, so this method relies on the <code>rocksdb.estimate-num-keys</code>
     * property to get an approximate count. The returned size also includes
     * a count of dirty keys in the store's in-memory cache, which may lead to some
     * double-counting of entries and inflate the estimate.
     * <p>
     * The <code>rocksdb.estimate-num-keys</code> property reflects the raw LSM-tree
     * state (memtable plus SSTables) prior to background compaction. Repeated
     * writes to the same key and tombstones (null-value writes) each count toward
     * the estimate until RocksDB compacts them away. Consequently, immediately
     * after the store has been restored from its changelog topic (for example,
     * inside the first invocations of
     * {@link org.apache.kafka.streams.processor.api.Processor#init} or
     * {@link org.apache.kafka.streams.processor.api.Processor#process}), this
     * estimate is typically inflated by every duplicate update and tombstone
     * replayed during restoration. The estimate converges toward the live-key
     * count as background compaction proceeds; iterating the store via
     * {@link #all()} is the only way to obtain an exact count.
     *
     * @return an approximate count of key-value mappings in the store.
     */
    @Override
    public long approximateNumUncommittedBytes() {
        if (dbAccessor instanceof TransactionalDBAccessor) {
            return ((TransactionalDBAccessor) dbAccessor).buffer.approximateNumUncommittedBytes();
        }
        return 0;
    }

    @Override
    public ReadOnlyKeyValueStore<Bytes, byte[]> readOnly(final IsolationLevel isolationLevel) {
        validateStoreOpen();
        return new ReadOnlyView(dbAccessor.readOnly(isolationLevel));
    }

    // Read helpers for isolation-level views that sit above this store (e.g. LogicalKeyValueSegment.readOnly).
    byte[] get(final Bytes key, final DBAccessor accessor) {
        validateStoreOpen();
        try {
            return cfAccessor.get(accessor, key.get());
        } catch (final RocksDBException e) {
            throw new ProcessorStateException("Error while getting value for key from store " + name, e);
        }
    }

    byte[] get(final Bytes key, final ReadOptions readOptions, final DBAccessor accessor) {
        validateStoreOpen();
        try {
            return cfAccessor.get(accessor, key.get(), readOptions);
        } catch (final RocksDBException e) {
            throw new ProcessorStateException("Error while getting value for key from store " + name, e);
        }
    }

    /**
     * Read-only view of this store bound to a specific {@link DBAccessor}. Reads go through the
     * chosen accessor so IQ callers can pick {@code READ_COMMITTED} (direct) or
     * {@code READ_UNCOMMITTED} (through the transaction buffer) without affecting the
     * processor-thread's view of the store.
     */
    private final class ReadOnlyView implements ReadOnlyKeyValueStore<Bytes, byte[]> {

        private final DBAccessor viewAccessor;

        ReadOnlyView(final DBAccessor viewAccessor) {
            this.viewAccessor = viewAccessor;
        }

        @Override
        public byte[] get(final Bytes key) {
            Objects.requireNonNull(key, "key cannot be null");
            validateStoreOpen();
            try {
                return cfAccessor.get(viewAccessor, key.get());
            } catch (final RocksDBException e) {
                throw new ProcessorStateException("Error while getting value for key from store " + name, e);
            }
        }

        @Override
        public KeyValueIterator<Bytes, byte[]> range(final Bytes from, final Bytes to) {
            return doRange(from, to, true);
        }

        @Override
        public KeyValueIterator<Bytes, byte[]> reverseRange(final Bytes from, final Bytes to) {
            return doRange(from, to, false);
        }

        private KeyValueIterator<Bytes, byte[]> doRange(final Bytes from, final Bytes to, final boolean forward) {
            if (Objects.nonNull(from) && Objects.nonNull(to) && from.compareTo(to) > 0) {
                return KeyValueIterators.emptyIterator();
            }
            validateStoreOpen();
            final ManagedKeyValueIterator<Bytes, byte[]> iter = cfAccessor.range(viewAccessor, from, to, forward);
            openIterators.add(iter);
            iter.onClose(() -> openIterators.remove(iter));
            return iter;
        }

        @Override
        public KeyValueIterator<Bytes, byte[]> all() {
            return doAll(true);
        }

        @Override
        public KeyValueIterator<Bytes, byte[]> reverseAll() {
            return doAll(false);
        }

        private KeyValueIterator<Bytes, byte[]> doAll(final boolean forward) {
            validateStoreOpen();
            final ManagedKeyValueIterator<Bytes, byte[]> iter = cfAccessor.all(viewAccessor, forward);
            openIterators.add(iter);
            iter.onClose(() -> openIterators.remove(iter));
            return iter;
        }

        @Override
        public <PS extends Serializer<P>, P> KeyValueIterator<Bytes, byte[]> prefixScan(final P prefix,
                                                                                        final PS prefixKeySerializer) {
            Objects.requireNonNull(prefix, "prefix cannot be null");
            Objects.requireNonNull(prefixKeySerializer, "prefixKeySerializer cannot be null");
            validateStoreOpen();
            final Bytes prefixBytes = Bytes.wrap(prefixKeySerializer.serialize(null, prefix));
            final ManagedKeyValueIterator<Bytes, byte[]> iter = cfAccessor.prefixScan(viewAccessor, prefixBytes);
            openIterators.add(iter);
            iter.onClose(() -> openIterators.remove(iter));
            return iter;
        }

        @Override
        public long approximateNumEntries() {
            validateStoreOpen();
            try {
                final long n = cfAccessor.approximateNumEntries(viewAccessor);
                return isOverflowing(n) ? Long.MAX_VALUE : n;
            } catch (final RocksDBException e) {
                throw new ProcessorStateException("Error fetching property from store " + name, e);
            }
        }
    }

    @Override
    public long approximateNumEntries() {
        validateStoreOpen();
        final long numEntries;
        try {
            numEntries = cfAccessor.approximateNumEntries(dbAccessor);
        } catch (final RocksDBException e) {
            throw new ProcessorStateException("Error fetching property from store " + name, e);
        }
        if (isOverflowing(numEntries)) {
            return Long.MAX_VALUE;
        }
        return numEntries;
    }

    private boolean isOverflowing(final long value) {
        // RocksDB returns an unsigned 8-byte integer, which could overflow long
        // and manifest as a negative value.
        return value < 0;
    }

    @Override
    public Long committedOffset(final TopicPartition partition) {
        validateStoreOpen();
        try {
            return cfAccessor.getCommittedOffset(dbAccessor, partition);
        } catch (final RocksDBException e) {
            throw new ProcessorStateException("Error while getting committed offset for partition " + partition, e);
        }
    }

    @Override
    @SuppressWarnings("deprecation")
    public boolean managesOffsets() {
        return true;
    }

    @Override
    public synchronized void commit(final Map<TopicPartition, Long> changelogOffsets) {
        if (db == null) {
            return;
        }
        try {
            synchronized (position) {
                cfAccessor.commit(dbAccessor, position, changelogOffsets);
            }
        } catch (final RocksDBException e) {
            throw new ProcessorStateException("Error while executing commit from store " + name, e);
        }
    }

    /**
     * Atomically flushes all data column families together with the offsets column family if any data column
     * family has writes that are only in memory. Does nothing under EOS without transactional state stores.
     *
     * @return whether a flush ran
     */
    public boolean flushIfDirty() {
        if (skipFlushOnCommit) {
            return false;
        }
        synchronized (this) {
            if (db == null) {
                return false;
            }
            try {
                final List<ColumnFamilyHandle> dataColumnFamilies = cfAccessor.dataColumnFamilies();
                long unflushed = 0;
                for (final ColumnFamilyHandle columnFamily : dataColumnFamilies) {
                    unflushed += db.getLongProperty(columnFamily, NUM_ENTRIES_ACTIVE_MEMTABLE)
                        + db.getLongProperty(columnFamily, NUM_ENTRIES_IMMUTABLE_MEMTABLES);
                }
                if (unflushed == 0) {
                    return false;
                }
                // a manual atomic flush covers only the listed column families
                final List<ColumnFamilyHandle> toFlush = new ArrayList<>(dataColumnFamilies);
                toFlush.add(cfAccessor.offsetsColumnFamily());
                dbAccessor.flush(toFlush.toArray(new ColumnFamilyHandle[0]));
                return true;
            } catch (final RocksDBException e) {
                throw new ProcessorStateException("Error while flushing store " + name, e);
            }
        }
    }

    @Override
    public void addToBatch(final KeyValue<byte[], byte[]> record,
                           final WriteBatchInterface batch) throws RocksDBException {
        cfAccessor.addToBatch(record.key, record.value, batch);
    }

    @Override
    public void write(final WriteBatchInterface batch) throws RocksDBException {
        if (batch instanceof WriteBatch) {
            db.write(wOptions, (WriteBatch) batch);
        } else if (batch instanceof WriteBatchWithIndex) {
            db.write(wOptions, (WriteBatchWithIndex) batch);
        } else {
            log.error("Unknown type of batch {}. This is a bug in Kafka Streams. " +
                    "Please file a bug report at https://issues.apache.org/jira/projects/KAFKA.",
                    batch.getClass().getCanonicalName());
            throw new IllegalStateException("Unknown type of batch " + batch.getClass().getCanonicalName());
        }
    }

    @Override
    public synchronized void close() {
        // check the database itself rather than isOpen(), so that a store whose init() failed
        // after opening the database still releases its native resources
        if (!open.get()) {
            return;
        }

        closeOpenIterators();

        if (configSetter != null) {
            configSetter.close(name, userSpecifiedOptions);
            configSetter = null;
        }

        metricsRecorder.removeValueProviders(name);

        // Important: do not rearrange the order in which the below objects are closed!
        // Order of closing must follow: ColumnFamilyHandle > RocksDB > DBOptions > ColumnFamilyOptions
        try {
            cfAccessor.close(dbAccessor);
        } catch (final RocksDBException e) {
            log.error("Error while closing column family handles for store " + name, e);
        }
        dbAccessor.close();
        db.close();
        userSpecifiedOptions.close();
        if (offsetsCfOptions != null) {
            offsetsCfOptions.close();
        }
        wOptions.close();
        fOptions.close();
        filter.close();
        cache.close();
        if (statistics != null) {
            statistics.close();
        }

        cfAccessor = null;
        dbAccessor = null;
        userSpecifiedOptions = null;
        offsetsCfOptions = null;
        wOptions = null;
        fOptions = null;
        db = null;
        filter = null;
        cache = null;
        statistics = null;
    }

    /**
     * Close all native RocksDB resources with null-safety.
     * Used only by the error cleanup path in {@link #openDB} where some resources
     * may not have been initialized yet.
     */
    private void closeNativeResources() {
        closeDbAndAccessors();
        closeOptionsAndFilters();
    }

    private void closeDbAndAccessors() {
        if (cfAccessor != null) {
            try {
                if (dbAccessor != null) {
                    cfAccessor.close(dbAccessor);
                }
            } catch (final Exception e) {
                log.error("Error while closing column family handles for store " + name, e);
            }
            cfAccessor = null;
        }
        if (dbAccessor != null) {
            dbAccessor.close();
            dbAccessor = null;
        }
        if (db != null) {
            db.close();
            db = null;
        }
    }

    private void closeOptionsAndFilters() {
        if (userSpecifiedOptions != null) {
            userSpecifiedOptions.close();
            userSpecifiedOptions = null;
        }
        if (offsetsCfOptions != null) {
            offsetsCfOptions.close();
            offsetsCfOptions = null;
        }
        if (wOptions != null) {
            wOptions.close();
            wOptions = null;
        }
        if (fOptions != null) {
            fOptions.close();
            fOptions = null;
        }
        if (filter != null) {
            filter.close();
            filter = null;
        }
        if (cache != null) {
            cache.close();
            cache = null;
        }
        if (statistics != null) {
            statistics.close();
            statistics = null;
        }
    }

    private void closeOpenIterators() {
        final HashSet<KeyValueIterator<Bytes, byte[]>> iterators;
        synchronized (openIterators) {
            iterators = new HashSet<>(openIterators);
        }
        if (iterators.size() != 0) {
            log.warn("Closing {} open iterators for store {}", iterators.size(), name);
            for (final KeyValueIterator<Bytes, byte[]> iterator : iterators) {
                iterator.close();
            }
        }
    }

    interface DBAccessor {
        byte[] get(final ColumnFamilyHandle columnFamily, final byte[] key) throws RocksDBException;
        byte[] get(final ColumnFamilyHandle columnFamily, final ReadOptions readOptions, final byte[] key) throws RocksDBException;
        RocksIterator newIterator(final ColumnFamilyHandle columnFamily);
        void put(final ColumnFamilyHandle columnFamily, final byte[] key, final byte[] value) throws RocksDBException;
        void delete(final ColumnFamilyHandle columnFamily, final byte[] key) throws RocksDBException;
        void deleteRange(final ColumnFamilyHandle columnFamily, final byte[] from, final byte[] to) throws RocksDBException;
        long approximateNumEntries(final ColumnFamilyHandle columnFamily) throws RocksDBException;
        void flush(final ColumnFamilyHandle... columnFamilies) throws RocksDBException;
        void reset();
        void close();

        /**
         * Applies a batch of writes through {@code cfAccessor}, which owns the column-family layout.
         * Deliberately has no default. Each accessor must state how it makes the batch atomic — a single
         * batch write, or staging it.
         */
        void putAll(final ColumnFamilyAccessor cfAccessor,
                    final List<KeyValue<Bytes, byte[]>> entries) throws RocksDBException;

        default DBAccessor readOnly(final IsolationLevel isolationLevel) {
            Objects.requireNonNull(isolationLevel, "isolationLevel cannot be null");
            return this;
        }

        default ManagedKeyValueIterator<Bytes, byte[]> all(final ColumnFamilyHandle cf, final String storeName, final boolean forward) {
            final RocksIterator iter = newIterator(cf);
            if (forward) {
                iter.seekToFirst();
            } else {
                iter.seekToLast();
            }
            return new RocksDbIterator(storeName, iter, forward);
        }

        default ManagedKeyValueIterator<Bytes, byte[]> range(final ColumnFamilyHandle cf, final String storeName,
                                                             final Bytes from, final Bytes to,
                                                             final boolean forward, final boolean toInclusive) {
            return new RocksDBRangeIterator(storeName, newIterator(cf), from, to, forward, toInclusive);
        }

        default ManagedKeyValueIterator<Bytes, byte[]> prefixScan(final ColumnFamilyHandle cf, final String storeName,
                                                                  final Bytes prefix, final Bytes to) {
            return new RocksDBRangeIterator(storeName, newIterator(cf), prefix, to, true, false);
        }

        default void commitStagedWrites() throws RocksDBException {
            // no-op for non-transactional accessors
        }

        default void rollbackStagedWrites() {
            // no-op for non-transactional accessors
        }

        // Position tracking. A non-transactional accessor writes straight to the store's committed
        // position and has no uncommitted deltas; the transactional accessor stages them in its
        // buffer until commit. (committedPosition is unused by the transactional override.)
        default void updatePosition(final Position committedPosition, final StateStoreContext context) {
            StoreQueryUtils.updatePosition(committedPosition, context);
        }

        default Position uncommittedPositionDeltas() {
            return Position.emptyPosition();
        }

        default void mergeUncommittedPositionInto(final Position committedPosition) {
            // no-op for non-transactional accessors
        }
    }

    static class DirectDBAccessor implements DBAccessor {

        private final RocksDB db;
        private final FlushOptions flushOptions;
        private final WriteOptions wOptions;

        DirectDBAccessor(final RocksDB db, final FlushOptions flushOptions, final WriteOptions wOptions) {
            this.db = db;
            this.flushOptions = flushOptions;
            this.wOptions = wOptions;
        }

        @Override
        public byte[] get(final ColumnFamilyHandle columnFamily, final byte[] key) throws RocksDBException {
            return db.get(columnFamily, key);
        }

        @Override
        public byte[] get(final ColumnFamilyHandle columnFamily, final ReadOptions readOptions, final byte[] key) throws RocksDBException {
            return db.get(columnFamily, readOptions, key);
        }

        @Override
        public RocksIterator newIterator(final ColumnFamilyHandle columnFamily) {
            return db.newIterator(columnFamily);
        }

        @Override
        public void put(final ColumnFamilyHandle columnFamily, final byte[] key, final byte[] value) throws RocksDBException {
            db.put(columnFamily, wOptions, key, value);
        }

        @Override
        public void delete(final ColumnFamilyHandle columnFamily, final byte[] key) throws RocksDBException {
            db.delete(columnFamily, wOptions, key);
        }

        @Override
        public void deleteRange(final ColumnFamilyHandle columnFamily, final byte[] from, final byte[] to) throws RocksDBException {
            db.deleteRange(columnFamily, wOptions, from, to);
        }

        @Override
        public void putAll(final ColumnFamilyAccessor cfAccessor,
                           final List<KeyValue<Bytes, byte[]>> entries) throws RocksDBException {
            // A single atomic batch write, so a crash part-way through leaves nothing behind.
            try (final WriteBatch batch = new WriteBatch()) {
                cfAccessor.prepareBatch(entries, batch);
                db.write(wOptions, batch);
            }
        }

        @Override
        public long approximateNumEntries(final ColumnFamilyHandle columnFamily) throws RocksDBException {
            return db.getLongProperty(columnFamily, "rocksdb.estimate-num-keys");
        }

        @Override
        public void flush(final ColumnFamilyHandle... columnFamilies) throws RocksDBException {
            if (columnFamilies.length == 0) {
                db.flush(flushOptions);
            } else {
                db.flush(flushOptions, Arrays.asList(columnFamilies));
            }
        }

        @Override
        public void reset() {
            // no state to reset
        }

        @Override
        public void close() {
            // nothing to close
        }
    }


    static class TransactionalDBAccessor implements DBAccessor {

        private final DBAccessor underlying;
        private final RocksDBTransactionBuffer buffer;
        private final ColumnFamilyHandle offsetsColumnFamily;

        TransactionalDBAccessor(final DBAccessor underlying,
                                final RocksDB db,
                                final ColumnFamilyHandle dataColumnFamily,
                                final ColumnFamilyHandle offsetsColumnFamily,
                                final WriteOptions wOptions,
                                final String storeName) {
            this.underlying = underlying;
            this.offsetsColumnFamily = offsetsColumnFamily;
            this.buffer = new RocksDBTransactionBuffer(db, dataColumnFamily, wOptions, storeName);
        }

        @Override
        public byte[] get(final ColumnFamilyHandle columnFamily, final byte[] key) throws RocksDBException {
            if (!columnFamily.equals(offsetsColumnFamily)) {
                final java.util.Optional<byte[]> staged = buffer.get(Bytes.wrap(key));
                if (staged != null) {
                    return staged.orElse(null);
                }
            }
            return underlying.get(columnFamily, key);
        }

        @Override
        public byte[] get(final ColumnFamilyHandle columnFamily, final ReadOptions readOptions, final byte[] key) throws RocksDBException {
            if (!columnFamily.equals(offsetsColumnFamily)) {
                final java.util.Optional<byte[]> staged = buffer.get(Bytes.wrap(key));
                if (staged != null) {
                    return staged.orElse(null);
                }
            }
            return underlying.get(columnFamily, readOptions, key);
        }

        @Override
        public RocksIterator newIterator(final ColumnFamilyHandle columnFamily) {
            return underlying.newIterator(columnFamily);
        }

        @Override
        public void put(final ColumnFamilyHandle columnFamily, final byte[] key, final byte[] value) throws RocksDBException {
            buffer.stage(columnFamily, Bytes.wrap(key), value);
        }

        @Override
        public void delete(final ColumnFamilyHandle columnFamily, final byte[] key) throws RocksDBException {
            buffer.stage(columnFamily, Bytes.wrap(key), null);
        }

        @Override
        public void deleteRange(final ColumnFamilyHandle columnFamily, final byte[] from, final byte[] to) throws RocksDBException {
            buffer.stageDeleteRange(columnFamily, Bytes.wrap(from), Bytes.wrap(to));
        }

        @Override
        public void putAll(final ColumnFamilyAccessor cfAccessor,
                           final List<KeyValue<Bytes, byte[]>> entries) {
            // Batch writes must be staged like single-key puts. If written directly to RocksDB
            // (what the direct accessor does), the uncommitted data would sit in the store rather
            // than the buffer so would not get removed on error. Staging under one write-lock
            // acquisition also hides the batch from a concurrent IQ reader until complete,
            // matching the atomicity of the direct accessor's single db.write(batch). Reusing
            // cfAccessor.put() keeps the column-family layout — including the dual-CF upgrade
            // path — identical to a single-key put.
            buffer.stageAll(() -> {
                for (final KeyValue<Bytes, byte[]> entry : entries) {
                    cfAccessor.put(this, entry.key.get(), entry.value);
                }
            });
        }

        @Override
        public long approximateNumEntries(final ColumnFamilyHandle columnFamily) throws RocksDBException {
            return underlying.approximateNumEntries(columnFamily);
        }

        @Override
        public void flush(final ColumnFamilyHandle... columnFamilies) throws RocksDBException {
            underlying.flush(columnFamilies);
        }

        @Override
        public void reset() {
            underlying.reset();
        }

        @Override
        public void close() {
            buffer.close();
            underlying.close();
        }

        @Override
        public DBAccessor readOnly(final IsolationLevel isolationLevel) {
            Objects.requireNonNull(isolationLevel, "isolationLevel cannot be null");
            if (isolationLevel == IsolationLevel.READ_COMMITTED) {
                return underlying;
            } else {
                return this;
            }
        }

        @Override
        public ManagedKeyValueIterator<Bytes, byte[]> all(final ColumnFamilyHandle cf, final String storeName, final boolean forward) {
            return buffer.all(cf, forward);
        }

        @Override
        public ManagedKeyValueIterator<Bytes, byte[]> range(final ColumnFamilyHandle cf, final String storeName,
                                                              final Bytes from, final Bytes to,
                                                              final boolean forward, final boolean toInclusive) {
            return buffer.range(cf, from, to, forward, toInclusive);
        }

        @Override
        public ManagedKeyValueIterator<Bytes, byte[]> prefixScan(final ColumnFamilyHandle cf, final String storeName,
                                                                    final Bytes prefix, final Bytes to) {
            return buffer.range(cf, prefix, to, true, false);
        }

        @Override
        public void commitStagedWrites() {
            buffer.commit();
        }

        @Override
        public void rollbackStagedWrites() {
            buffer.rollback();
        }

        @Override
        public void updatePosition(final Position committedPosition, final StateStoreContext context) {
            buffer.updatePosition(context);
        }

        @Override
        public Position uncommittedPositionDeltas() {
            return buffer.pendingPosition();
        }

        @Override
        public void mergeUncommittedPositionInto(final Position committedPosition) {
            buffer.mergePendingPositionInto(committedPosition);
        }

    }

    interface ColumnFamilyAccessor {

        void put(final DBAccessor accessor, final byte[] key, final byte[] value);

        void prepareBatch(final List<KeyValue<Bytes, byte[]>> entries,
                          final WriteBatchInterface batch) throws RocksDBException;

        byte[] get(final DBAccessor accessor, final byte[] key) throws RocksDBException;

        byte[] get(final DBAccessor accessor, final byte[] key, final ReadOptions readOptions) throws RocksDBException;

        /**
         * In contrast to get(), we don't migrate the key to new CF.
         * <p>
         * Use for get() within delete() -- no need to migrate, as it's deleted anyway
         */
        byte[] getOnly(final DBAccessor accessor, final byte[] key) throws RocksDBException;

        ManagedKeyValueIterator<Bytes, byte[]> range(final DBAccessor accessor,
                                              final Bytes from,
                                              final Bytes to,
                                              final boolean forward);

        /**
         * Deletes keys entries in the range ['from', 'to'], including 'from' and excluding 'to'.
         */
        void deleteRange(final DBAccessor accessor, final byte[] from, final byte[] to);

        ManagedKeyValueIterator<Bytes, byte[]> all(final DBAccessor accessor, final boolean forward);

        ManagedKeyValueIterator<Bytes, byte[]> prefixScan(final DBAccessor accessor, final Bytes prefix);

        long approximateNumEntries(final DBAccessor accessor) throws RocksDBException;

        void commit(final DBAccessor accessor,
                    final Position position,
                    final Map<TopicPartition, Long> changelogOffsets) throws RocksDBException;

        void addToBatch(final byte[] key,
                        final byte[] value,
                        final WriteBatchInterface batch) throws RocksDBException;

        void close(final RocksDBStore.DBAccessor accessor) throws RocksDBException;

        /**
         * Initializes the ColumnFamily.
         * @return the position of the store based on the data in the ColumnFamily. If no offset position is found, an empty position is returned.
         * @throws ProcessorStateException if an invalid state is found and ignoreInvalidState is false
         */
        Position open(final RocksDBStore.DBAccessor accessor, final boolean ignoreInvalidState) throws RocksDBException, StreamsException;

        Long getCommittedOffset(final RocksDBStore.DBAccessor accessor, final TopicPartition partition) throws RocksDBException;

        /**
         * Returns the primary data column family handle.
         *
         * <p>This is the CF that all live puts target. It is passed to the transaction buffer
         * as its default CF for WriteBatch staging.
         *
         * <p>For dual-CF (upgrade-mode) stores this is the new-format CF, since all puts
         * land there and reads check it first.
         */
        ColumnFamilyHandle dataColumnFamily();

        /**
         * Returns every column family that holds store data. For dual-CF (upgrade-mode) stores these are
         * the legacy and the new-format CF, since deletes write to both.
         */
        default List<ColumnFamilyHandle> dataColumnFamilies() {
            return List.of(dataColumnFamily());
        }

        /**
         * Returns the column family handle used to persist offset metadata.
         *
         * <p>Reads from this CF must bypass the staged-write buffer so they always reflect
         * committed state, guarding against the case where a data key coincidentally matches
         * an offset key in the buffer.
         */
        ColumnFamilyHandle offsetsColumnFamily();
    }

    class SingleColumnFamilyAccessor extends AbstractColumnFamilyAccessor {
        private final ColumnFamilyHandle columnFamily;

        SingleColumnFamilyAccessor(final ColumnFamilyHandle offsetsColumnFamily, final ColumnFamilyHandle columnFamily) {
            super(offsetsColumnFamily, open, isTransactional);
            this.columnFamily = columnFamily;
        }

        @Override
        public void put(final DBAccessor accessor,
                        final byte[] key,
                        final byte[] value) {
            if (value == null) {
                try {
                    accessor.delete(columnFamily, key);
                } catch (final RocksDBException e) {
                    // String format is happening in wrapping stores. So formatted message is thrown from wrapping stores.
                    throw new ProcessorStateException("Error while removing key from store " + name, e);
                }
            } else {
                try {
                    accessor.put(columnFamily, key, value);
                } catch (final RocksDBException e) {
                    // String format is happening in wrapping stores. So formatted message is thrown from wrapping stores.
                    throw new ProcessorStateException("Error while putting key/value into store " + name, e);
                }
            }
        }

        @Override
        public void prepareBatch(final List<KeyValue<Bytes, byte[]>> entries,
                                 final WriteBatchInterface batch) throws RocksDBException {
            for (final KeyValue<Bytes, byte[]> entry : entries) {
                Objects.requireNonNull(entry.key, "key cannot be null");
                addToBatch(entry.key.get(), entry.value, batch);
            }
        }

        @Override
        public byte[] get(final DBAccessor accessor, final byte[] key) throws RocksDBException {
            return accessor.get(columnFamily, key);
        }

        @Override
        public byte[] get(final DBAccessor accessor, final byte[] key, final ReadOptions readOptions) throws RocksDBException {
            return accessor.get(columnFamily, readOptions, key);
        }

        @Override
        public byte[] getOnly(final DBAccessor accessor, final byte[] key) throws RocksDBException {
            return get(accessor, key);
        }

        @Override
        public ManagedKeyValueIterator<Bytes, byte[]> range(final DBAccessor accessor,
                                                            final Bytes from,
                                                            final Bytes to,
                                                            final boolean forward) {
            return accessor.range(columnFamily, name, from, to, forward, true);
        }

        @Override
        public void deleteRange(final DBAccessor accessor, final byte[] from, final byte[] to) {
            try {
                accessor.deleteRange(columnFamily, from, to);
            } catch (final RocksDBException e) {
                // String format is happening in wrapping stores. So formatted message is thrown from wrapping stores.
                throw new ProcessorStateException("Error while removing key from store " + name, e);
            }
        }

        @Override
        public ManagedKeyValueIterator<Bytes, byte[]> all(final DBAccessor accessor, final boolean forward) {
            return accessor.all(columnFamily, name, forward);
        }

        @Override
        public ManagedKeyValueIterator<Bytes, byte[]> prefixScan(final DBAccessor accessor, final Bytes prefix) {
            final Bytes to = incrementWithoutOverflow(prefix);
            return accessor.prefixScan(columnFamily, name, prefix, to);
        }

        @Override
        public long approximateNumEntries(final DBAccessor accessor) throws RocksDBException {
            return accessor.approximateNumEntries(columnFamily);
        }

        @Override
        public void addToBatch(final byte[] key,
                               final byte[] value,
                               final WriteBatchInterface batch) throws RocksDBException {
            if (value == null) {
                batch.delete(columnFamily, key);
            } else {
                batch.put(columnFamily, key, value);
            }
        }

        @Override
        public void close(final RocksDBStore.DBAccessor accessor) throws RocksDBException {
            try {
                super.close(accessor);
            } finally {
                columnFamily.close();
            }
        }

        @Override
        public ColumnFamilyHandle dataColumnFamily() {
            return columnFamily;
        }

        // Visible for testing
        ColumnFamilyHandle columnFamily() {
            return columnFamily;
        }
    }

    void restoreBatch(final Collection<ConsumerRecord<byte[], byte[]>> records) {
        synchronized (position) {
            try (final WriteBatch batch = new WriteBatch()) {
                for (final ConsumerRecord<byte[], byte[]> record : records) {
                    // Restore writes go straight to the base store (write(batch) below bypasses the
                    // transaction buffer), so the restored data is already committed — its position
                    // updates `position` directly, never the buffer's pending deltas.
                    ChangelogRecordDeserializationHelper.applyChecksAndUpdatePosition(
                        record,
                        consistencyEnabled,
                        position
                    );
                    // If version headers are not present or version is V0
                    cfAccessor.addToBatch(record.key(), record.value(), batch);
                }
                write(batch);
            } catch (final RocksDBException e) {
                throw new ProcessorStateException("Error restoring batch to store " + name, e);
            }
        }
    }

    // for testing
    public Options getOptions() {
        return userSpecifiedOptions;
    }

    @Override
    public Position getPosition() {
        synchronized (position) {
            return position.copy().merge(dbAccessor.uncommittedPositionDeltas());
        }
    }

    /**
     * Same as {@link ByteUtils#increment(Bytes)} but {@code null} is returned instead of throwing
     * {@code IndexOutOfBoundsException} in the event of overflow.
     *
     * @param input bytes to increment
     * @return A new copy of the incremented byte array, or {@code null} if incrementing would
     *         result in overflow.
     */
    static Bytes incrementWithoutOverflow(final Bytes input) {
        try {
            return ByteUtils.increment(input);
        } catch (final IndexOutOfBoundsException e) {
            return null;
        }
    }
}
