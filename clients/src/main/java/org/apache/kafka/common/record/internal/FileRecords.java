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
package org.apache.kafka.common.record.internal;

import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.network.FileReadException;
import org.apache.kafka.common.network.TransferableChannel;
import org.apache.kafka.common.record.internal.FileLogInputStream.FileChannelRecordBatch;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.common.utils.internals.AbstractIterator;
import org.apache.kafka.common.utils.internals.BufferSupplier;
import org.apache.kafka.common.utils.internals.CloseableIterator;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A {@link Records} implementation backed by a file. An optional start and end position can be applied to this
 * instance to enable slicing a range of the log records.
 */
public class FileRecords extends AbstractRecords implements Closeable {
    // Size of the buffer used to re-read a region that failed to transfer, see readFailure
    static final int REREAD_BUFFER_SIZE = 32 * 1024;

    /**
     * Notified when {@link #writeTo} fails in a way that may come from a failed read of the backing file: with a
     * {@link FileReadException} when the file could not be read, otherwise with an exception that may come from either
     * the file or the network channel, which re-reading the region with {@link #readFailure} tells apart.
     * It is called on the thread that failed to write, a network thread, so it must not do slow work such as reading
     * the file again.
     */
    @FunctionalInterface
    public interface TransferFailureHandler {
        /**
         * @param records The records that failed to be written
         * @param position The absolute position in the file of the region that was being written
         * @param count The size of the region
         * @param transferFailure The exception the write failed with, rethrown by {@link #writeTo} once this returns
         */
        void onTransferFailure(FileRecords records, long position, int count, IOException transferFailure);
    }

    private final boolean isSlice;
    private final int start;
    private final int end;
    // If not null, notified when writing to a network channel fails as described in TransferFailureHandler
    private final TransferFailureHandler transferFailureHandler;

    private final Iterable<FileLogInputStream.FileChannelRecordBatch> batches;

    // mutable state
    private final AtomicInteger size;
    private final FileChannel channel;
    private volatile File file;

    /**
     * The {@code FileRecords.open} methods should be used instead of this constructor whenever possible.
     * The constructor is visible for tests.
     */
    FileRecords(
        File file,
        FileChannel channel,
        int end
    ) throws IOException {
        this.file = file;
        this.channel = channel;
        this.start = 0;
        this.end = end;
        this.isSlice = false;
        this.transferFailureHandler = null;

        if (channel.size() > Integer.MAX_VALUE) {
            throw new KafkaException(
                "The size of segment " + file + " (" + channel.size() +
                ") is larger than the maximum allowed segment size of " + Integer.MAX_VALUE
            );
        }

        int limit = Math.min((int) channel.size(), end);
        this.size = new AtomicInteger(limit - start);

        // update the file position to the end of the file
        channel.position(limit);

        batches = batchesFrom(start);
    }

    /**
     * Constructor for creating a slice.
     *
     * This overloaded constructor avoids having to declare a checked IO exception.
     */
    private FileRecords(
        File file,
        FileChannel channel,
        int start,
        int end,
        TransferFailureHandler transferFailureHandler
    ) {
        this.file = file;
        this.channel = channel;
        this.start = start;
        this.end = end;
        this.isSlice = true;
        this.transferFailureHandler = transferFailureHandler;

        // don't check the file size since this is just a slice view
        this.size = new AtomicInteger(end - start);

        batches = batchesFrom(start);
    }

    @Override
    public int sizeInBytes() {
        return size.get();
    }

    /**
     * Get the underlying file.
     * @return The file
     */
    public File file() {
        return file;
    }

    /**
     * Get the underlying file channel.
     * @return The file channel
     */
    public FileChannel channel() {
        return channel;
    }

    /**
     * Read log batches into the given buffer until there are no bytes remaining in the buffer or the end of
     * this FileRecords object is reached.
     *
     * @param buffer The buffer to write the batches to
     * @param position Position to start reading from, relative to the start of this FileRecords object
     * @throws IOException If an I/O error occurs, see {@link FileChannel#read(ByteBuffer, long)} for details on the
     * possible exceptions.
     * @throws IllegalArgumentException If position is negative or greater than {@link #sizeInBytes()}
     */
    public void readInto(ByteBuffer buffer, int position) throws IOException {
        int currentSize = sizeInBytes();
        if (position < 0 || position > currentSize) {
            throw new IllegalArgumentException("Read position " + position + " is outside " + this);
        }
        buffer.limit(buffer.position() + Math.min(buffer.remaining(), currentSize - position));
        Utils.readFully(channel, buffer, position + this.start);
        buffer.flip();
    }

    @Override
    public FileRecords slice(int position, int size) {
        int availableBytes = availableBytes(position, size);
        int startPosition = this.start + position;

        return new FileRecords(file, channel, startPosition, startPosition + availableBytes, transferFailureHandler);
    }

    /**
     * Return a copy of this slice whose {@link #writeTo} notifies the given handler when writing to a network channel
     * fails in a way that may come from a failed read of the file, see {@link TransferFailureHandler}. Slices taken
     * from it with {@link #slice} notify the same handler. This instance is not modified.
     *
     * @param handler The handler to notify
     * @return A copy of this slice that notifies the handler
     * @throws IllegalStateException If this instance is not a slice
     */
    public FileRecords withTransferFailureHandler(TransferFailureHandler handler) {
        if (!isSlice)
            throw new IllegalStateException("A transfer failure handler can only be set on a slice of " + file);
        return new FileRecords(file, channel, start, end, Objects.requireNonNull(handler));
    }

    // Visible for testing
    public TransferFailureHandler transferFailureHandler() {
        return transferFailureHandler;
    }

    /**
     * Return a slice of records from this instance, the difference with {@link FileRecords#slice(int, int)} is
     * that the position is not necessarily on an offset boundary.
     *
     * This method is reserved for cases where offset alignment is not necessary, such as in the replication of raft
     * snapshots.
     *
     * @param position The start position to begin the read from
     * @param size The number of bytes after the start position to include
     * @return A unaligned slice of records on this message set limited based on the given position and size
     */
    public UnalignedFileRecords sliceUnaligned(int position, int size) {
        int availableBytes = availableBytes(position, size);
        return new UnalignedFileRecords(channel, this.start + position, availableBytes);
    }

    private int availableBytes(int position, int size) {
        // Cache current size in case concurrent write changes it
        int currentSizeInBytes = sizeInBytes();

        if (position < 0)
            throw new IllegalArgumentException("Invalid position: " + position + " in read from " + this);
        // position should always be relative to the start of the file hence compare with file size
        // to verify if the position is within the file.
        if (position > currentSizeInBytes)
            throw new IllegalArgumentException("Slice from position " + position + " exceeds end position of " + this);
        if (size < 0)
            throw new IllegalArgumentException("Invalid size: " + size + " in read from " + this);

        int end = this.start + position + size;
        // Handle integer overflow or if end is beyond the end of the file
        if (end < 0 || end > start + currentSizeInBytes)
            end = this.start + currentSizeInBytes;
        return end - (this.start + position);
    }

    /**
     * Append a set of records to the file. This method is not thread-safe and must be
     * protected with a lock.
     *
     * @param records The records to append
     * @return the number of bytes written to the underlying file
     */
    public int append(MemoryRecords records) throws IOException {
        if (records.sizeInBytes() > Integer.MAX_VALUE - size.get())
            throw new IllegalArgumentException("Append of size " + records.sizeInBytes() +
                    " bytes is too large for segment with current file position at " + size.get());

        int written = records.writeFullyTo(channel);
        size.getAndAdd(written);
        return written;
    }

    /**
     * Commit all written data to the physical disk
     */
    public void flush() throws IOException {
        channel.force(true);
    }

    /**
     * Close this record set. Callers are responsible for flushing and trimming before closing.
     */
    public void close() throws IOException {
        channel.close();
    }

    /**
     * Delete this message set from the filesystem
     * @throws IOException if deletion fails due to an I/O error
     * @return  {@code true} if the file was deleted by this method; {@code false} if the file could not be deleted
     *          because it did not exist
     */
    public boolean deleteIfExists() throws IOException {
        Utils.closeQuietly(channel, "FileChannel");
        return Files.deleteIfExists(file.toPath());
    }

    /**
     * Trim file when rolling to the next segment or preparing for shutdown
     */
    public void trim() throws IOException {
        truncateTo(sizeInBytes());
    }

    /**
     * Update the parent directory (to be used with caution since this does not reopen the file channel)
     * @param parentDir The new parent directory
     */
    public void updateParentDir(File parentDir) {
        this.file = new File(parentDir, file.getName());
    }

    /**
     * Rename the file that backs this message set
     * @throws IOException if rename fails.
     */
    public void renameTo(File f) throws IOException {
        try {
            Utils.atomicMoveWithFallback(file.toPath(), f.toPath(), false);
        } finally {
            this.file = f;
        }
    }

    /**
     * Truncate this file message set to the given size in bytes. Note that this API does no checking that the
     * given size falls on a valid message boundary.
     * In some versions of the JDK truncating to the same size as the file message set will cause an
     * update of the files mtime, so truncate is only performed if the targetSize is smaller than the
     * size of the underlying FileChannel.
     * It is expected that no other threads will do writes to the log when this function is called.
     * @param targetSize The size to truncate to. Must be between 0 and sizeInBytes.
     * @return The number of bytes truncated off
     */
    public int truncateTo(int targetSize) throws IOException {
        int originalSize = sizeInBytes();
        if (targetSize > originalSize || targetSize < 0)
            throw new KafkaException("Attempt to truncate log segment " + file + " to " + targetSize + " bytes failed, " +
                    " size of this log segment is " + originalSize + " bytes.");
        if (targetSize < (int) channel.size()) {
            channel.truncate(targetSize);
            size.set(targetSize);
        }
        return originalSize - targetSize;
    }

    @Override
    public int writeTo(TransferableChannel destChannel, int offset, int length) throws IOException {
        int oldSize = sizeInBytes();
        long position = start + offset;
        int count = Math.min(length, oldSize - offset);
        try {
            long newSize = Math.min(fileSize(position), end) - start;
            if (newSize < oldSize)
                throw new KafkaException(String.format(
                        "Size of FileRecords %s has been truncated during write: old size %d, new size %d",
                        file.getAbsolutePath(), oldSize, newSize));
            // safe to cast to int since `count` is an int
            return (int) destChannel.transferFrom(channel, position, count);
        } catch (IOException e) {
            if (transferFailureHandler != null && mayBeFileReadFailure(destChannel, e))
                transferFailureHandler.onTransferFailure(this, position, count, e);
            throw e;
        }
    }

    /**
     * The size of the backing file. Failing to get it counts as failing to read the file at the given position, where
     * the transfer was to start.
     */
    private long fileSize(long position) throws IOException {
        try {
            return channel.size();
        } catch (IOException e) {
            throw FileReadException.ofReadFailure(position, e);
        }
    }

    /**
     * Whether the given failure of {@link #writeTo} may come from a failed read of the backing file. A
     * {@link FileReadException} always does. A {@link ClosedChannelException} never does: the file or the network
     * channel was closed concurrently, by a deletion, a shutdown or a closing connection, which says nothing about the
     * medium. Any other exception does only if the network channel cannot tell a failed read of the file from a failed
     * write to the network channel, as when a single system call does both.
     */
    private static boolean mayBeFileReadFailure(TransferableChannel destChannel, IOException transferFailure) {
        if (transferFailure instanceof FileReadException)
            return true;
        return !(transferFailure instanceof ClosedChannelException) && !destChannel.distinguishesFileReadFailures();
    }

    /**
     * Read the given region of the backing file, after {@link #writeTo} failed on it with an exception that may come
     * from either the file or the network channel, to tell a storage failure from a socket failure. The whole region
     * is read rather than its first byte because, depending on the platform, the transfer may fail anywhere within it
     * without reporting progress. Only a failed read of an open channel counts as a storage failure: the end of the
     * file may be reached because the log was truncated concurrently (e.g. when the replica becomes a follower), and
     * the channel may have been closed concurrently, by a deletion or a shutdown; neither says anything about the
     * medium.
     *
     * @param position The absolute position of the region in the file
     * @param count The size of the region
     * @return The failure of the read, naming the file and the position, or empty if the region could be read or
     *         nothing can be concluded
     */
    public Optional<IOException> readFailure(long position, int count) {
        ByteBuffer buffer = ByteBuffer.allocate(Math.min(count, REREAD_BUFFER_SIZE));
        long regionEnd = position + count;
        long readPosition = position;
        try {
            while (readPosition < regionEnd) {
                buffer.clear();
                buffer.limit((int) Math.min(buffer.capacity(), regionEnd - readPosition));
                int bytesRead = channel.read(buffer, readPosition);
                if (bytesRead <= 0)
                    return Optional.empty();
                readPosition += bytesRead;
            }
            return Optional.empty();
        } catch (ClosedChannelException e) {
            return Optional.empty();
        } catch (IOException e) {
            return Optional.of(new IOException("Failed to read " + file.getAbsolutePath() + " at position "
                    + readPosition + " after failing to write " + count + " bytes from position " + position
                    + " to a network channel", e));
        }
    }

    /**
     * Search forward for the file position of the message batch whose last offset that is greater
     * than or equal to the target offset. If no such batch is found, return null.
     *
     * @param targetOffset The offset to search for.
     * @param startingPosition The starting position in the file to begin searching from.
     * @return the batch's base offset, its physical position, and its size (including log overhead)
     */
    public LogOffsetPosition searchForOffsetFromPosition(long targetOffset, int startingPosition) {
        FileChannelRecordBatch prevBatch = null;
        // The following logic is intentionally designed to minimize memory usage by avoiding
        // unnecessary calls to lastOffset() for every batch.
        // Instead, we use baseOffset() comparisons when possible, and only check lastOffset() when absolutely necessary.
        for (FileChannelRecordBatch batch : batchesFrom(startingPosition)) {
            // If baseOffset exactly equals targetOffset, return immediately
            if (batch.baseOffset() == targetOffset) {
                return LogOffsetPosition.fromBatch(batch);
            }

            // If we find the first batch with baseOffset greater than targetOffset
            if (batch.baseOffset() > targetOffset) {
                // If the previous batch contains the target
                if (prevBatch != null && prevBatch.lastOffset() >= targetOffset)
                    return LogOffsetPosition.fromBatch(prevBatch);
                else {
                    // If there's no previous batch or the previous batch doesn't contain the
                    // target, return the current batch
                    return LogOffsetPosition.fromBatch(batch);
                }
            }
            prevBatch = batch;
        }
        // Only one case would reach here: all batches have baseOffset less than targetOffset
        // Check if the last batch contains the target
        if (prevBatch != null && prevBatch.lastOffset() >= targetOffset)
            return LogOffsetPosition.fromBatch(prevBatch);

        return null;
    }

    /**
     * Search forward for the first message that meets the following requirements:
     * - Message's timestamp is greater than or equals to the targetTimestamp.
     * - Message's position in the log file is greater than or equals to the startingPosition.
     * - Message's offset is greater than or equals to the startingOffset.
     *
     * This overload is only used by tests. Production code uses
     * {@link #searchForTimestamp(long, int, int, long, int)}, which also bounds the search by an end position.
     *
     * @param targetTimestamp The timestamp to search for.
     * @param startingPosition The starting position to search.
     * @param startingOffset The starting offset to search.
     * @param maxRecordBodySize The maximum declared (decompressed) body size of a single record; a compressed
     *                          record exceeding it is rejected with an InvalidRecordException before its body is
     *                          allocated. Pass {@link Records#SOFT_MAX_ARRAY_LENGTH} for no limit beyond the
     *                          array-length ceiling.
     * @return The timestamp and offset of the message found. Null if no message is found.
     */
    public TimestampAndOffset searchForTimestamp(long targetTimestamp, int startingPosition, long startingOffset,
                                                 int maxRecordBodySize) {
        return searchForTimestamp(targetTimestamp, startingPosition, Integer.MAX_VALUE, startingOffset, maxRecordBodySize);
    }

    /**
     * Search forward for the first message that meets the following requirements:
     * - Message's timestamp is greater than or equals to the targetTimestamp.
     * - Message's position in the log file is greater than or equals to the startingPosition and less than endPosition.
     * - Message's offset is greater than or equals to the startingOffset.
     *
     * {@code endPosition} is an exclusive file position. It is capped at the end of the valid data, so a
     * preallocated tail is never read.
     */
    public TimestampAndOffset searchForTimestamp(long targetTimestamp, int startingPosition, int endPosition,
                                                 long startingOffset, int maxRecordBodySize) {
        for (RecordBatch batch : batchesFrom(startingPosition, endPosition)) {
            if (batch.maxTimestamp() >= targetTimestamp) {
                // We found a message
                try (CloseableIterator<Record> iterator = batch.streamingIterator(BufferSupplier.NO_CACHING, maxRecordBodySize)) {
                    while (iterator.hasNext()) {
                        Record record = iterator.next();
                        long timestamp = record.timestamp();
                        if (timestamp >= targetTimestamp && record.offset() >= startingOffset)
                            return new TimestampAndOffset(timestamp, record.offset(),
                                    maybeLeaderEpoch(batch.partitionLeaderEpoch()));
                    }
                }
            }
        }
        return null;
    }

    /**
     * Return the largest timestamp of the messages after a given position in this file message set.
     * @param startingPosition The starting position.
     * @return The largest timestamp of the messages after the given position.
     */
    public TimestampAndOffset largestTimestampAfter(int startingPosition) {
        return largestTimestampAfter(startingPosition, Integer.MAX_VALUE, false);
    }

    /**
     * Return the largest timestamp of the messages in {@code [startingPosition, endPosition)} of this file message set.
     * {@code endPosition} is capped at the end of the valid data, so a preallocated tail is never read.
     * On a tie, the earliest batch wins.
     * @param startingPosition The starting position.
     * @param endPosition The exclusive end position.
     * @param skipControlBatches Whether to ignore control batches, such as transaction markers, which consumers never return.
     * @return The largest timestamp of the messages in the given range. The timestamp is
     *         {@link RecordBatch#NO_TIMESTAMP} and the offset is -1 if the range has no matching batches.
     */
    public TimestampAndOffset largestTimestampAfter(int startingPosition, int endPosition, boolean skipControlBatches) {
        long maxTimestamp = RecordBatch.NO_TIMESTAMP;
        long shallowOffsetOfMaxTimestamp = -1L;
        int leaderEpochOfMaxTimestamp = RecordBatch.NO_PARTITION_LEADER_EPOCH;

        for (RecordBatch batch : batchesFrom(startingPosition, endPosition)) {
            if (skipControlBatches && batch.isControlBatch())
                continue;
            long timestamp = batch.maxTimestamp();
            if (timestamp > maxTimestamp) {
                maxTimestamp = timestamp;
                shallowOffsetOfMaxTimestamp = batch.lastOffset();
                leaderEpochOfMaxTimestamp = batch.partitionLeaderEpoch();
            }
        }
        return new TimestampAndOffset(maxTimestamp, shallowOffsetOfMaxTimestamp,
                maybeLeaderEpoch(leaderEpochOfMaxTimestamp));
    }

    private Optional<Integer> maybeLeaderEpoch(int leaderEpoch) {
        return leaderEpoch == RecordBatch.NO_PARTITION_LEADER_EPOCH ?
                Optional.empty() : Optional.of(leaderEpoch);
    }

    /**
     * Get an iterator over the record batches in the file. Note that the batches are
     * backed by the open file channel. When the channel is closed (i.e. when this instance
     * is closed), the batches will generally no longer be readable.
     * @return An iterator over the batches
     */
    @Override
    public Iterable<FileChannelRecordBatch> batches() {
        return batches;
    }

    @Override
    public String toString() {
        return "FileRecords(size=" + sizeInBytes() +
                ", file=" + file +
                ", start=" + start +
                ", end=" + end +
                ")";
    }

    /**
     * Get an iterator over the record batches in the file, starting at a specific position. This is similar to
     * {@link #batches()} except that callers specify a particular position to start reading the batches from. This
     * method must be used with caution: the start position passed in must be a known start of a batch.
     * @param start The position to start record iteration from; must be a known position for start of a batch
     * @return An iterator over batches starting from {@code start}
     */
    public Iterable<FileChannelRecordBatch> batchesFrom(final int start) {
        return () -> batchIterator(start);
    }

    /**
     * Iterate batches in {@code [start, end)}. {@code end} is a file position that is capped at the end of the
     * valid data ({@link #sizeInBytes()}, or the slice end), so a preallocated tail is never read.
     */
    public Iterable<FileChannelRecordBatch> batchesFrom(final int start, final int end) {
        return () -> batchIterator(start, end);
    }

    @Override
    public AbstractIterator<FileChannelRecordBatch> batchIterator() {
        return batchIterator(start);
    }

    private AbstractIterator<FileChannelRecordBatch> batchIterator(int start) {
        return batchIterator(start, Integer.MAX_VALUE);
    }

    private AbstractIterator<FileChannelRecordBatch> batchIterator(int start, int end) {
        int boundedEnd = Math.min(end, isSlice ? this.end : sizeInBytes());
        FileLogInputStream inputStream = new FileLogInputStream(this, start, boundedEnd);
        return new RecordBatchIterator<>(inputStream);
    }

    public static FileRecords open(File file,
                                   boolean mutable,
                                   boolean fileAlreadyExists,
                                   int initFileSize,
                                   boolean preallocate) throws IOException {
        FileChannel channel = openChannel(file, mutable, fileAlreadyExists, initFileSize, preallocate);
        int end = (!fileAlreadyExists && preallocate) ? 0 : Integer.MAX_VALUE;
        return new FileRecords(file, channel, end);
    }

    public static FileRecords open(File file,
                                   boolean fileAlreadyExists,
                                   int initFileSize,
                                   boolean preallocate) throws IOException {
        return open(file, true, fileAlreadyExists, initFileSize, preallocate);
    }

    public static FileRecords open(File file, boolean mutable) throws IOException {
        return open(file, mutable, false, 0, false);
    }

    public static FileRecords open(File file) throws IOException {
        return open(file, true);
    }

    /**
     * Open a channel for the given file
     * For windows NTFS and some old LINUX file system, set preallocate to true and initFileSize
     * with one value (for example 512 * 1025 *1024 ) can improve the kafka produce performance.
     * @param file File path
     * @param mutable whether the file is opened for writing
     * @param fileAlreadyExists File already exists or not
     * @param initFileSize The size used for pre allocate file, for example 512 * 1025 *1024
     * @param preallocate Pre-allocate file or not, gotten from configuration.
     */
    private static FileChannel openChannel(File file,
                                           boolean mutable,
                                           boolean fileAlreadyExists,
                                           int initFileSize,
                                           boolean preallocate) throws IOException {
        if (mutable) {
            if (fileAlreadyExists || !preallocate) {
                return FileChannel.open(file.toPath(), StandardOpenOption.CREATE, StandardOpenOption.READ,
                        StandardOpenOption.WRITE);
            } else {
                RandomAccessFile randomAccessFile = new RandomAccessFile(file, "rw");
                try {
                    randomAccessFile.setLength(initFileSize);
                    return randomAccessFile.getChannel();
                } catch (IOException e) {
                    randomAccessFile.close();
                    throw e;
                }
            }
        } else {
            return FileChannel.open(file.toPath());
        }
    }

    public static class LogOffsetPosition {
        public final long offset;
        public final int position;
        public final int size;

        public static LogOffsetPosition fromBatch(FileChannelRecordBatch batch) {
            return new LogOffsetPosition(batch.baseOffset(), batch.position(), batch.sizeInBytes());
        }

        public LogOffsetPosition(long offset, int position, int size) {
            this.offset = offset;
            this.position = position;
            this.size = size;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o)
                return true;
            if (o == null || getClass() != o.getClass())
                return false;

            LogOffsetPosition that = (LogOffsetPosition) o;

            return offset == that.offset &&
                    position == that.position &&
                    size == that.size;

        }

        @Override
        public int hashCode() {
            int result = Long.hashCode(offset);
            result = 31 * result + position;
            result = 31 * result + size;
            return result;
        }

        @Override
        public String toString() {
            return "LogOffsetPosition(" +
                    "offset=" + offset +
                    ", position=" + position +
                    ", size=" + size +
                    ')';
        }
    }

    public static class TimestampAndOffset {
        public final long timestamp;
        public final long offset;
        public final Optional<Integer> leaderEpoch;

        public TimestampAndOffset(long timestamp, long offset, Optional<Integer> leaderEpoch) {
            this.timestamp = timestamp;
            this.offset = offset;
            this.leaderEpoch = leaderEpoch;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            TimestampAndOffset that = (TimestampAndOffset) o;
            return timestamp == that.timestamp &&
                    offset == that.offset &&
                    Objects.equals(leaderEpoch, that.leaderEpoch);
        }

        @Override
        public int hashCode() {
            return Objects.hash(timestamp, offset, leaderEpoch);
        }

        @Override
        public String toString() {
            return "TimestampAndOffset(" +
                    "timestamp=" + timestamp +
                    ", offset=" + offset +
                    ", leaderEpoch=" + leaderEpoch +
                    ')';
        }
    }
}
