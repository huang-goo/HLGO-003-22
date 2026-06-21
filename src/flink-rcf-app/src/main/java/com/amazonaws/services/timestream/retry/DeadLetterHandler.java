/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.timestream.retry;

import com.amazonaws.services.timestreamwrite.model.Record;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

public class DeadLetterHandler implements Serializable {

    private static final long serialVersionUID = 1L;
    private static final Logger logger = LoggerFactory.getLogger(DeadLetterHandler.class);

    private final boolean enabled;
    private final int maxDlqSize;
    private final List<DeadLetterEntry> deadLetterQueue;
    private final AtomicLong totalDiscardedCount;
    private final AtomicLong totalPermanentErrorCount;

    public DeadLetterHandler(boolean enabled) {
        this(enabled, 10000);
    }

    public DeadLetterHandler(boolean enabled, int maxDlqSize) {
        this.enabled = enabled;
        this.maxDlqSize = maxDlqSize;
        this.deadLetterQueue = new CopyOnWriteArrayList<>();
        this.totalDiscardedCount = new AtomicLong(0);
        this.totalPermanentErrorCount = new AtomicLong(0);
    }

    public void handle(RetryableRecord retryableRecord, String reason, ErrorSource source) {
        totalPermanentErrorCount.incrementAndGet();

        if (!enabled) {
            logger.warn("DLQ disabled, discarding record permanently. RecordId={}, reason={}, retryCount={}, ageMs={}",
                    retryableRecord.getRecordId(), reason,
                    retryableRecord.getRetryCount(), retryableRecord.getAgeMs());
            totalDiscardedCount.incrementAndGet();
            return;
        }

        DeadLetterEntry entry = new DeadLetterEntry(
                retryableRecord.getRecord(),
                retryableRecord.getRecordId(),
                retryableRecord.getRetryCount(),
                retryableRecord.getAgeMs(),
                retryableRecord.getCreatedAt(),
                reason,
                source,
                retryableRecord.getLastErrorMessage()
        );

        if (deadLetterQueue.size() >= maxDlqSize) {
            int overflow = deadLetterQueue.size() - maxDlqSize + 1;
            for (int i = 0; i < overflow; i++) {
                if (!deadLetterQueue.isEmpty()) {
                    DeadLetterEntry removed = deadLetterQueue.remove(0);
                    logger.warn("DLQ capacity reached, evicting oldest entry. RecordId={}", removed.getRecordId());
                    totalDiscardedCount.incrementAndGet();
                }
            }
        }

        deadLetterQueue.add(entry);

        logger.error("Record moved to DLQ. RecordId={}, retryCount={}, ageMs={}, reason={}, source={}, lastError={}",
                retryableRecord.getRecordId(),
                retryableRecord.getRetryCount(),
                retryableRecord.getAgeMs(),
                reason,
                source,
                retryableRecord.getLastErrorMessage());
    }

    public List<DeadLetterEntry> drainAllEntries() {
        if (deadLetterQueue.isEmpty()) {
            return Collections.emptyList();
        }
        List<DeadLetterEntry> entries = new ArrayList<>(deadLetterQueue);
        deadLetterQueue.clear();
        return entries;
    }

    public List<DeadLetterEntry> getSnapshot() {
        return new ArrayList<>(deadLetterQueue);
    }

    public int getDlqSize() {
        return deadLetterQueue.size();
    }

    public long getTotalDiscardedCount() {
        return totalDiscardedCount.get();
    }

    public long getTotalPermanentErrorCount() {
        return totalPermanentErrorCount.get();
    }

    public boolean isEnabled() {
        return enabled;
    }

    public void restoreEntries(List<DeadLetterEntry> entries) {
        if (entries != null && !entries.isEmpty()) {
            int available = maxDlqSize - deadLetterQueue.size();
            int toRestore = Math.min(available, entries.size());
            if (toRestore > 0) {
                deadLetterQueue.addAll(entries.subList(0, toRestore));
            }
            if (toRestore < entries.size()) {
                int dropped = entries.size() - toRestore;
                totalDiscardedCount.addAndGet(dropped);
                logger.warn("DLQ restore dropped {} entries due to capacity limit", dropped);
            }
        }
    }

    public enum ErrorSource {
        REJECTED_RECORD,
        EXCEPTION,
        MAX_RETRIES_EXCEEDED,
        MAX_REPLAY_WINDOW_EXCEEDED
    }

    public static class DeadLetterEntry implements Serializable {
        private static final long serialVersionUID = 1L;

        private final Record record;
        private final String recordId;
        private final int retryCount;
        private final long ageMs;
        private final long createdAt;
        private final String discardReason;
        private final ErrorSource errorSource;
        private final String lastErrorMessage;
        private final long timestamp;

        public DeadLetterEntry(Record record, String recordId, int retryCount, long ageMs,
                               long createdAt, String discardReason, ErrorSource errorSource,
                               String lastErrorMessage) {
            this.record = record;
            this.recordId = recordId;
            this.retryCount = retryCount;
            this.ageMs = ageMs;
            this.createdAt = createdAt;
            this.discardReason = discardReason;
            this.errorSource = errorSource;
            this.lastErrorMessage = lastErrorMessage;
            this.timestamp = System.currentTimeMillis();
        }

        public Record getRecord() {
            return record;
        }

        public String getRecordId() {
            return recordId;
        }

        public int getRetryCount() {
            return retryCount;
        }

        public long getAgeMs() {
            return ageMs;
        }

        public long getCreatedAt() {
            return createdAt;
        }

        public String getDiscardReason() {
            return discardReason;
        }

        public ErrorSource getErrorSource() {
            return errorSource;
        }

        public String getLastErrorMessage() {
            return lastErrorMessage;
        }

        public long getTimestamp() {
            return timestamp;
        }

        @Override
        public String toString() {
            return "DeadLetterEntry{" +
                    "recordId='" + recordId + '\'' +
                    ", retryCount=" + retryCount +
                    ", ageMs=" + ageMs +
                    ", discardReason='" + discardReason + '\'' +
                    ", errorSource=" + errorSource +
                    ", lastErrorMessage='" + lastErrorMessage + '\'' +
                    '}';
        }
    }
}
