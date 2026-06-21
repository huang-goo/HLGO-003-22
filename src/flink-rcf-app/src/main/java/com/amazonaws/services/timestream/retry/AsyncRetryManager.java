/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.timestream.retry;

import com.amazonaws.services.timestreamwrite.AmazonTimestreamWrite;
import com.amazonaws.services.timestreamwrite.model.RejectedRecord;
import com.amazonaws.services.timestreamwrite.model.RejectedRecordsException;
import com.amazonaws.services.timestreamwrite.model.Record;
import com.amazonaws.services.timestreamwrite.model.WriteRecordsRequest;
import com.amazonaws.services.timestreamwrite.model.WriteRecordsResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.DelayQueue;
import java.util.concurrent.Delayed;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

public class AsyncRetryManager implements Serializable {

    private static final long serialVersionUID = 1L;
    private static final Logger logger = LoggerFactory.getLogger(AsyncRetryManager.class);

    private final TimestreamRetryConfig config;
    private final ErrorClassifier errorClassifier;
    private final ExponentialBackoffStrategy backoffStrategy;
    private final DeadLetterHandler deadLetterHandler;
    private final RecordIdGenerator idGenerator;

    private final transient DelayQueue<DelayedRetryEntry> delayedRetryQueue;
    private final transient ConcurrentMap<String, RetryableRecord> inFlightRecords;
    private final transient List<RetryableRecord> immediateRetryQueue;
    private final transient ReentrantLock immediateRetryLock;

    private final AtomicBoolean running;
    private final AtomicLong totalImmediateRetries;
    private final AtomicLong totalDelayedRetries;
    private final AtomicLong totalSuccessfulRetries;
    private final AtomicLong totalRetryFailures;

    private transient ExecutorService retryExecutor;
    private transient Thread retryDispatchThread;
    private transient AmazonTimestreamWrite writeClient;
    private transient String db;
    private transient String table;
    private transient int batchSize;

    public AsyncRetryManager(TimestreamRetryConfig config) {
        this.config = config;
        this.errorClassifier = new ErrorClassifier();
        this.backoffStrategy = new ExponentialBackoffStrategy(config);
        this.deadLetterHandler = new DeadLetterHandler(config.isDeadLetterQueueEnabled());
        this.idGenerator = new RecordIdGenerator();

        this.delayedRetryQueue = new DelayQueue<>();
        this.inFlightRecords = new ConcurrentHashMap<>();
        this.immediateRetryQueue = Collections.synchronizedList(new ArrayList<>());
        this.immediateRetryLock = new ReentrantLock();

        this.running = new AtomicBoolean(false);
        this.totalImmediateRetries = new AtomicLong(0);
        this.totalDelayedRetries = new AtomicLong(0);
        this.totalSuccessfulRetries = new AtomicLong(0);
        this.totalRetryFailures = new AtomicLong(0);
    }

    public void initialize(AmazonTimestreamWrite writeClient, String db, String table, int batchSize) {
        this.writeClient = writeClient;
        this.db = db;
        this.table = table;
        this.batchSize = batchSize;
    }

    public void start() {
        if (running.compareAndSet(false, true)) {
            int poolSize = config.getRetryThreadPoolSize();
            this.retryExecutor = Executors.newFixedThreadPool(poolSize, r -> {
                Thread t = new Thread(r, "timestream-retry-worker");
                t.setDaemon(true);
                return t;
            });

            this.retryDispatchThread = new Thread(this::dispatchLoop, "timestream-retry-dispatcher");
            this.retryDispatchThread.setDaemon(true);
            this.retryDispatchThread.start();

            logger.info("AsyncRetryManager started with poolSize={}, queueCapacity={}",
                    poolSize, config.getRetryQueueCapacity());
        }
    }

    public void stop() {
        if (running.compareAndSet(true, false)) {
            if (retryDispatchThread != null) {
                retryDispatchThread.interrupt();
            }
            if (retryExecutor != null) {
                retryExecutor.shutdown();
                try {
                    if (!retryExecutor.awaitTermination(30, TimeUnit.SECONDS)) {
                        retryExecutor.shutdownNow();
                    }
                } catch (InterruptedException e) {
                    retryExecutor.shutdownNow();
                    Thread.currentThread().interrupt();
                }
            }
            logger.info("AsyncRetryManager stopped. Stats: immediateRetries={}, delayedRetries={}, " +
                            "successfulRetries={}, retryFailures={}, dlqSize={}",
                    totalImmediateRetries.get(), totalDelayedRetries.get(),
                    totalSuccessfulRetries.get(), totalRetryFailures.get(),
                    deadLetterHandler.getDlqSize());
        }
    }

    private void dispatchLoop() {
        logger.debug("Retry dispatch loop started");
        while (running.get() && !Thread.currentThread().isInterrupted()) {
            try {
                processImmediateRetryQueue();
                processDelayedRetryQueue();
                purgeExpiredRecords();

                long pollInterval = config.getRetryPollIntervalMs();
                DelayedRetryEntry nextEntry = delayedRetryQueue.poll(pollInterval, TimeUnit.MILLISECONDS);
                if (nextEntry != null) {
                    submitRetryTask(nextEntry.getRetryableRecord());
                }

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                logger.debug("Retry dispatch loop interrupted");
                break;
            } catch (Exception e) {
                logger.error("Error in retry dispatch loop", e);
                try {
                    Thread.sleep(config.getRetryPollIntervalMs());
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
        flushRemainingRecords();
        logger.debug("Retry dispatch loop exited");
    }

    private void processImmediateRetryQueue() {
        immediateRetryLock.lock();
        try {
            if (immediateRetryQueue.isEmpty()) {
                return;
            }
            List<RetryableRecord> batch = new ArrayList<>(batchSize);
            Iterator<RetryableRecord> iterator = immediateRetryQueue.iterator();
            while (iterator.hasNext() && batch.size() < batchSize) {
                RetryableRecord record = iterator.next();
                if (record.isExpired(config.getMaxReplayWindowMs())) {
                    iterator.remove();
                    sendToDlq(record, "Replay window exceeded during immediate retry",
                            DeadLetterHandler.ErrorSource.MAX_REPLAY_WINDOW_EXCEEDED);
                    continue;
                }
                batch.add(record);
                iterator.remove();
            }
            if (!batch.isEmpty()) {
                submitBatchRetryTask(batch);
            }
        } finally {
            immediateRetryLock.unlock();
        }
    }

    private void processDelayedRetryQueue() {
        List<DelayedRetryEntry> expired = new ArrayList<>();
        delayedRetryQueue.drainTo(expired, batchSize);
        if (!expired.isEmpty()) {
            List<RetryableRecord> batch = new ArrayList<>(expired.size());
            for (DelayedRetryEntry entry : expired) {
                RetryableRecord record = entry.getRetryableRecord();
                if (record.isExpired(config.getMaxReplayWindowMs())) {
                    sendToDlq(record, "Replay window exceeded during delayed retry",
                            DeadLetterHandler.ErrorSource.MAX_REPLAY_WINDOW_EXCEEDED);
                    continue;
                }
                batch.add(record);
            }
            if (!batch.isEmpty()) {
                submitBatchRetryTask(batch);
            }
        }
    }

    private void purgeExpiredRecords() {
        delayedRetryQueue.removeIf(entry -> {
            RetryableRecord record = entry.getRetryableRecord();
            if (record.isExpired(config.getMaxReplayWindowMs())) {
                sendToDlq(record, "Purge: replay window exceeded",
                        DeadLetterHandler.ErrorSource.MAX_REPLAY_WINDOW_EXCEEDED);
                return true;
            }
            return false;
        });
    }

    private void submitRetryTask(RetryableRecord record) {
        if (record.isExpired(config.getMaxReplayWindowMs())) {
            sendToDlq(record, "Replay window exceeded before retry",
                    DeadLetterHandler.ErrorSource.MAX_REPLAY_WINDOW_EXCEEDED);
            return;
        }
        List<RetryableRecord> batch = new ArrayList<>(1);
        batch.add(record);
        submitBatchRetryTask(batch);
    }

    private void submitBatchRetryTask(List<RetryableRecord> batch) {
        if (retryExecutor == null || retryExecutor.isShutdown()) {
            logger.warn("Retry executor not available, queuing {} records for later", batch.size());
            immediateRetryLock.lock();
            try {
                immediateRetryQueue.addAll(0, batch);
            } finally {
                immediateRetryLock.unlock();
            }
            return;
        }

        for (RetryableRecord r : batch) {
            inFlightRecords.put(r.getRecordId(), r);
        }

        retryExecutor.submit(() -> executeRetryBatch(batch));
    }

    private void executeRetryBatch(List<RetryableRecord> retryableRecords) {
        if (retryableRecords == null || retryableRecords.isEmpty()) {
            return;
        }

        List<Record> records = new ArrayList<>(retryableRecords.size());
        for (RetryableRecord rr : retryableRecords) {
            records.add(rr.getRecord());
        }

        WriteRecordsRequest request = new WriteRecordsRequest()
                .withDatabaseName(db)
                .withTableName(table)
                .withRecords(records);

        try {
            WriteRecordsResult result = writeClient.writeRecords(request);
            logger.debug("Retry batch write successful. Records={}, status={}",
                    records.size(), result.getSdkHttpMetadata().getHttpStatusCode());

            for (RetryableRecord rr : retryableRecords) {
                inFlightRecords.remove(rr.getRecordId());
            }
            totalSuccessfulRetries.addAndGet(retryableRecords.size());

        } catch (RejectedRecordsException e) {
            handleRejectedRecordsInRetry(retryableRecords, e);
        } catch (Exception e) {
            handleExceptionInRetry(retryableRecords, e);
        }
    }

    private void handleRejectedRecordsInRetry(List<RetryableRecord> batch, RejectedRecordsException e) {
        List<RejectedRecord> rejectedList = e.getRejectedRecords();
        if (rejectedList == null || rejectedList.isEmpty()) {
            handleExceptionInRetry(batch, e);
            return;
        }

        boolean[] successfullyWritten = new boolean[batch.size()];
        for (RejectedRecord rejected : rejectedList) {
            int index = rejected.getRecordIndex();
            if (index >= 0 && index < batch.size()) {
                RetryableRecord retryable = batch.get(index);
                inFlightRecords.remove(retryable.getRecordId());
                retryable.incrementRetryCount();
                retryable.setLastErrorMessage(rejected.getReason());

                RetryAction action = errorClassifier.classifyRejectedRecord(rejected);
                retryable.setLastRetryAction(action);
                routeRetryableRecord(retryable, action,
                        DeadLetterHandler.ErrorSource.REJECTED_RECORD);
            }
        }

        for (int i = 0; i < batch.size(); i++) {
            if (!successfullyWritten[i] && !isInRejectedList(i, rejectedList)) {
                RetryableRecord retryable = batch.get(i);
                inFlightRecords.remove(retryable.getRecordId());
                totalSuccessfulRetries.incrementAndGet();
            }
        }

        totalRetryFailures.addAndGet(rejectedList.size());
    }

    private boolean isInRejectedList(int index, List<RejectedRecord> rejected) {
        for (RejectedRecord r : rejected) {
            if (r.getRecordIndex() == index) {
                return true;
            }
        }
        return false;
    }

    private void handleExceptionInRetry(List<RetryableRecord> batch, Exception e) {
        RetryAction action = errorClassifier.classifyException(e);
        totalRetryFailures.addAndGet(batch.size());

        for (RetryableRecord retryable : batch) {
            inFlightRecords.remove(retryable.getRecordId());
            retryable.incrementRetryCount();
            retryable.setLastErrorMessage(e.getMessage());
            retryable.setLastRetryAction(action);
            routeRetryableRecord(retryable, action, DeadLetterHandler.ErrorSource.EXCEPTION);
        }
    }

    private void routeRetryableRecord(RetryableRecord record, RetryAction action,
                                      DeadLetterHandler.ErrorSource source) {
        if (record.isExpired(config.getMaxReplayWindowMs())) {
            sendToDlq(record, "Replay window exceeded during routing",
                    DeadLetterHandler.ErrorSource.MAX_REPLAY_WINDOW_EXCEEDED);
            return;
        }

        if (record.getRetryCount() > config.getMaxRetryAttempts()) {
            sendToDlq(record, "Max retry attempts exceeded (" + config.getMaxRetryAttempts() + ")",
                    DeadLetterHandler.ErrorSource.MAX_RETRIES_EXCEEDED);
            return;
        }

        switch (action) {
            case IMMEDIATE_RETRY:
                record.setNextRetryAt(System.currentTimeMillis());
                totalImmediateRetries.incrementAndGet();
                immediateRetryLock.lock();
                try {
                    immediateRetryQueue.add(record);
                } finally {
                    immediateRetryLock.unlock();
                }
                logger.debug("Record queued for immediate retry. RecordId={}, retryCount={}",
                        record.getRecordId(), record.getRetryCount());
                break;

            case DELAYED_RETRY:
                long backoff = backoffStrategy.calculateBackoffMs(record.getRetryCount());
                long nextRetry = System.currentTimeMillis() + backoff;
                record.setNextRetryAt(nextRetry);
                totalDelayedRetries.incrementAndGet();
                delayedRetryQueue.offer(new DelayedRetryEntry(record));
                logger.debug("Record queued for delayed retry. RecordId={}, retryCount={}, backoffMs={}",
                        record.getRecordId(), record.getRetryCount(), backoff);
                break;

            case PERMANENT_DISCARD:
            default:
                sendToDlq(record, "Classified as permanent error", source);
                break;
        }
    }

    private void sendToDlq(RetryableRecord record, String reason, DeadLetterHandler.ErrorSource source) {
        deadLetterHandler.handle(record, reason, source);
    }

    public RetryableRecord createRetryableRecord(Record record) {
        String id = idGenerator.generateId(record);
        return new RetryableRecord(record, id);
    }

    public void handleFailedRecord(RetryableRecord record, RetryAction action,
                                   String errorMessage, DeadLetterHandler.ErrorSource source) {
        record.incrementRetryCount();
        record.setLastErrorMessage(errorMessage);
        record.setLastRetryAction(action);
        routeRetryableRecord(record, action, source);
    }

    public void handleFailedRecordsImmediate(List<RetryableRecord> records) {
        for (RetryableRecord record : records) {
            if (record.isExpired(config.getMaxReplayWindowMs())) {
                sendToDlq(record, "Replay window exceeded",
                        DeadLetterHandler.ErrorSource.MAX_REPLAY_WINDOW_EXCEEDED);
            } else {
                record.setNextRetryAt(System.currentTimeMillis());
                totalImmediateRetries.incrementAndGet();
                immediateRetryLock.lock();
                try {
                    immediateRetryQueue.add(record);
                } finally {
                    immediateRetryLock.unlock();
                }
            }
        }
    }

    public int getDelayedQueueSize() {
        return delayedRetryQueue.size();
    }

    public int getImmediateQueueSize() {
        return immediateRetryQueue.size();
    }

    public int getInFlightCount() {
        return inFlightRecords.size();
    }

    public DeadLetterHandler getDeadLetterHandler() {
        return deadLetterHandler;
    }

    public ErrorClassifier getErrorClassifier() {
        return errorClassifier;
    }

    public RecordIdGenerator getIdGenerator() {
        return idGenerator;
    }

    public TimestreamRetryConfig getConfig() {
        return config;
    }

    public List<RetryableRecord> getAllRetryRecordsForCheckpoint() {
        List<RetryableRecord> result = new ArrayList<>();
        for (DelayedRetryEntry entry : delayedRetryQueue) {
            RetryableRecord r = entry.getRetryableRecord();
            r.setCheckpointed(true);
            result.add(r);
        }
        immediateRetryLock.lock();
        try {
            for (RetryableRecord r : immediateRetryQueue) {
                r.setCheckpointed(true);
                result.add(r);
            }
        } finally {
            immediateRetryLock.unlock();
        }
        for (RetryableRecord r : inFlightRecords.values()) {
            r.setCheckpointed(true);
            result.add(r);
        }
        return result;
    }

    public void restoreRetryRecordsFromCheckpoint(List<RetryableRecord> records) {
        if (records == null || records.isEmpty()) {
            return;
        }
        int restored = 0;
        int expired = 0;
        for (RetryableRecord record : records) {
            if (record.isExpired(config.getMaxReplayWindowMs())) {
                sendToDlq(record, "Expired during checkpoint restore",
                        DeadLetterHandler.ErrorSource.MAX_REPLAY_WINDOW_EXCEEDED);
                expired++;
                continue;
            }
            if (record.getRetryCount() > config.getMaxRetryAttempts()) {
                sendToDlq(record, "Max retries exceeded during checkpoint restore",
                        DeadLetterHandler.ErrorSource.MAX_RETRIES_EXCEEDED);
                expired++;
                continue;
            }
            record.setCheckpointed(false);
            long now = System.currentTimeMillis();
            if (record.getNextRetryAt() <= now) {
                immediateRetryLock.lock();
                try {
                    immediateRetryQueue.add(record);
                } finally {
                    immediateRetryLock.unlock();
                }
            } else {
                delayedRetryQueue.offer(new DelayedRetryEntry(record));
            }
            restored++;
        }
        logger.info("Checkpoint restore: restored={}, expired/DLQ={}", restored, expired);
    }

    private void flushRemainingRecords() {
        int flushed = 0;
        for (DelayedRetryEntry entry : delayedRetryQueue) {
            RetryableRecord record = entry.getRetryableRecord();
            sendToDlq(record, "Manager shutdown", DeadLetterHandler.ErrorSource.MAX_RETRIES_EXCEEDED);
            flushed++;
        }
        delayedRetryQueue.clear();

        immediateRetryLock.lock();
        try {
            for (RetryableRecord record : immediateRetryQueue) {
                sendToDlq(record, "Manager shutdown", DeadLetterHandler.ErrorSource.MAX_RETRIES_EXCEEDED);
                flushed++;
            }
            immediateRetryQueue.clear();
        } finally {
            immediateRetryLock.unlock();
        }

        for (RetryableRecord record : inFlightRecords.values()) {
            sendToDlq(record, "Manager shutdown", DeadLetterHandler.ErrorSource.MAX_RETRIES_EXCEEDED);
            flushed++;
        }
        inFlightRecords.clear();

        if (flushed > 0) {
            logger.warn("Flushed {} records to DLQ during shutdown", flushed);
        }
    }

    private static class DelayedRetryEntry implements Delayed {
        private final RetryableRecord record;

        DelayedRetryEntry(RetryableRecord record) {
            this.record = record;
        }

        RetryableRecord getRetryableRecord() {
            return record;
        }

        @Override
        public long getDelay(TimeUnit unit) {
            long delay = record.getNextRetryAt() - System.currentTimeMillis();
            return unit.convert(delay, TimeUnit.MILLISECONDS);
        }

        @Override
        public int compareTo(Delayed other) {
            if (this == other) return 0;
            long diff = getDelay(TimeUnit.MILLISECONDS) - other.getDelay(TimeUnit.MILLISECONDS);
            return (diff == 0) ? 0 : ((diff < 0) ? -1 : 1);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (!(o instanceof DelayedRetryEntry)) return false;
            DelayedRetryEntry that = (DelayedRetryEntry) o;
            return record.getRecordId().equals(that.record.getRecordId());
        }

        @Override
        public int hashCode() {
            return record.getRecordId().hashCode();
        }
    }
}
