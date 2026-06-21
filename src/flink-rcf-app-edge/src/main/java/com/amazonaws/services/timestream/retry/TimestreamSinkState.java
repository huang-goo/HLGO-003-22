/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.timestream.retry;

import com.amazonaws.services.timestream.retry.DeadLetterHandler.DeadLetterEntry;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

public class TimestreamSinkState implements Serializable {

    private static final long serialVersionUID = 1L;

    private List<RetryableRecord> retryRecords;
    private List<DeadLetterEntry> deadLetterEntries;
    private long checkpointTimestamp;
    private long checkpointId;

    public TimestreamSinkState() {
        this.retryRecords = new ArrayList<>();
        this.deadLetterEntries = new ArrayList<>();
        this.checkpointTimestamp = System.currentTimeMillis();
    }

    public TimestreamSinkState(long checkpointId) {
        this();
        this.checkpointId = checkpointId;
        this.checkpointTimestamp = System.currentTimeMillis();
    }

    public List<RetryableRecord> getRetryRecords() {
        return retryRecords;
    }

    public void setRetryRecords(List<RetryableRecord> retryRecords) {
        this.retryRecords = retryRecords;
    }

    public void addRetryRecord(RetryableRecord record) {
        this.retryRecords.add(record);
    }

    public void addAllRetryRecords(List<RetryableRecord> records) {
        this.retryRecords.addAll(records);
    }

    public List<DeadLetterEntry> getDeadLetterEntries() {
        return deadLetterEntries;
    }

    public void setDeadLetterEntries(List<DeadLetterEntry> deadLetterEntries) {
        this.deadLetterEntries = deadLetterEntries;
    }

    public void addDeadLetterEntry(DeadLetterEntry entry) {
        this.deadLetterEntries.add(entry);
    }

    public void addAllDeadLetterEntries(List<DeadLetterEntry> entries) {
        this.deadLetterEntries.addAll(entries);
    }

    public long getCheckpointTimestamp() {
        return checkpointTimestamp;
    }

    public void setCheckpointTimestamp(long checkpointTimestamp) {
        this.checkpointTimestamp = checkpointTimestamp;
    }

    public long getCheckpointId() {
        return checkpointId;
    }

    public void setCheckpointId(long checkpointId) {
        this.checkpointId = checkpointId;
    }

    public int getTotalRetryRecords() {
        return retryRecords.size();
    }

    public int getTotalDeadLetterEntries() {
        return deadLetterEntries.size();
    }

    @Override
    public String toString() {
        return "TimestreamSinkState{" +
                "checkpointId=" + checkpointId +
                ", retryRecords=" + retryRecords.size() +
                ", deadLetterEntries=" + deadLetterEntries.size() +
                ", checkpointTimestamp=" + checkpointTimestamp +
                '}';
    }
}
