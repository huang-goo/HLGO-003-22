/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.timestream.retry;

import com.amazonaws.services.timestreamwrite.model.Record;

import java.io.Serializable;

public class RetryableRecord implements Serializable {

    private static final long serialVersionUID = 1L;

    private final Record record;
    private final long createdAt;
    private final String recordId;
    private int retryCount;
    private long nextRetryAt;
    private RetryAction lastRetryAction;
    private String lastErrorMessage;
    private boolean checkpointed;

    public RetryableRecord(Record record, String recordId) {
        this.record = record;
        this.recordId = recordId;
        this.createdAt = System.currentTimeMillis();
        this.retryCount = 0;
        this.nextRetryAt = this.createdAt;
        this.checkpointed = false;
    }

    public Record getRecord() {
        return record;
    }

    public long getCreatedAt() {
        return createdAt;
    }

    public String getRecordId() {
        return recordId;
    }

    public int getRetryCount() {
        return retryCount;
    }

    public void incrementRetryCount() {
        this.retryCount++;
    }

    public long getNextRetryAt() {
        return nextRetryAt;
    }

    public void setNextRetryAt(long nextRetryAt) {
        this.nextRetryAt = nextRetryAt;
    }

    public RetryAction getLastRetryAction() {
        return lastRetryAction;
    }

    public void setLastRetryAction(RetryAction lastRetryAction) {
        this.lastRetryAction = lastRetryAction;
    }

    public String getLastErrorMessage() {
        return lastErrorMessage;
    }

    public void setLastErrorMessage(String lastErrorMessage) {
        this.lastErrorMessage = lastErrorMessage;
    }

    public boolean isCheckpointed() {
        return checkpointed;
    }

    public void setCheckpointed(boolean checkpointed) {
        this.checkpointed = checkpointed;
    }

    public boolean isExpired(long maxReplayWindowMs) {
        return (System.currentTimeMillis() - createdAt) > maxReplayWindowMs;
    }

    public boolean isReadyForRetry() {
        return System.currentTimeMillis() >= nextRetryAt;
    }

    public long getAgeMs() {
        return System.currentTimeMillis() - createdAt;
    }

    @Override
    public String toString() {
        return "RetryableRecord{" +
                "recordId='" + recordId + '\'' +
                ", retryCount=" + retryCount +
                ", ageMs=" + getAgeMs() +
                ", nextRetryAt=" + nextRetryAt +
                ", lastAction=" + lastRetryAction +
                ", lastError='" + lastErrorMessage + '\'' +
                '}';
    }
}
