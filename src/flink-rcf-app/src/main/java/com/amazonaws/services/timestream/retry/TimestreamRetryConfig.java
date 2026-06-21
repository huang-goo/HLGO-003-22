/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.timestream.retry;

import java.io.Serializable;

public class TimestreamRetryConfig implements Serializable {

    private static final long serialVersionUID = 1L;

    private static final int DEFAULT_MAX_RETRY_ATTEMPTS = 10;
    private static final long DEFAULT_INITIAL_BACKOFF_MS = 1000L;
    private static final double DEFAULT_BACKOFF_MULTIPLIER = 2.0;
    private static final long DEFAULT_MAX_BACKOFF_MS = 60000L;
    private static final long DEFAULT_MAX_REPLAY_WINDOW_MS = 3600000L;
    private static final int DEFAULT_RETRY_QUEUE_CAPACITY = 100000;
    private static final int DEFAULT_RETRY_THREAD_POOL_SIZE = 2;
    private static final long DEFAULT_RETRY_POLL_INTERVAL_MS = 500L;

    private final int maxRetryAttempts;
    private final long initialBackoffMs;
    private final double backoffMultiplier;
    private final long maxBackoffMs;
    private final long maxReplayWindowMs;
    private final int retryQueueCapacity;
    private final int retryThreadPoolSize;
    private final long retryPollIntervalMs;
    private final boolean deadLetterQueueEnabled;

    private TimestreamRetryConfig(Builder builder) {
        this.maxRetryAttempts = builder.maxRetryAttempts;
        this.initialBackoffMs = builder.initialBackoffMs;
        this.backoffMultiplier = builder.backoffMultiplier;
        this.maxBackoffMs = builder.maxBackoffMs;
        this.maxReplayWindowMs = builder.maxReplayWindowMs;
        this.retryQueueCapacity = builder.retryQueueCapacity;
        this.retryThreadPoolSize = builder.retryThreadPoolSize;
        this.retryPollIntervalMs = builder.retryPollIntervalMs;
        this.deadLetterQueueEnabled = builder.deadLetterQueueEnabled;
    }

    public static Builder builder() {
        return new Builder();
    }

    public static TimestreamRetryConfig defaultConfig() {
        return builder().build();
    }

    public int getMaxRetryAttempts() {
        return maxRetryAttempts;
    }

    public long getInitialBackoffMs() {
        return initialBackoffMs;
    }

    public double getBackoffMultiplier() {
        return backoffMultiplier;
    }

    public long getMaxBackoffMs() {
        return maxBackoffMs;
    }

    public long getMaxReplayWindowMs() {
        return maxReplayWindowMs;
    }

    public int getRetryQueueCapacity() {
        return retryQueueCapacity;
    }

    public int getRetryThreadPoolSize() {
        return retryThreadPoolSize;
    }

    public long getRetryPollIntervalMs() {
        return retryPollIntervalMs;
    }

    public boolean isDeadLetterQueueEnabled() {
        return deadLetterQueueEnabled;
    }

    public static class Builder {
        private int maxRetryAttempts = DEFAULT_MAX_RETRY_ATTEMPTS;
        private long initialBackoffMs = DEFAULT_INITIAL_BACKOFF_MS;
        private double backoffMultiplier = DEFAULT_BACKOFF_MULTIPLIER;
        private long maxBackoffMs = DEFAULT_MAX_BACKOFF_MS;
        private long maxReplayWindowMs = DEFAULT_MAX_REPLAY_WINDOW_MS;
        private int retryQueueCapacity = DEFAULT_RETRY_QUEUE_CAPACITY;
        private int retryThreadPoolSize = DEFAULT_RETRY_THREAD_POOL_SIZE;
        private long retryPollIntervalMs = DEFAULT_RETRY_POLL_INTERVAL_MS;
        private boolean deadLetterQueueEnabled = true;

        public Builder maxRetryAttempts(int maxRetryAttempts) {
            this.maxRetryAttempts = maxRetryAttempts;
            return this;
        }

        public Builder initialBackoffMs(long initialBackoffMs) {
            this.initialBackoffMs = initialBackoffMs;
            return this;
        }

        public Builder backoffMultiplier(double backoffMultiplier) {
            this.backoffMultiplier = backoffMultiplier;
            return this;
        }

        public Builder maxBackoffMs(long maxBackoffMs) {
            this.maxBackoffMs = maxBackoffMs;
            return this;
        }

        public Builder maxReplayWindowMs(long maxReplayWindowMs) {
            this.maxReplayWindowMs = maxReplayWindowMs;
            return this;
        }

        public Builder retryQueueCapacity(int retryQueueCapacity) {
            this.retryQueueCapacity = retryQueueCapacity;
            return this;
        }

        public Builder retryThreadPoolSize(int retryThreadPoolSize) {
            this.retryThreadPoolSize = retryThreadPoolSize;
            return this;
        }

        public Builder retryPollIntervalMs(long retryPollIntervalMs) {
            this.retryPollIntervalMs = retryPollIntervalMs;
            return this;
        }

        public Builder deadLetterQueueEnabled(boolean deadLetterQueueEnabled) {
            this.deadLetterQueueEnabled = deadLetterQueueEnabled;
            return this;
        }

        public TimestreamRetryConfig build() {
            return new TimestreamRetryConfig(this);
        }
    }
}
