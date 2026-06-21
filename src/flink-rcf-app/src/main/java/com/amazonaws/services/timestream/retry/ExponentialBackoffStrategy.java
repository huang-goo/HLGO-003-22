/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.timestream.retry;

import java.io.Serializable;
import java.util.concurrent.ThreadLocalRandom;

public class ExponentialBackoffStrategy implements Serializable {

    private static final long serialVersionUID = 1L;

    private final long initialBackoffMs;
    private final double multiplier;
    private final long maxBackoffMs;
    private final double jitterFactor;

    public ExponentialBackoffStrategy(TimestreamRetryConfig config) {
        this.initialBackoffMs = config.getInitialBackoffMs();
        this.multiplier = config.getBackoffMultiplier();
        this.maxBackoffMs = config.getMaxBackoffMs();
        this.jitterFactor = 0.5;
    }

    public ExponentialBackoffStrategy(long initialBackoffMs, double multiplier, long maxBackoffMs) {
        this.initialBackoffMs = initialBackoffMs;
        this.multiplier = multiplier;
        this.maxBackoffMs = maxBackoffMs;
        this.jitterFactor = 0.5;
    }

    public long calculateBackoffMs(int retryAttempt) {
        if (retryAttempt <= 0) {
            return 0L;
        }

        long baseBackoff = initialBackoffMs;
        for (int i = 1; i < retryAttempt; i++) {
            baseBackoff = (long) (baseBackoff * multiplier);
            if (baseBackoff >= maxBackoffMs) {
                baseBackoff = maxBackoffMs;
                break;
            }
        }

        long cappedBackoff = Math.min(baseBackoff, maxBackoffMs);
        return applyJitter(cappedBackoff);
    }

    private long applyJitter(long backoffMs) {
        if (backoffMs <= 0) {
            return 0L;
        }
        long jitterRange = (long) (backoffMs * jitterFactor);
        if (jitterRange <= 0) {
            return backoffMs;
        }
        long jitter = ThreadLocalRandom.current().nextLong(jitterRange);
        return backoffMs - (jitterRange / 2) + jitter;
    }

    public long getInitialBackoffMs() {
        return initialBackoffMs;
    }

    public double getMultiplier() {
        return multiplier;
    }

    public long getMaxBackoffMs() {
        return maxBackoffMs;
    }
}
