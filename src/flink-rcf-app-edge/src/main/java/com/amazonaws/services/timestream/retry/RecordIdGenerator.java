/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.timestream.retry;

import com.amazonaws.services.timestreamwrite.model.Dimension;
import com.amazonaws.services.timestreamwrite.model.Record;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

public class RecordIdGenerator implements Serializable {

    private static final long serialVersionUID = 1L;

    private static final ThreadLocal<MessageDigest> DIGEST_THREAD_LOCAL =
            ThreadLocal.withInitial(() -> {
                try {
                    return MessageDigest.getInstance("SHA-256");
                } catch (NoSuchAlgorithmException e) {
                    throw new RuntimeException("SHA-256 algorithm not available", e);
                }
            });

    private final AtomicLong idCounter;
    private final String instancePrefix;

    public RecordIdGenerator() {
        this("ts-sink");
    }

    public RecordIdGenerator(String instancePrefix) {
        this.idCounter = new AtomicLong(0);
        this.instancePrefix = instancePrefix;
    }

    public String generateId(Record record) {
        StringBuilder sb = new StringBuilder();
        sb.append(record.getTime() != null ? record.getTime() : "");
        sb.append("|");
        sb.append(record.getMeasureName() != null ? record.getMeasureName() : "");
        sb.append("|");
        sb.append(record.getMeasureValue() != null ? record.getMeasureValue() : "");
        sb.append("|");
        sb.append(record.getMeasureValueType() != null ? record.getMeasureValueType() : "");
        sb.append("|");
        sb.append(record.getTimeUnit() != null ? record.getTimeUnit() : "");

        List<Dimension> dimensions = record.getDimensions();
        if (dimensions != null && !dimensions.isEmpty()) {
            dimensions.sort(Comparator.comparing(Dimension::getName));
            for (Dimension dim : dimensions) {
                sb.append("[")
                        .append(dim.getName() != null ? dim.getName() : "")
                        .append("=")
                        .append(dim.getValue() != null ? dim.getValue() : "")
                        .append("]");
            }
        }

        String contentHash = hashContent(sb.toString());
        long seq = idCounter.incrementAndGet();
        return instancePrefix + "-" + contentHash + "-" + seq;
    }

    public String generateDeterministicId(Record record) {
        StringBuilder sb = new StringBuilder();
        sb.append(record.getTime() != null ? record.getTime() : "");
        sb.append("|");
        sb.append(record.getMeasureName() != null ? record.getMeasureName() : "");
        sb.append("|");
        sb.append(record.getMeasureValue() != null ? record.getMeasureValue() : "");
        sb.append("|");
        sb.append(record.getMeasureValueType() != null ? record.getMeasureValueType() : "");
        sb.append("|");
        sb.append(record.getTimeUnit() != null ? record.getTimeUnit() : "");

        List<Dimension> dimensions = record.getDimensions();
        if (dimensions != null && !dimensions.isEmpty()) {
            dimensions.sort(Comparator.comparing(Dimension::getName));
            for (Dimension dim : dimensions) {
                sb.append("[")
                        .append(dim.getName() != null ? dim.getName() : "")
                        .append("=")
                        .append(dim.getValue() != null ? dim.getValue() : "")
                        .append("]");
            }
        }

        return hashContent(sb.toString());
    }

    private String hashContent(String content) {
        MessageDigest digest = DIGEST_THREAD_LOCAL.get();
        digest.reset();
        byte[] hashBytes = digest.digest(content.getBytes(StandardCharsets.UTF_8));
        return bytesToHex(hashBytes).substring(0, 16);
    }

    private static String bytesToHex(byte[] bytes) {
        char[] hexArray = "0123456789abcdef".toCharArray();
        char[] hexChars = new char[bytes.length * 2];
        for (int j = 0; j < bytes.length; j++) {
            int v = bytes[j] & 0xFF;
            hexChars[j * 2] = hexArray[v >>> 4];
            hexChars[j * 2 + 1] = hexArray[v & 0x0F];
        }
        return new String(hexChars);
    }

    public void resetCounter() {
        idCounter.set(0);
    }

    public long getNextSeq() {
        return idCounter.get() + 1;
    }
}
