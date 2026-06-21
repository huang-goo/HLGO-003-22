/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.timestream.retry;

import com.amazonaws.services.timestreamwrite.model.RejectedRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.Arrays;
import java.util.List;
import java.util.regex.Pattern;

public class ErrorClassifier implements Serializable {

    private static final long serialVersionUID = 1L;
    private static final Logger logger = LoggerFactory.getLogger(ErrorClassifier.class);

    private static final List<String> PERMANENT_ERROR_KEYWORDS = Arrays.asList(
            "malformed",
            "invalid",
            "not found",
            "not exist",
            "does not exist",
            "access denied",
            "unauthorized",
            "forbidden",
            "no such",
            "cannot be null",
            "cannot be empty",
            "out of range",
            "exceeds the maximum",
            "measure value type mismatch",
            "dimension",
            "missing required",
            "schema validation"
    );

    private static final List<String> IMMEDIATE_RETRY_KEYWORDS = Arrays.asList(
            "connection reset",
            "connection refused",
            "broken pipe",
            "socket timeout",
            "no route to host",
            "unknown host",
            "ssl handshake",
            "temporary failure",
            "leaseexpired",
            "request timeout"
    );

    private static final List<String> DELAYED_RETRY_KEYWORDS = Arrays.asList(
            "throttl",
            "rate limit",
            "too many requests",
            "service unavailable",
            "internal server error",
            "bad gateway",
            "gateway timeout",
            "slow down",
            "capacity",
            "quota",
            "limit exceeded",
            "provisioned",
            "try again",
            "busy"
    );

    private static final Pattern REJECTED_RECORD_MALFORMED_PATTERN =
            Pattern.compile("(?i)(malformed|invalid|null|empty|missing|schema|type mismatch|exceeds|dimension)");

    private static final Pattern HTTP_STATUS_DELAYED_PATTERN =
            Pattern.compile("(status|http|status code|StatusCode).*(429|500|502|503|504)", Pattern.CASE_INSENSITIVE);

    private static final Pattern HTTP_STATUS_PERMANENT_PATTERN =
            Pattern.compile("(status|http|status code|StatusCode).*(400|401|403|404)", Pattern.CASE_INSENSITIVE);

    public RetryAction classifyException(Exception exception) {
        if (exception == null) {
            return RetryAction.IMMEDIATE_RETRY;
        }

        String errorMessage = (exception.getMessage() == null ? "" : exception.getMessage()).toLowerCase();
        String className = exception.getClass().getSimpleName().toLowerCase();

        String fullError = errorMessage + " " + className;

        if (HTTP_STATUS_PERMANENT_PATTERN.matcher(fullError).find()) {
            logger.debug("Classified as PERMANENT_DISCARD due to HTTP status: {}", errorMessage);
            return RetryAction.PERMANENT_DISCARD;
        }

        if (HTTP_STATUS_DELAYED_PATTERN.matcher(fullError).find()) {
            logger.debug("Classified as DELAYED_RETRY due to HTTP status: {}", errorMessage);
            return RetryAction.DELAYED_RETRY;
        }

        for (String keyword : PERMANENT_ERROR_KEYWORDS) {
            if (fullError.contains(keyword)) {
                logger.debug("Classified as PERMANENT_DISCARD due to keyword '{}': {}", keyword, errorMessage);
                return RetryAction.PERMANENT_DISCARD;
            }
        }

        for (String keyword : IMMEDIATE_RETRY_KEYWORDS) {
            if (fullError.contains(keyword)) {
                logger.debug("Classified as IMMEDIATE_RETRY due to keyword '{}': {}", keyword, errorMessage);
                return RetryAction.IMMEDIATE_RETRY;
            }
        }

        for (String keyword : DELAYED_RETRY_KEYWORDS) {
            if (fullError.contains(keyword)) {
                logger.debug("Classified as DELAYED_RETRY due to keyword '{}': {}", keyword, errorMessage);
                return RetryAction.DELAYED_RETRY;
            }
        }

        logger.debug("Default classification as DELAYED_RETRY for unknown error: {}", errorMessage);
        return RetryAction.DELAYED_RETRY;
    }

    public RetryAction classifyRejectedRecord(RejectedRecord rejectedRecord) {
        if (rejectedRecord == null) {
            return RetryAction.IMMEDIATE_RETRY;
        }

        String reason = (rejectedRecord.getReason() == null ? "" : rejectedRecord.getReason()).toLowerCase();

        if (REJECTED_RECORD_MALFORMED_PATTERN.matcher(reason).find()) {
            logger.debug("Rejected record classified as PERMANENT_DISCARD: {}", reason);
            return RetryAction.PERMANENT_DISCARD;
        }

        if (reason.contains("throttl") || reason.contains("rate") || reason.contains("limit") || reason.contains("slow")) {
            logger.debug("Rejected record classified as DELAYED_RETRY: {}", reason);
            return RetryAction.DELAYED_RETRY;
        }

        if (reason.contains("timeout") || reason.contains("service") || reason.contains("unavailable")) {
            logger.debug("Rejected record classified as DELAYED_RETRY: {}", reason);
            return RetryAction.DELAYED_RETRY;
        }

        if (reason.contains("internal") || reason.contains("server")) {
            logger.debug("Rejected record classified as DELAYED_RETRY: {}", reason);
            return RetryAction.DELAYED_RETRY;
        }

        logger.debug("Rejected record default classification as PERMANENT_DISCARD: {}", reason);
        return RetryAction.PERMANENT_DISCARD;
    }
}
