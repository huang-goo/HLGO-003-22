/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.timestream.retry;

public enum RetryAction {
    IMMEDIATE_RETRY,
    DELAYED_RETRY,
    PERMANENT_DISCARD
}
