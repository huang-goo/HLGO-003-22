/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.timestream;

import com.amazonaws.ClientConfiguration;
import com.amazonaws.services.timestream.retry.AsyncRetryManager;
import com.amazonaws.services.timestream.retry.DeadLetterHandler;
import com.amazonaws.services.timestream.retry.ErrorClassifier;
import com.amazonaws.services.timestream.retry.RecordIdGenerator;
import com.amazonaws.services.timestream.retry.RetryAction;
import com.amazonaws.services.timestream.retry.RetryableRecord;
import com.amazonaws.services.timestream.retry.TimestreamRetryConfig;
import com.amazonaws.services.timestream.retry.TimestreamSinkState;
import com.amazonaws.services.timestreamwrite.AmazonTimestreamWrite;
import com.amazonaws.services.timestreamwrite.AmazonTimestreamWriteClientBuilder;
import com.amazonaws.services.timestreamwrite.model.*;
import com.amazonaws.services.timestreamwrite.model.Record;

import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.stream.Collectors;

/**
 * Sink function for Flink to ingest data to Timestream with smart retry capability.
 * Features:
 * - Error classification: immediate retry, delayed retry (exponential backoff), permanent discard to DLQ
 * - Async retry queue: does not block main processing pipeline throughput
 * - Checkpoint coordination: deduplication and state persistence across restarts
 * - Configurable: max retry attempts, max replay window, backoff parameters
 */
public class TimestreamSink extends RichSinkFunction<List<TimestreamPoint>> implements CheckpointedFunction {

	private static final long serialVersionUID = -2385268979569454729L;
	private static final long RECORDS_FLUSH_INTERVAL_MILLISECONDS = 60L * 1000L;

	private final Logger logger = LoggerFactory.getLogger(getClass());

	private final String region;
	private final String db;
	private final String table;
	private final Integer batchSize;
	private final TimestreamRetryConfig retryConfig;

	private final BlockingQueue<Record> bufferedRecords;
	private transient ListState<TimestreamSinkState> checkPointedState;
	private transient AmazonTimestreamWrite writeClient;
	private long emptyListTimestamp;

	private transient AsyncRetryManager retryManager;
	private transient ErrorClassifier errorClassifier;
	private transient RecordIdGenerator idGenerator;

	public TimestreamSink(String region, String databaseName, String tableName, int batchSize) {
		this(region, databaseName, tableName, batchSize, TimestreamRetryConfig.defaultConfig());
	}

	public TimestreamSink(String region, String databaseName, String tableName, int batchSize,
	                      TimestreamRetryConfig retryConfig) {
		this.region = region;
		this.db = databaseName;
		this.table = tableName;
		this.batchSize = batchSize;
		this.retryConfig = retryConfig;
		this.bufferedRecords = new LinkedBlockingQueue<>();
		this.emptyListTimestamp = System.currentTimeMillis();
	}

	@Override
	public void open(Configuration parameters) throws Exception {
		super.open(parameters);

		final ClientConfiguration clientConfiguration = new ClientConfiguration().withMaxConnections(5000)
				.withRequestTimeout(20 * 1000).withMaxErrorRetry(10);

		this.writeClient = AmazonTimestreamWriteClientBuilder.standard().withRegion(this.region)
				.withClientConfiguration(clientConfiguration).build();

		this.retryManager = new AsyncRetryManager(retryConfig);
		this.retryManager.initialize(writeClient, db, table, batchSize);
		this.retryManager.start();

		this.errorClassifier = new ErrorClassifier();
		this.idGenerator = new RecordIdGenerator();

		if (pendingRetryRecordsForRestore != null && !pendingRetryRecordsForRestore.isEmpty()) {
			logger.info("Restoring {} retry records to async retry manager during open()",
					pendingRetryRecordsForRestore.size());
			retryManager.restoreRetryRecordsFromCheckpoint(pendingRetryRecordsForRestore);
			pendingRetryRecordsForRestore = null;
		}

		if (pendingDlqEntriesForRestore != null && !pendingDlqEntriesForRestore.isEmpty()) {
			logger.info("Restoring {} DLQ entries during open()",
					pendingDlqEntriesForRestore.size());
			retryManager.getDeadLetterHandler().restoreEntries(pendingDlqEntriesForRestore);
			pendingDlqEntriesForRestore = null;
		}

		logger.info("TimestreamSink opened. region={}, db={}, table={}, batchSize={}, retryConfig={}",
				region, db, table, batchSize, retryConfig);
	}

	@Override
	public void invoke(List<TimestreamPoint> points, @SuppressWarnings("rawtypes") Context context) {
		bufferedRecords.addAll(createRecordList(points));

		if (shouldPublish()) {
			while (!bufferedRecords.isEmpty()) {
				List<Record> recordsToSend = new ArrayList<>(batchSize);
				bufferedRecords.drainTo(recordsToSend, batchSize);
				writeBatch(recordsToSend);
			}
		}
	}

	private List<Record> createRecordList(List<TimestreamPoint> pointsCollection) {
		return pointsCollection.stream().map
				(
						point -> new Record()
								.withDimensions
										(
												point.getDimensions().entrySet().stream().map
														(
																entry -> new Dimension()
																		.withValue(entry.getValue())
																		.withName(entry.getKey())
														)
														.collect(Collectors.toList())
										)
								.withMeasureValue(point.getMeasureValue()).withTimeUnit(point.getTimeUnit())
								.withMeasureName(point.getMeasureName())
								.withMeasureValueType(point.getMeasureValueType())
								.withTime(String.valueOf(point.getTime()))
				)
				.collect(Collectors.toList());
	}

	private void writeBatch(List<Record> recordsToSend) {
		WriteRecordsRequest writeRecordsRequest = new WriteRecordsRequest().withDatabaseName(this.db)
				.withTableName(this.table).withRecords(recordsToSend);

		try {
			WriteRecordsResult writeRecordsResult = this.writeClient.writeRecords(writeRecordsRequest);
			logger.debug("writeRecords Status: " + writeRecordsResult.getSdkHttpMetadata().getHttpStatusCode());
			emptyListTimestamp = System.currentTimeMillis();

		} catch (RejectedRecordsException e) {
			handleRejectedRecords(recordsToSend, e);
		} catch (Exception e) {
			handleWriteException(recordsToSend, e);
		}
	}

	private void handleRejectedRecords(List<Record> originalBatch, RejectedRecordsException e) {
		List<RejectedRecord> rejectedRecords = e.getRejectedRecords();
		logger.warn("Rejected Records -> {}. Handling with smart retry strategy.", rejectedRecords.size());

		boolean[] successfullyWritten = new boolean[originalBatch.size()];

		for (RejectedRecord rejected : rejectedRecords) {
			int index = rejected.getRecordIndex();
			if (index < 0 || index >= originalBatch.size()) {
				logger.warn("Invalid rejected record index: {}, batch size: {}", index, originalBatch.size());
				continue;
			}
			successfullyWritten[index] = true;

			Record rejectedRecord = originalBatch.get(index);
			RetryableRecord retryable = retryManager.createRetryableRecord(rejectedRecord);

			logger.warn("Processing rejected record. RecordId={}, reason={}, index={}",
					retryable.getRecordId(), rejected.getReason(), index);

			RetryAction action = errorClassifier.classifyRejectedRecord(rejected);

			retryManager.handleFailedRecord(retryable, action, rejected.getReason(),
					DeadLetterHandler.ErrorSource.REJECTED_RECORD);
		}

		int successCount = 0;
		for (boolean written : successfullyWritten) {
			if (!written) {
				successCount++;
			}
		}
		if (successCount > 0) {
			emptyListTimestamp = System.currentTimeMillis();
			logger.debug("{} records in batch written successfully", successCount);
		}
	}

	private void handleWriteException(List<Record> originalBatch, Exception e) {
		logger.error("Write error for batch of size {}: {}", originalBatch.size(), e.getMessage());

		RetryAction action = errorClassifier.classifyException(e);
		logger.info("Exception classified as: {}, batch size: {}", action, originalBatch.size());

		switch (action) {
			case IMMEDIATE_RETRY:
			case DELAYED_RETRY:
				List<RetryableRecord> retryableBatch = new ArrayList<>(originalBatch.size());
				for (Record record : originalBatch) {
					retryableBatch.add(retryManager.createRetryableRecord(record));
				}
				retryManager.handleFailedRecordsImmediate(retryableBatch);
				break;

			case PERMANENT_DISCARD:
			default:
				for (Record record : originalBatch) {
					RetryableRecord retryable = retryManager.createRetryableRecord(record);
					retryManager.handleFailedRecord(retryable, RetryAction.PERMANENT_DISCARD,
							e.getMessage(), DeadLetterHandler.ErrorSource.EXCEPTION);
				}
				break;
		}
	}

	private boolean shouldPublish() {
		if (bufferedRecords.size() >= batchSize) {
			logger.debug("Batch of size " + bufferedRecords.size() + " should get published");
			return true;
		} else if (System.currentTimeMillis() - emptyListTimestamp >= RECORDS_FLUSH_INTERVAL_MILLISECONDS) {
			logger.debug("Records after flush interval should get published");
			return true;
		}
		return false;
	}

	@Override
	public void close() throws Exception {
		logger.info("Closing TimestreamSink. Flushing remaining buffered records...");

		while (!bufferedRecords.isEmpty()) {
			List<Record> recordsToSend = new ArrayList<>(batchSize);
			bufferedRecords.drainTo(recordsToSend, batchSize);
			writeBatch(recordsToSend);
		}

		if (retryManager != null) {
			retryManager.stop();
		}

		if (writeClient != null) {
			writeClient.shutdown();
		}

		super.close();
		logger.info("TimestreamSink closed.");
	}

	@Override
	public void snapshotState(FunctionSnapshotContext functionSnapshotContext) throws Exception {
		long checkpointId = functionSnapshotContext.getCheckpointId();
		logger.debug("Snapshotting state for checkpointId={}", checkpointId);

		TimestreamSinkState state = new TimestreamSinkState(checkpointId);

		List<RetryableRecord> bufferedRetryable = new ArrayList<>(bufferedRecords.size());
		for (Record record : bufferedRecords) {
			String id = idGenerator.generateDeterministicId(record);
			RetryableRecord rr = new RetryableRecord(record, id);
			rr.setCheckpointed(true);
			bufferedRetryable.add(rr);
		}
		state.addAllRetryRecords(bufferedRetryable);

		if (retryManager != null) {
			state.addAllRetryRecords(retryManager.getAllRetryRecordsForCheckpoint());
			state.addAllDeadLetterEntries(retryManager.getDeadLetterHandler().getSnapshot());
		}

		checkPointedState.clear();
		checkPointedState.add(state);

		logger.info("Snapshot complete. checkpointId={}, bufferedRecords={}, retryRecords={}, dlqEntries={}",
				checkpointId,
				bufferedRetryable.size(),
				state.getTotalRetryRecords() - bufferedRetryable.size(),
				state.getTotalDeadLetterEntries());
	}

	@Override
	public void initializeState(FunctionInitializationContext functionInitializationContext) throws Exception {
		ListStateDescriptor<TimestreamSinkState> descriptor =
				new ListStateDescriptor<>("timestreamSinkState", TimestreamSinkState.class);

		checkPointedState = functionInitializationContext.getOperatorStateStore().getListState(descriptor);

		if (functionInitializationContext.isRestored()) {
			logger.info("Restoring from checkpoint...");

			TimestreamSinkState latestState = null;
			for (TimestreamSinkState state : checkPointedState.get()) {
				if (latestState == null || state.getCheckpointId() > latestState.getCheckpointId()) {
					latestState = state;
				}
			}

			if (latestState != null) {
				logger.info("Found latest state. checkpointId={}, retryRecords={}, dlqEntries={}",
						latestState.getCheckpointId(),
						latestState.getTotalRetryRecords(),
						latestState.getTotalDeadLetterEntries());

				List<RetryableRecord> recordsToBuffer = new ArrayList<>();
				List<RetryableRecord> recordsToRetry = new ArrayList<>();

				for (RetryableRecord rr : latestState.getRetryRecords()) {
					if (rr.getRetryCount() == 0) {
						recordsToBuffer.add(rr);
					} else {
						recordsToRetry.add(rr);
					}
				}

				for (RetryableRecord rr : recordsToBuffer) {
					bufferedRecords.add(rr.getRecord());
				}

				logger.info("Restored {} records to buffer, {} records to retry manager",
						recordsToBuffer.size(), recordsToRetry.size());

				this.pendingRetryRecordsForRestore = recordsToRetry;
				this.pendingDlqEntriesForRestore = latestState.getDeadLetterEntries();

			} else {
				logger.warn("No state found during restore despite being marked as restored.");
			}
		}
	}

	private transient List<RetryableRecord> pendingRetryRecordsForRestore;
	private transient List<DeadLetterHandler.DeadLetterEntry> pendingDlqEntriesForRestore;

	public AsyncRetryManager getRetryManager() {
		return retryManager;
	}

	public TimestreamRetryConfig getRetryConfig() {
		return retryConfig;
	}
}
