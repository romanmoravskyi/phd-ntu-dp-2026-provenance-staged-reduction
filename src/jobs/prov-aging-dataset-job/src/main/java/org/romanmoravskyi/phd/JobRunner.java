package org.romanmoravskyi.phd;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.environment.LocalStreamEnvironment;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.romanmoravskyi.phd.common.helpers.EnvironmentHelper;
import org.romanmoravskyi.phd.usecases.storageprovenance.job.StorageProvenanceSensorReadingAnomalyDetectionJob;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

/**
 * Entry point. Runs the only job of this project, {@code storage-provenance}: it reads synthetic
 * smart-meter readings, detects anomalies and stores the provenance of every alert in OpenSearch.
 * The result is the dataset that the staged-reduction experiment works on. Any other
 * {@code job.type} is refused with an error.
 */
public class JobRunner {
    private static final Logger logger = LoggerFactory.getLogger(JobRunner.class);

    private static final DateTimeFormatter RUN_ID_FMT =
            DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment executionEnvironment = StreamExecutionEnvironment.getExecutionEnvironment();
        final ParameterTool parameters = EnvironmentHelper.loadConfig(executionEnvironment, args);

        EnvironmentHelper.configureCheckpointing(executionEnvironment);

        if (executionEnvironment instanceof LocalStreamEnvironment) {
            executionEnvironment.setParallelism(8);
        }

        final String runId = parameters.get("run.id", RUN_ID_FMT.format(Instant.now()));

        final String jobType = parameters.getRequired("job.type");
        final String jobName = String.format("URD-%s-%s", jobType, runId);

        final Job job = getJob(jobType, jobName);

        job.run(executionEnvironment, parameters);
    }

    private static Job getJob(String jobType, String jobName) {
        logger.info("Job type: {}, job name: {}", jobType, jobName);

        return switch (jobType) {
            case "storage-provenance" -> new StorageProvenanceSensorReadingAnomalyDetectionJob(jobName);
            default -> throw new IllegalArgumentException(
                    "Unknown job type: " + jobType + " (expected: storage-provenance)");
        };
    }
}
