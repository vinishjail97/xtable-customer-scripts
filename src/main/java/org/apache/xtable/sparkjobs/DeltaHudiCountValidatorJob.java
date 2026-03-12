package org.apache.xtable.sparkjobs;

import com.beust.jcommander.JCommander;
import com.beust.jcommander.Parameter;
import java.io.InputStream;
import java.io.Serializable;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.stream.Collectors;
import org.apache.spark.sql.delta.DeltaLog;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class DeltaHudiCountValidatorJob {

    private static final Logger LOG = LoggerFactory.getLogger(DeltaHudiCountValidatorJob.class);

    public static void main(String[] args) throws Exception {
        Config config = new Config();
        JCommander.newBuilder().addObject(config).build().parse(args);

        SparkSession spark = SparkSession.builder()
                .appName("delta-hudi-count-validator")
                .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                .config("spark.sql.catalog.spark_catalog",
                        "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                .getOrCreate();

        int exitCode = 0;
        try {
            List<String> basePaths = readBasePaths(spark, config.inputPropertiesPath);
            LOG.info("Loaded {} base paths from {}", basePaths.size(), config.inputPropertiesPath);

            for (String basePath : basePaths) {
                validateTable(spark, basePath);
            }
        } catch (Exception e) {
            LOG.error("Count validator job failed", e);
            exitCode = 1;
        } finally {
            spark.stop();
            System.exit(exitCode);
        }
    }

    private static List<String> readBasePaths(SparkSession spark, String inputPropertiesPath)
            throws Exception {
        Configuration hadoopConf = spark.sparkContext().hadoopConfiguration();
        FileSystem fs = FileSystem.get(new URI(inputPropertiesPath), hadoopConf);
        Properties props = new Properties();
        try (InputStream is = fs.open(new Path(inputPropertiesPath))) {
            props.load(is);
        }
        return new ArrayList<>(props.stringPropertyNames()
                .stream()
                .map(props::getProperty)
                .collect(Collectors.toList()));
    }

    private static void validateTable(SparkSession spark, String basePath) {
        try {
            DeltaLog deltaLog = DeltaLog.forTable(spark, basePath);
            scala.collection.immutable.Map<String, String> deltaConfig =
                    deltaLog.snapshot().metadata().configuration();

            scala.Option<String> xtableJsonOption = deltaConfig.get("XTABLE_METADATA");
            if (xtableJsonOption.isEmpty()) {
                LOG.error("No XTABLE_METADATA in Delta config for basePath={}", basePath);
                return;
            }
            String xtableJson = xtableJsonOption.get();

            TableSyncMetadata metadata = TableSyncMetadata.fromJson(xtableJson);
            String sourceIdentifier = metadata.getSourceIdentifier();

            if (sourceIdentifier == null || sourceIdentifier.isEmpty()) {
                LOG.error("sourceIdentifier is missing in XTABLE_METADATA for basePath={}", basePath);
                return;
            }

            long deltaCount = spark.read().format("delta").load(basePath).count();
            long hudiCount = spark.read()
                    .format("hudi")
                    .option("as.of.instant", sourceIdentifier)
                    .load(basePath)
                    .count();

            if (deltaCount == hudiCount) {
                LOG.info("Count validation PASSED: basePath={}, sourceIdentifier={}, count={}",
                        basePath, sourceIdentifier, deltaCount);
            } else {
                LOG.error("Count validation FAILED: basePath={}, sourceIdentifier={}, "
                                + "deltaCount={}, hudiCount={}",
                        basePath, sourceIdentifier, deltaCount, hudiCount);
            }
        } catch (Exception e) {
            LOG.error("Error validating basePath={}", basePath, e);
        }
    }

    public static class Config implements Serializable {
        @Parameter(
                names = {"--inputPropertiesPath"},
                description = "S3 path to .properties file containing key=s3://basePath pairs.")
        public String inputPropertiesPath = "";

        @Parameter(names = {"--help", "-h"}, help = true)
        public Boolean help = false;
    }
}
