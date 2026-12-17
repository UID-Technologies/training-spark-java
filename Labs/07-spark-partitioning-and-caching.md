# Lab 07 – Partitioning, Repartitioning, Coalesce and Caching

| | |
| --- | --- |
| Duration | 55 minutes |
| Level | Advanced |
| Domain | Retail banking transaction reporting |
| Prerequisite | Lab 00 infrastructure only; no other functional lab |
| Technologies | Java 17, Spark SQL / Dataset API, Maven, Docker Compose, Spark Web UI |
| Java class | `PartitionCacheLab.java` |

## **Description**

Regional validation reports run more than once against the same one million payments. Each run rebuilds a SHA-256 fingerprint and scans the payments again. The job also starts with eight partitions on a cluster that has four task slots. You will change the partition count, read the Spark plans, cache the reused rows, and show that every strategy still returns the same regional totals.

## **Learning outcomes**

- Distinguish a partition from a worker, core and task.
- Compare repartition, key-based repartition and coalesce.
- Inspect actual partition row counts and shuffle operators.
- Materialize a cache, compare repeated actions, and release persisted data.
- Separate cache build cost from repeated report cost.

## **Files this lab creates**

- `src/main/java/com/training/spark/PartitionCacheLab.java`
- Build output: `target/spark-java-training.jar` (existing Maven artifact, rebuilt).

## **Setup**

This lab uses the project and cluster from [Lab 00](00-setup-apache-spark-standalone-cluster.md). It does not use a class or a data file from any other lab. The one million rows are generated inside Spark.

1. Open a terminal in the project folder:

   ```
   cd $HOME\spark-java-training
   ```

2. Start the cluster if it is stopped:

   ```
   docker compose up -d
   ```

3. Confirm `spark-master`, `spark-worker-1`, `spark-worker-2`, and `spark-client` are running:

   ```
   docker compose ps
   ```

4. Open http://localhost:8080 and confirm two alive workers and four advertised cores.
5. Stop any application still using port 4040.

If the cluster does not exist, complete Lab 00 first. Keep the Spark 4.3.0 and Java 17 versions already set in that lab.

## **1. Business scenario**

The payments table is generated as ids 0 through 999,999. Amounts cycle through 1 to 1,000. There are four regions. A report groups by region and also sums the length of a SHA-256 fingerprint so Spark has to compute that column. You will compare an 8-partition source, a 16-partition shuffle, a key repartition, and a coalesce to 2 partitions, then cache the fingerprint dataset and run the same report again.

## **2. Solution architecture**


```text
Generated Range (1,000,000 transactions, 8 partitions)
  |-- repartition(16)       --> round-robin shuffle
  |-- repartition(16, key)  --> hash shuffle
  |-- coalesce(2)           --> narrow reduction
  +-- Derived fingerprint --> repeated report --> persist --> repeat --> unpersist
```

The driver builds query plans and submits actions. Executors process partitions. Spark Master allocates resources; it does not process transaction records.

## **Step 1 – Verify the Spark cluster**

From `spark-java-training`:

```
docker compose ps
```

```
docker compose exec spark-client /opt/spark/bin/spark-submit --version
```

The version line must report Spark 4.3.0. If a previous application is still listed at http://localhost:8080, wait until it finishes before you submit this lab.

## **Step 2 – Create the Java application**

From the project root:

```
New-Item -ItemType Directory -Force src/main/java/com/training/spark
```

Create `src/main/java/com/training/spark/PartitionCacheLab.java` in your IDE, paste the complete code below and save it. Do not replace the existing `pom.xml` or Compose file.

```java
package com.training.spark;

import org.apache.spark.sql.*;
import org.apache.spark.storage.StorageLevel;
import java.util.List;
import static org.apache.spark.sql.functions.*;

public class PartitionCacheLab {
    private static final java.io.BufferedReader INPUT =
        new java.io.BufferedReader(new java.io.InputStreamReader(System.in));
    private static void pause(String message) throws Exception {
        System.out.println(message + " — press Enter to continue.");
        INPUT.readLine();
    }

    private static void partitions(String name, Dataset<Row> df) {
        System.out.println("\n" + name + " partitions: "
                + df.javaRDD().getNumPartitions());
        df.select(spark_partition_id().alias("pid"))
          .groupBy("pid").count().orderBy("pid").show(50, false);
    }

    private static Dataset<Row> report(Dataset<Row> df) {
        return df.groupBy("region")
                .agg(count("*").alias("transactions"),
                     sum("amount").alias("total_amount"),
                     sum(length(col("fingerprint"))).alias("hash_chars"))
                .orderBy("region");
    }

    private static List<Row> timed(Dataset<Row> df, String label) {
        long start = System.nanoTime();
        List<Row> result = report(df).collectAsList();
        System.out.printf("%s: %.3f s%n", label,
                (System.nanoTime() - start) / 1e9);
        result.forEach(System.out::println);
        return result;
    }

    private static void validate(List<Row> rows) {
        long count = 0, amount = 0, hashChars = 0;
        for (Row row : rows) {
            count += row.getLong(1);
            amount += row.getLong(2);
            hashChars += row.getLong(3);
        }
        if (count != 1_000_000L || amount != 500_500_000L
                || hashChars != 64_000_000L || rows.size() != 4) {
            throw new IllegalStateException("Unexpected report totals");
        }
    }

    public static void main(String[] args) throws Exception {
        SparkSession spark = SparkSession.builder()
                .appName("Lab07-Partition-Cache").getOrCreate();
        spark.sparkContext().setLogLevel("WARN");
        spark.conf().set("spark.sql.adaptive.enabled", "false");
        Dataset<Row> cached = null;
        try {
            Dataset<Row> base = spark.range(0, 1_000_000, 1, 8)
                .selectExpr("id AS transaction_id",
                    "id % 1000 + 1 AS amount",
                    "id % 4 AS region",
                    "id % 1000 AS customer_id");

            partitions("Original", base);

            Dataset<Row> roundRobin = base.repartition(16);
            partitions("Round robin", roundRobin);
            roundRobin.explain(true);

            Dataset<Row> byCustomer = base.repartition(16, col("customer_id"));
            partitions("By customer", byCustomer);
            byCustomer.explain(true);

            Dataset<Row> reduced = base.coalesce(2);
            partitions("Coalesced", reduced);
            reduced.explain(true);
            pause("Inspect Jobs, Stages and SQL plans for partition experiments");

            Dataset<Row> enriched = base.withColumn("fingerprint",
                sha2(concat_ws("|", col("transaction_id").cast("string"),
                    col("amount").cast("string")), 256));

            // Warm up the same report before timing.
            validate(report(enriched).collectAsList());
            List<Row> baseline = timed(enriched, "Uncached run 1");
            List<Row> baseline2 = timed(enriched, "Uncached run 2");
            validate(baseline);
            if (!baseline.equals(baseline2)) throw new IllegalStateException("Mismatch");
            report(enriched).explain(true);

            cached = enriched.persist(StorageLevel.MEMORY_AND_DISK());
            long start = System.nanoTime();
            long rows = cached.count(); // materialize the persisted relation
            System.out.printf("Cache build: %.3f s, rows=%d, level=%s%n",
                (System.nanoTime() - start) / 1e9, rows, cached.storageLevel());
            if (rows != 1_000_000L) throw new IllegalStateException("Cache count mismatch");

            List<Row> hot1 = timed(cached, "Cached run 1");
            List<Row> hot2 = timed(cached, "Cached run 2");
            if (!baseline.equals(hot1) || !baseline.equals(hot2))
                throw new IllegalStateException("Cache changed results");
            report(cached).explain(true);
            System.out.println("VALIDATION PASSED: count, sum, fingerprint length and reports");
            pause("Inspect Storage and cached SQL plans");

            cached.unpersist(true);
            System.out.println("After unpersist: " + cached.storageLevel());
            pause("Verify cache removal in Storage UI");
        } finally {
            if (cached != null) cached.unpersist(true);
            spark.stop();
        }
    }
}
```

## **Step 3 – Build the application**

Maven runs in a container. You do not need Maven installed on Windows.

```
docker compose run --rm maven mvn package -DskipTests
```

Expected: `[INFO] BUILD SUCCESS`.

```
Get-ChildItem target\spark-java-training.jar
```

```
docker compose exec spark-client ls -lh /workspace/target/spark-java-training.jar
```

The same JAR must be visible on the host and inside `spark-client`.

## **Step 4 – Submit the application**

Run the following as a single PowerShell line. Keep the terminal open. This uses the existing standalone cluster, not local mode.

```
docker compose exec spark-client /opt/spark/bin/spark-submit --class com.training.spark.PartitionCacheLab --master spark://spark-master:7077 --deploy-mode client --driver-memory 1g --executor-memory 1g --executor-cores 2 --total-executor-cores 4 --conf spark.driver.host=spark-client --conf spark.driver.bindAddress=0.0.0.0 --conf spark.ui.port=4040 --conf spark.sql.shuffle.partitions=16 /workspace/target/spark-java-training.jar
```

| Parameter | Purpose |
| --- | --- |
| `--class` | Entry point for this lab |
| `--master` | Existing Spark master on Docker network |
| `--executor-cores 2` | Two task slots per executor |
| `--total-executor-cores 4` | Four task slots across both workers |
| `spark.sql.shuffle.partitions=16` | Initial SQL shuffle partition count for this exercise |
| `spark.ui.port=4040` | Application monitoring UI |

Paste the command as one line. Leave the terminal open. Do not add `-T`. PowerShell does not continue a line that ends with `\`.

The program pauses three times. Finish the steps in this table before you press Enter.

| When the terminal says | Do this first | Then |
| --- | --- | --- |
| Inspect Jobs, Stages and SQL plans for partition experiments | Steps 5 and 6 | Press Enter |
| Inspect Storage and cached SQL plans | Steps 7, 8, and 9 | Press Enter |
| Verify cache removal in Storage UI | Step 10 | Press Enter |

The program exits after the last Enter. The cluster containers keep running.

## **Step 5 – Understand the test dataset**

| Column | Generation | Meaning |
| --- | --- | --- |
| transaction_id | 0 through 999,999 | Unique transaction |
| amount | id % 1000 + 1 | Integer amount, 1–1000 |
| region | id % 4 | Four regions |
| customer_id | id % 1000 | 1,000 customers |
| fingerprint | SHA-256 hex string | Derived calculation, 64 characters |

## **Step 6 – Inspect the original and repartitioned datasets**

The initial range is split into eight partitions of 125,000 rows each. With four task slots, at least two waves are needed for eight non-empty tasks.

- `repartition(16)`: redistributes records via a shuffle. Look for `Exchange RoundRobinPartitioning(16)`; the rows should be roughly balanced.
- `repartition(16, col("customer_id"))`: hash-distributes keys so records for the same customer map to the same partition. Look for `Exchange hashpartitioning(customer_id, 16)`. Sizes need not be equal.
- `coalesce(2)`: reduces existing partitions without a full reshuffle; look for `Coalesce 2`. Coalescing this balanced range should give roughly 500,000 rows per partition. It may reduce parallelism and does not reliably fix skew.

### **Partitioning vs. shuffle partition settings**

| Mechanism | Applies to | Example |
| --- | --- | --- |
| Source partition count | Initial scan / generated data | `spark.range(0, 1000000, 1, 8)` |
| Explicit repartition | A particular Dataset | `base.repartition(16)` |
| SQL shuffle partition count | Exchanges introduced by SQL operations | `spark.sql.shuffle.partitions=16` |
| Coalesce | Reducing partitions without a full shuffle | `base.coalesce(2)` |

A partition is a logical slice of data, not an executor. Typically one task processes one partition within a stage. Four executor task slots can process up to four tasks concurrently; having 16 partitions does not create 16 executors. Too few partitions may underutilize cores; too many small partitions increase scheduling overhead.

AQE is disabled only in this application to keep the partition-count comparisons easier to interpret. The histogram itself is an aggregation and creates additional stages; distinguish its aggregation shuffle from the repartition being examined.

At the first pause:

1. Open http://localhost:4040.
2. In SQL/DataFrame, inspect the partition histogram queries and physical plans.
3. In Stages, compare task counts and shuffle read/write metrics.
4. Record the actual partition counts in the table below.
5. Press Enter to proceed.

| Strategy | Expected partitions | Min rows (observed) | Max rows (observed) | Shuffle in partition operator? |
| --- | ---: | --- | --- | --- |
| Original range | 8 | | | No |
| Repartition | 16 | | | Yes |
| Key repartition | 16 | | | Yes |
| Coalesce | 2 | | | No full shuffle |

Empty partitions are not listed in the histogram; the numeric partition count includes them.

## **Step 7 – Understand caching and lazy evaluation**

The derived fingerprint is calculated using the native SHA-256 expression. The report uses its length so Spark cannot simply discard the derived column as unused.

`persist(StorageLevel.MEMORY_AND_DISK())` requests persistence; the next action materializes the cache. Spark SQL stores a cached relation in optimized columnar form. Data may be evicted or stored on disk depending on available space. A subsequent compatible action can reuse it rather than recomputing the source and derived columns.

| Persistence approach | Behavior |
| --- | --- |
| `cache()` | Uses the Dataset default storage level |
| `persist(StorageLevel.MEMORY_AND_DISK())` | Explicit memory-and-disk policy |
| `persist(StorageLevel.MEMORY_ONLY())` | Keeps available blocks in memory; missing blocks may be recomputed |
| `persist(StorageLevel.DISK_ONLY())` | Retains blocks on disk |
| `unpersist(true)` | Waits for removal of persisted blocks |

The report uses the same aggregate and data for uncached and cached tests. Cache creation time is reported separately; do not interpret a hot-cache result as the total cost of the first query. JVM warm-up, scheduler overhead and cluster load affect timing.

## **Step 8 – Verify the report**

Expected rows (region, transactions, total_amount, hash_chars):

| Region | Count | Total amount | Hash characters |
| ---: | ---: | ---: | ---: |
| 0 | 250000 | 124750000 | 16000000 |
| 1 | 250000 | 125000000 | 16000000 |
| 2 | 250000 | 125250000 | 16000000 |
| 3 | 250000 | 125500000 | 16000000 |
| Total | 1000000 | 500500000 | 64000000 |

Expected terminal marker: `VALIDATION PASSED`.

## **Step 9 – Inspect the materialized cache**

At the second pause:

1. Open Storage: locate the persisted dataset, inspect cached partitions, memory size and disk size.
2. Open SQL/DataFrame: compare the uncached physical plan with the cached plan; look for `InMemoryTableScan` and `InMemoryRelation` in the latter.
3. Open Executors: inspect storage memory and GC time.
4. Record the timings below.

| Experiment | Time (seconds) | Remarks |
| --- | --- | --- |
| Uncached 1 | | |
| Uncached 2 | | |
| Cache build | | One-time overhead |
| Cached 1 | | |
| Cached 2 | | |

Compare total cost for two repeated reports: uncached 1 + uncached 2 versus cache build + cached 1 + cached 2. A cache may not pay off for small or one-time datasets.

## **Step 10 – Inspect cache removal**

Press Enter to invoke `unpersist(true)`. Refresh Storage and confirm this lab's cached relation is removed. Press Enter again to finish.

## **Step 11 – Optional exercises**

- Repeat with 4 and 32 partitions; explain the difference in task waves, scheduler overhead and shuffle.
- Replace the persist level with `StorageLevel.DISK_ONLY()` and compare storage metrics.
- Add a second report grouped by customer using the same cached dataset. Explain cache reuse versus caching the final report.
- Explain why caching every DataFrame is a poor production strategy.

## **Lab 07 – Completion checklist**

- [ ] Measured actual partition counts
- [ ] Identified repartition Exchange and Coalesce in plans
- [ ] Materialized and inspected persisted data
- [ ] Verified all expected counts and sums
- [ ] Compared cache build and repeat costs
- [ ] Confirmed cache removal

## **If a step fails**

Also see [Troubleshooting, commands, and assessment](appendix-troubleshooting-commands-and-assessment.md).

| Symptom | Resolution |
| --- | --- |
| Maven command not recognized on Windows | Use the Maven container build command in Step 3. |
| JAR not found | Run the build in the project root and verify `/workspace/target/spark-java-training.jar`. |
| Main class not found | Check the filename, package, class name, and rebuild. |
| Workers unavailable / application waits | Check `docker compose ps`, Master UI and stop previous jobs. |
| UI does not open | Keep application running at its prompt; check that port 4040 is free and published by spark-client. |
| Out-of-memory or slow execution | Stop other labs, inspect Executors and Storage tabs; keep the baseline data size, or reduce it and recalculate expected totals. |


## **Cleanup**

Press Enter at the final prompt. The application releases its own resources. Do not shut down the shared cluster if moving to another lab. Verify with `docker compose ps`. No data directories need deletion.

## **Reference**

Spark 4.3.0 SQL performance tuning: https://spark.apache.org/docs/4.3.0/sql-performance-tuning.html

The regional totals in Step 8 follow from the generator: each amount from 1 through 1,000 occurs 1,000 times, and `1000 * 1001 / 2 * 1000 = 500,500,000`. Each fingerprint is a 64-character hex string, so the character total is `64 * 1,000,000 = 64,000,000`. Record the timings you measure. A cache is not guaranteed to be faster on this dataset.
