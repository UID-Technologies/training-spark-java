# Lab 09 – Data Skew Detection and Skewed Join Optimization

| | |
| --- | --- |
| Duration | 55 minutes |
| Level | Advanced |
| Domain | Banking high-volume payment analytics |
| Prerequisite | Lab 00 infrastructure only; no other functional lab |
| Technologies | Java 17, Spark SQL / Dataset API, Maven, Docker Compose, Spark Web UI |
| Java class | `SkewHandlingLab.java` |

## **Description**

Customer 0 owns 80 percent of one million payments. A join on `customer_id` sends all of those rows to one partition, so one task does most of the work. Adding partitions does not split a single key. You will salt only the hot key, replicate only that customer's reference row, and prove the per-customer totals stay the same. Adaptive query execution is an optional second mitigation, not the main exercise.

## **Learning outcomes**

- Detect hot keys and uneven partition sizes.
- Explain why adding partitions alone does not split a single hot key.
- Salt a hot key and replicate only its matching reference records.
- Compare baseline and salted join results, plans and metrics.
- Understand AQE skew-join optimization and its limits.

## **Files this lab creates**

- `src/main/java/com/training/spark/SkewHandlingLab.java`
- Build output: `target/spark-java-training.jar` (existing Maven artifact, rebuilt).

## **Setup**

This lab uses the project and cluster from [Lab 00](00-setup-apache-spark-standalone-cluster.md). It does not use a class or a data file from any other lab. The skewed payments and the customer table are generated inside Spark.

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

Four out of every five payments belong to customer 0. The other 200,000 payments are spread across customers 1 through 999. The reference table has one row per customer. A correct join must still report 800,000 payments and amount 400,800,000 for customer 0, and the same count and amount for every other customer, whether or not you salt the key.

## **2. Solution architecture**


```text
Baseline: 800,000 hot records (key 0) --> one hash partition --> long task
          200,000 other records --> remaining hash distribution

Salted: hot key 0 --> (0, salt 0..15) --> spread across hash partitions
        Cold keys --> (customer_id, 0)
        Dimension hot row --> 16 copies; cold rows --> one copy each
        Join(customer_id, salt) --> original customer/region totals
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

Create `src/main/java/com/training/spark/SkewHandlingLab.java` in your IDE, paste the complete code below and save it. Do not replace the existing `pom.xml` or Compose file.

```java
package com.training.spark;

import org.apache.spark.sql.*;
import org.apache.spark.storage.StorageLevel;
import java.util.List;
import static org.apache.spark.sql.functions.*;

public class SkewHandlingLab {
    private static final java.io.BufferedReader INPUT =
        new java.io.BufferedReader(new java.io.InputStreamReader(System.in));

    private static void histogram(Dataset<Row> data, String label) {
        System.out.println(label + " partition count: "
                + data.javaRDD().getNumPartitions());
        data.select(spark_partition_id().alias("pid"))
            .groupBy("pid").count().orderBy(desc("count")).show(32, false);
    }

    private static Dataset<Row> report(Dataset<Row> joined) {
        return joined.groupBy("customer_id", "region")
                .agg(count("*").alias("transactions"),
                     sum("amount").alias("total_amount"))
                .orderBy("customer_id");
    }

    private static List<Row> run(Dataset<Row> data, String label) {
        long start = System.nanoTime();
        List<Row> rows = report(data).collectAsList();
        System.out.printf("%s: %.3f s%n", label,
                (System.nanoTime() - start) / 1e9);
        return rows;
    }

    private static void validate(List<Row> rows) {
        long count = 0, amount = 0, hotCount = 0, hotAmount = 0;
        for (Row row : rows) {
            count += row.getLong(2);
            amount += row.getLong(3);
            if (row.getLong(0) == 0L) {
                hotCount = row.getLong(2);
                hotAmount = row.getLong(3);
            }
        }
        if (rows.size() != 1000 || count != 1_000_000L
                || amount != 500_500_000L || hotCount != 800_000L
                || hotAmount != 400_800_000L)
            throw new IllegalStateException("Unexpected join totals");
        System.out.printf("Keys=%d Rows=%d Amount=%d HotRows=%d HotAmount=%d%n",
            rows.size(), count, amount, hotCount, hotAmount);
    }

    public static void main(String[] args) throws Exception {
        SparkSession spark = SparkSession.builder()
                .appName("Lab09-Skew-Handling").getOrCreate();
        spark.sparkContext().setLogLevel("WARN");
        spark.conf().set("spark.sql.adaptive.enabled", "false");
        spark.conf().set("spark.sql.autoBroadcastJoinThreshold", "-1");
        Dataset<Row> facts = null, dim = null;
        try {
            facts = spark.range(0, 1_000_000, 1, 8)
                .selectExpr("id AS transaction_id",
                    "CASE WHEN id % 5 <> 0 THEN CAST(0 AS BIGINT) "
                      + "ELSE 1 + pmod(id DIV 5, 999) END AS customer_id",
                    "id % 1000 + 1 AS amount")
                .persist(StorageLevel.MEMORY_AND_DISK());

            dim = spark.range(0, 1000)
                .selectExpr("id AS customer_id", "id % 4 AS region")
                .persist(StorageLevel.MEMORY_AND_DISK());

            System.out.println("Fact rows: " + facts.count());
            System.out.println("Dimension rows: " + dim.count());
            facts.groupBy("customer_id").count()
                .orderBy(desc("count")).show(10, false);

            histogram(facts.repartition(16, col("customer_id")), "Original key");
            histogram(facts.repartition(32, col("customer_id")), "More partitions only");

            Dataset<Row> saltedFacts = facts.withColumn("salt",
                when(col("customer_id").equalTo(0L),
                     expr("CAST(pmod(transaction_id DIV 5, 16) AS INT)"))
                .otherwise(lit(0)));

            saltedFacts.filter(col("customer_id").equalTo(0L))
                .groupBy("salt").count().orderBy("salt").show(16, false);

            Dataset<Row> saltedDim = dim.withColumn("salt",
                explode(when(col("customer_id").equalTo(0L),
                    sequence(lit(0), lit(15)))
                    .otherwise(array(lit(0)))));

            long expanded = saltedDim.count();
            System.out.println("Salted dimension rows: " + expanded);
            if (expanded != 1015L) throw new IllegalStateException("Dimension expansion mismatch");

            histogram(saltedFacts.repartition(16, col("customer_id"), col("salt")),
                    "Salted composite key");

            Dataset<Row> baseline = facts.hint("merge").join(dim.hint("merge"),
                new String[]{"customer_id"}, "inner");

            Dataset<Row> optimized = saltedFacts.hint("merge")
                .join(saltedDim.hint("merge"),
                    new String[]{"customer_id", "salt"}, "inner");

            System.out.println("BASELINE PLAN");
            report(baseline).explain(true);
            System.out.println("SALTED PLAN");
            report(optimized).explain(true);

            spark.sparkContext().setJobGroup("baseline-warmup", "Skew baseline warm-up", true);
            List<Row> expected = run(baseline, "Baseline warm-up");
            validate(expected);
            spark.sparkContext().setJobGroup("salted-warmup", "Salted join warm-up", true);
            List<Row> actual = run(optimized, "Salted warm-up");
            if (!expected.equals(actual)) throw new IllegalStateException("Salting changed results");

            for (int i = 1; i <= 2; i++) {
                List<Row> left, right;
                if (i == 1) {
                    spark.sparkContext().setJobGroup("base-" + i, "Baseline round " + i, true);
                    left = run(baseline, "Baseline " + i);
                    spark.sparkContext().setJobGroup("salt-" + i, "Salted round " + i, true);
                    right = run(optimized, "Salted " + i);
                } else {
                    spark.sparkContext().setJobGroup("salt-" + i, "Salted round " + i, true);
                    right = run(optimized, "Salted " + i);
                    spark.sparkContext().setJobGroup("base-" + i, "Baseline round " + i, true);
                    left = run(baseline, "Baseline " + i);
                }
                if (!expected.equals(left) || !expected.equals(right))
                    throw new IllegalStateException("Per-customer results changed");
            }
            spark.sparkContext().clearJobGroup();
            System.out.println("VALIDATION PASSED: every customer count and amount matches");
            System.out.println("Inspect http://localhost:4040; press Enter to stop.");
            INPUT.readLine();
        } finally {
            if (facts != null) facts.unpersist(true);
            if (dim != null) dim.unpersist(true);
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
docker compose exec spark-client /opt/spark/bin/spark-submit --class com.training.spark.SkewHandlingLab --master spark://spark-master:7077 --deploy-mode client --driver-memory 1g --executor-memory 1g --executor-cores 2 --total-executor-cores 4 --conf spark.driver.host=spark-client --conf spark.driver.bindAddress=0.0.0.0 --conf spark.ui.port=4040 --conf spark.sql.shuffle.partitions=16 /workspace/target/spark-java-training.jar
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

The program prints the key counts, the partition histograms, the salt groups, both plans, and the timed rounds, then waits at `press Enter to stop`. Complete Steps 5 through 13 before you press Enter. The cluster containers keep running after the program exits.

## **Step 5 – Understand the skewed dataset**

The source starts as eight range partitions. Skew is deliberately introduced by assigning every ID not divisible by five to customer 0.

| Customer group | Transactions | Share |
| --- | ---: | ---: |
| Hot customer 0 | 800,000 | 80% |
| Other customers 1–999 | 200,000 | 20% |
| Total | 1,000,000 | 100% |

Other customer IDs are assigned using the quotient of transaction ID divided by five, modulo 999. Each cold customer receives about 200 transactions. Every customer has exactly one matching dimension row.

The key-frequency report should show customer 0 at the top with 800,000 rows; other keys have 200 or 201.

## **Step 6 – Detect partition-level skew**

The code explicitly repartitions the facts by customer key using 16 partitions, then repeats with 32 partitions. The partition histogram measures row counts (a proxy for data size), not runtime or bytes.

```java
facts.repartition(16, col("customer_id"));
facts.repartition(32, col("customer_id"));
```

In both cases at least one partition must contain **800,000 rows or more** because identical keys hash to the same partition. Other keys can collide with this partition. Increasing the partition count alone cannot distribute an identical hot key.

| Test | Largest partition rows | Smallest non-empty partition rows | Observation |
| --- | --- | --- | --- |
| 16 partitions | | | |
| 32 partitions | | | |
| 16 salted partitions | | | |

The histogram does not print empty partitions. Its aggregation introduces separate stages, so do not mistake histogram task metrics for join metrics.

## **Step 7 – Understand salting**

For hot rows only, the code assigns a deterministic salt from 0 to 15.

```java
when(col("customer_id").equalTo(0L),
    expr("CAST(pmod(transaction_id DIV 5, 16) AS INT)"))
  .otherwise(lit(0))
```

This converts one hot key into 16 composite keys. Each salt value has exactly 50,000 hot transactions: 200,000 groups of five IDs, four hot transactions each, evenly assigned to 16 salts.

Cold keys retain salt 0.

Example:

| transaction_id | customer_id | salt |
| ---: | ---: | ---: |
| 1 | 0 | 0 |
| 2 | 0 | 0 |
| 5 | 2 | 0 |
| 6 | 0 | 1 |
| 11 | 0 | 2 |

## **Step 8 – Expand the small dimension**

For customer 0, create one dimension row per salt value. For the remaining 999 customers, keep one row each with salt 0. `explode(sequence(...))` implements that controlled replication.

Expected dimension count: 999 + 16 = **1,015**.

| customer_id | region | salt |
| ---: | ---: | ---: |
| 0 | 0 | 0 |
| 0 | 0 | 1 |
| ... | ... | ... |
| 0 | 0 | 15 |
| 1 | 1 | 0 |

Every fact still matches exactly one dimension row. If the dimension were replicated without joining on salt, hot facts would be duplicated, changing business totals.

## **Step 9 – Join using the salted composite key**

Baseline:

```java
facts.join(dim, new String[]{"customer_id"}, "inner");
```

Optimized:

```java
saltedFacts.join(saltedDim,
    new String[]{"customer_id", "salt"}, "inner");
```

The code also uses merge hints in both versions and disables automatic broadcast and AQE to isolate salting. The salted hash repartition should distribute hot records across multiple partitions. Multiple salts may hash to the same partition, so expect improvement in balance, not necessarily exactly 16 equal partitions.

After joining, aggregate by original customer and region, **not salt**. A new aggregation shuffle can still exist. Spark partial aggregation can reduce some key-skew effects; this lab intentionally uses a join to expose skew before aggregation.

## **Step 10 – Validate the results**

| Metric | Expected baseline | Expected salted |
| --- | ---: | ---: |
| Output customers | 1000 | 1000 |
| Joined transaction count | 1000000 | 1000000 |
| Total amount | 500500000 | 500500000 |
| Hot customer 0 count | 800000 | 800000 |
| Hot customer 0 total amount | 400800000 | 400800000 |
| Dimension rows | 1000 | 1015 |

The expected amount follows from the generator: all values 1–1000 occur 1,000 times each; cold rows contain amounts 1, 6, 11, …, 996, each repeated 1,000 times. The cold sum is 99,700,000 and the hot sum is 400,800,000.

Expected terminal marker: `VALIDATION PASSED: every customer count and amount matches`.

The program compares all 1,000 customer-level results, not just the overall totals.

## **Step 11 – Diagnose skew in Spark UI**

Keep the application at the final prompt.

1. Open http://localhost:4040 → Jobs. Identify baseline and salted rounds.
2. Select SQL/DataFrame and compare the two sort-merge join plans; inspect hash partitioning on one key versus two keys.
3. Find join-related stages and open each stage detail.
4. Compare maximum versus median task duration and shuffle read size. Look for straggler tasks where one task finishes much later than others.
5. Compare with the salted stage. Record actual metrics. Distinguish join stages from final customer aggregation stages.
6. Review Executors for spill, GC and peak task durations where available.

| Measurement | Baseline join | Salted join |
| --- | --- | --- |
| Largest fact partition rows | | |
| Median task duration | | |
| Maximum task duration | | |
| Maximum shuffle read per task | | |
| Disk spill | | |
| Round 1 runtime | | |
| Round 2 runtime | | |

No particular speedup is guaranteed: salting introduces dimension replication, extra expressions and possibly additional shuffle. The principal validation is reduced hot-key concentration plus unchanged output.

## **Step 12 – Optional exercise: AQE skew join optimization**

Spark AQE uses runtime shuffle statistics to detect and split skewed partitions in supported joins. For an educational experiment, use a separate copy of the class or change application settings before rebuilding:

```java
spark.conf().set("spark.sql.adaptive.enabled", "true");
spark.conf().set("spark.sql.adaptive.skewJoin.enabled", "true");
spark.conf().set("spark.sql.adaptive.coalescePartitions.enabled", "false");
spark.conf().set("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "3");
spark.conf().set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "262144");
spark.conf().set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "131072");
spark.conf().set("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1");
```

Keep the original automatic broadcast threshold at -1. These deliberately low thresholds are for the small lab only, not production recommendations. Run the original un-salted join and inspect the final adaptive SQL plan after execution; look for skew-enabled sort-merge join / skewed AQE shuffle reads (labels depend on Spark version). A partition must exceed both the relative-to-median and absolute-byte thresholds. The actual shuffle byte size/compression, map-block layout and plan eligibility determine whether Spark applies skew optimization. Not seeing a skew split is not a lab failure.

Compare the unchanged output and observed metric changes. Restore original lab settings afterward.

## **Step 13 – Production mitigation decision**

| Situation | Technique |
| --- | --- |
| Small dimension, supported join | Consider broadcast to avoid join-key shuffle |
| Eligible shuffle join with runtime skew | Enable/tune AQE |
| Known dominant keys | Targeted salting; validate join multiplicity |
| Too-small or too-large normal partitions | Tune partition counts |
| Skewed associative aggregation | Consider partial aggregation or two-stage salted aggregation |

Never salt all keys blindly. Choose the salt count based on measured data size and executor capacity, and account for extra dimension rows.

## **Lab 09 – Completion checklist**

- [ ] Identified the 80% hot key
- [ ] Demonstrated why more partitions alone cannot split the key
- [ ] Verified 16 salt groups of 50000 hot rows
- [ ] Verified dimension expansion to 1015
- [ ] Validated every customer-level result
- [ ] Compared partition histograms and join task metrics
- [ ] Explained AQE eligibility and salting tradeoffs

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

Customer 0's amount, 400,800,000, is the sum of `id % 1000 + 1` over every id that is not divisible by 5. The other customers sum to 99,700,000. Together they are the same 500,500,000 total as Labs 07 and 08. Salting is not guaranteed to make the join faster. The required result is a less concentrated hot key and unchanged customer totals.
