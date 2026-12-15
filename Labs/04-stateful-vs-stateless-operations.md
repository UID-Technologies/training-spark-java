# Lab 04 – Stateful vs. Stateless Operations in Apache Spark

| | |
| --- | --- |
| Duration | 45 minutes |
| Level | Intermediate to Advanced |
| Domain | Banking and financial services |
| Prerequisite | Lab 00 cluster running. Labs 01–03 and Labs 05–06 are not required |
| Technologies | Java, Spark SQL, Structured Streaming, state store |
| Java class | `StatefulStatelessLab.java` |

## **Description**

The fraud team wants two live reports from the same payment stream. One report flags each payment above ₹10,000 on its own. The other report keeps a running spend total for each customer. The first report is stateless. The second report is stateful, because the current total depends on payments already seen.

This lab uses Spark's built-in `rate` source, so you do not need Kafka or another system. The program runs for about a minute, prints each micro-batch, and then waits so you can inspect the Spark UI.

You can run this lab before or after Lab 05. For a taught session, introduce Structured Streaming with Lab 05 first, then use this lab for state.

## **Learning outcomes**

- Classify a transformation as stateless or stateful.
- Run the same stream once with `append` mode and once with `update` mode.
- Show that a stateless query has no state-operator rows, and that the customer aggregation keeps one state row per customer.
- Explain why the checkpoint directory must be visible to the driver and both workers.

## **Files this lab creates**

- `src/main/java/com/training/spark/StatefulStatelessLab.java`
- a shared Docker volume, `spark-lab-data`, mounted at `/opt/spark-labs`

No class or dataset from another lab is used.

## **Setup**

1. Open a terminal in the Lab 00 project folder:

   ```
   cd $HOME\spark-java-training
   ```

2. Start the cluster if it is stopped:

   ```
   docker compose up -d
   ```

3. Confirm `spark-master`, `spark-worker-1`, `spark-worker-2`, and `spark-client` are running.

4. Open http://localhost:8080 and confirm two alive workers and four advertised cores.

5. Stop any earlier application that is still holding port 4040.

If this cluster does not exist yet, complete [Lab 00](00-setup-apache-spark-standalone-cluster.md) first.

## **1. Understand the concepts**

### **1.1 What is a stateless operation?**

A stateless operation uses only the current record. Classifying a payment does not require any earlier payment.

| Transaction | Customer | Amount (₹) | Result |
| --- | --- | --- | --- |
| TXN001 | C101 | 5,000 | Normal |
| TXN002 | C101 | 15,000 | High value |
| TXN003 | C102 | 8,000 | Normal |
| TXN004 | C101 | 20,000 | High value |

TXN004 is high value because 20,000 is above 10,000. TXN001 and TXN002 do not affect that decision.

Common stateless operations are `filter()`, `select()`, `withColumn()`, `map()`, and `flatMap()`.

### **1.2 What is a stateful operation?**

A stateful operation needs a value saved from earlier records. This walkthrough is a manual example. It is not the output of the rate-source program later in the lab.

| Incoming transaction | Customer | Amount (₹) | Running total for that customer (₹) |
| --- | --- | --- | --- |
| TXN001 | C101 | 5,000 | 5,000 |
| TXN002 | C101 | 15,000 | 20,000 |
| TXN003 | C102 | 8,000 | 8,000 |
| TXN004 | C101 | 20,000 | 40,000 |

When TXN004 arrives, the previous total for C101 is 20,000. The updated total is 40,000. C102 is unchanged at 8,000.

After all four payments, the state store holds:

| Customer | Total (₹) | Transactions |
| --- | --- | --- |
| C101 | 40,000 | 3 |
| C102 | 8,000 | 1 |

Aggregations, deduplication across batches, stream-stream joins, and custom state operators are stateful. They keep per-key state between micro-batches.

### **1.3 Stateless vs. stateful comparison**

| Characteristic | Stateless | Stateful |
| --- | --- | --- |
| Previous data required | No | Yes |
| Maintains business state | No | Yes |
| Memory | Generally lower | Depends on how many keys are stored |
| Recovery | Source progress and checkpoint | Source progress and state recovery |
| Scaling | Generally simpler | State is partitioned and restored |
| Example in this lab | Amount greater than 10,000 | Running customer total |
| Main cost | Throughput | State size, shuffle, and checkpoint writes |

## **2. Business scenario**

Payments arrive continuously. The monitoring job has two requirements.

- **Requirement A:** emit each transaction whose amount is greater than ₹10,000.
- **Requirement B:** maintain the cumulative amount and the transaction count for each customer across micro-batches.

You will run both requirements and inspect how Spark stores the customer totals.

## **3. Learning objectives**

By the end of this lab you should be able to point at a stateless plan, a stateful plan, the output mode each one uses, the state metrics, and the checkpoint directory.

## **Step 1 – Verify the Spark environment**

Open PowerShell in the project folder.

```
cd $HOME\spark-java-training
```

```
docker compose up -d
```

```
docker compose ps
```

These four services must be running:

```
spark-master
spark-worker-1
spark-worker-2
spark-client
```

Open http://localhost:8080. Confirm two alive workers and four advertised cores.

## **Step 2 – Share a checkpoint directory across the cluster**

The driver runs in `spark-client`. The executors run in the two worker containers. Each container has its own `/tmp`. A checkpoint written only inside `spark-client` is invisible to the workers, and the workers cannot commit aggregate state there.

Spark requires the checkpoint path to be a shared, HDFS-compatible location. On this standalone cluster, a Docker volume mounted at the same path on the client and both workers is that location. Do this once. Later runs of this lab reuse the volume.

Open `compose.yaml`.

On `spark-worker-1`, `spark-worker-2`, and `spark-client`, add the volume. `spark-client` already has a `volumes` list. Add the second line under it. The workers do not have a `volumes` list yet. Add the whole key.

`spark-worker-1` and `spark-worker-2`:

```yaml
    volumes:
      - spark-lab-data:/opt/spark-labs
```

Place that block beside the other settings for that service, at the same indentation as `ports` and `networks`.

`spark-client`:

```yaml
    volumes:
      - ./:/workspace
      - spark-lab-data:/opt/spark-labs
```

At the bottom of the file, the volumes section becomes:

```yaml
volumes:
  maven-cache:
  spark-lab-data:
```

If `spark-lab-data` is already present, do not add it a second time.

Save the file, then recreate the containers:

```
docker compose up -d
```

Wait until both workers are alive again at http://localhost:8080.

The Spark image runs as user `spark`, and a new volume is owned by root. Create the checkpoint directory and open it for the lab user:

```
docker compose exec -u root spark-client mkdir -p /opt/spark-labs/checkpoints
```

```
docker compose exec -u root spark-client chmod 777 /opt/spark-labs /opt/spark-labs/checkpoints
```

Confirm the same directory is visible on a worker:

```
docker compose exec spark-worker-1 ls -ld /opt/spark-labs/checkpoints
```

The listing must succeed. If it says `No such file or directory`, the volume is not mounted on that worker. Check `compose.yaml` and run `docker compose up -d` again.

## **Step 3 – Create the Java class**

In `src/main/java/com/training/spark/`, create `StatefulStatelessLab.java` and paste this program.

```java
package com.training.spark;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;

import java.util.UUID;

import static org.apache.spark.sql.functions.*;

public class StatefulStatelessLab {

    public static void main(String[] args)
            throws Exception {

        String mode = args.length > 0
                ? args[0]
                : "stateless";

        if (!mode.equals("stateless")
                && !mode.equals("stateful")) {
            throw new IllegalArgumentException(
                    "Use stateless or stateful");
        }

        SparkSession spark = SparkSession.builder()
                .appName("Banking-" + mode)
                .getOrCreate();

        spark.sparkContext().setLogLevel("WARN");

        StreamingQuery query = null;

        try {

            Dataset<Row> transactions = spark
                    .readStream()
                    .format("rate")
                    .option("rowsPerSecond", 5)
                    .option("numPartitions", 2)
                    .load()
                    .selectExpr(
                        "timestamp AS event_time",
                        "value AS transaction_id",
                        "concat('C', cast(101 + "
                            + "value % 3 AS string)) "
                            + "AS customer_id",
                        "5000 + (value % 5) * 5000 "
                            + "AS amount"
                    );

            transactions.printSchema();

            Dataset<Row> result;

            String outputMode;

            if (mode.equals("stateless")) {

                result = transactions
                        .filter(col("amount").gt(10000))
                        .withColumn(
                            "risk_status",
                            lit("HIGH_VALUE")
                        );

                outputMode = "append";

            } else {

                result = transactions
                        .groupBy("customer_id")
                        .agg(
                            sum("amount")
                                .alias("total_amount"),
                            count("*")
                                .alias("transaction_count")
                        );

                outputMode = "update";
            }

            result.explain(true);

            String checkpoint =
                    "/opt/spark-labs/checkpoints/stateful-stateless-"
                    + mode + "-" + UUID.randomUUID();

            System.out.println("Mode: " + mode);
            System.out.println(
                    "Checkpoint: " + checkpoint);

            query = result
                    .writeStream()
                    .queryName("banking_" + mode)
                    .format("console")
                    .outputMode(outputMode)
                    .option("truncate", false)
                    .option("numRows", 20)
                    .option(
                        "checkpointLocation",
                        checkpoint
                    )
                    .trigger(
                        Trigger.ProcessingTime(
                            "5 seconds")
                    )
                    .start();

            System.out.println(
                    "Streaming query started.");

            System.out.println(
                    "Open http://localhost:4040");

            for (int i = 0; i < 12; i++) {

                if (!query.isActive()) {
                    query.awaitTermination();
                    break;
                }

                Thread.sleep(5000);

                if (query.lastProgress() != null) {
                    System.out.println(
                        query.lastProgress().prettyJson()
                    );
                }
            }

            System.out.println(
                    "Press Enter to stop the query.");

            System.in.read();

        } finally {

            if (query != null && query.isActive()) {
                query.stop();
            }

            spark.stop();
        }
    }
}
```

Save the file.

The checkpoint path is on the shared volume from Step 2. Each launch uses a new UUID, so a second run does not reuse state from the first run.

## **Step 4 – Understand the streaming data generator**

```java
spark.readStream()
     .format("rate")
     .option("rowsPerSecond", 5)
     .option("numPartitions", 2)
     .load();
```

| Configuration | Explanation |
| --- | --- |
| `readStream()` | Creates a streaming DataFrame |
| `format("rate")` | Uses Spark's built-in synthetic source |
| `rowsPerSecond` | About five rows per second |
| `numPartitions` | Two source partitions |
| `timestamp` | Event time generated by the source |
| `value` | A number that starts at 0 and increases by 1 |

The program turns those rows into payments:

```text
customer_id = "C" + (101 + value % 3)
amount      = 5000 + (value % 5) * 5000
```

`%` is evaluated before `+`, so customer 101, 102, and 103 repeat, and the amount cycles through 5000, 10000, 15000, 20000, and 25000.

The first generated records are fixed:

| transaction_id | customer_id | amount |
| --- | --- | --- |
| 0 | C101 | 5,000 |
| 1 | C102 | 10,000 |
| 2 | C103 | 15,000 |
| 3 | C101 | 20,000 |
| 4 | C102 | 25,000 |
| 5 | C103 | 5,000 |

A micro-batch can contain more than these six rows. The console also prints `event_time`. Amounts are printed as plain numbers, without the rupee sign or thousands separators.

## **Step 5 – Understand the stateless transformation**

```java
result = transactions
        .filter(col("amount").gt(10000))
        .withColumn(
            "risk_status",
            lit("HIGH_VALUE")
        );
```

Each row is accepted or rejected on its own. `gt(10000)` means strictly greater than 10,000, so an amount of exactly 10,000 is removed. Matching rows get `risk_status = HIGH_VALUE`.

The output mode is `append`. Only new matching rows are printed. Nothing is stored per customer.

## **Step 6 – Understand the stateful transformation**

```java
result = transactions
        .groupBy("customer_id")
        .agg(
            sum("amount").alias("total_amount"),
            count("*").alias("transaction_count")
        );
```

Spark keeps one aggregate per `customer_id`. A later batch reads that aggregate, adds the new payments, and saves it again.

```text
Customer C101
    Previous total: 25,000
    New payment:    10,000
    Updated total:  35,000
```

The output mode is `update`. Spark prints the customer rows that changed in the current micro-batch. It does not need to print a customer who received nothing in that batch.

There is no watermark in this exercise, so customer state is not dropped. That is acceptable because this generator only creates three customer IDs. A production stream with unbounded customer cardinality needs a watermark and an eviction rule.

## **Step 7 – Build the application**

From the project directory:

```
docker compose run --rm maven mvn package -DskipTests
```

Expected:

```text
[INFO] BUILD SUCCESS
```

Confirm the JAR:

```
Get-ChildItem target
```

The file `spark-java-training.jar` must be present.

## **Step 8 – Run the stateless operation**

Paste this as one line in the VS Code terminal. Leave that terminal open. Do not add `-T` to `docker compose exec`, because the program later waits for Enter.

```
docker compose exec spark-client /opt/spark/bin/spark-submit --class com.training.spark.StatefulStatelessLab --master spark://spark-master:7077 --deploy-mode client --driver-memory 1g --executor-memory 1g --executor-cores 2 --total-executor-cores 4 --conf spark.driver.host=spark-client --conf spark.driver.bindAddress=0.0.0.0 --conf spark.ui.port=4040 --conf spark.sql.shuffle.partitions=4 /workspace/target/spark-java-training.jar stateless
```

PowerShell does not continue a command that ends with `\`. Paste the command as a single line.

Wait until a batch prints data. The first batches can be empty while the query starts.

### **Expected output pattern**

```text
Mode: stateless

-------------------------------------------
Batch: 1
-------------------------------------------
```

Every data row must have an amount greater than 10000 and `risk_status` equal to `HIGH_VALUE`. Using the generator, transaction 0 (5000) and transaction 1 (10000) are absent. Transaction 2 (15000), transaction 3 (20000), and transaction 4 (25000) qualify. A real batch will usually contain more qualifying rows than these three.

## **Step 9 – Verify stateless operations using Spark UI**

While the application is running, open http://localhost:4040.

1. Select **Structured Streaming**.
2. Open the query `banking_stateless`.
3. Read input rows per second, processing rate, and batch duration.
4. Open **SQL / DataFrame** and inspect a streaming plan.
5. Find the filter and the projection that adds `risk_status`. There is no aggregate.

In the progress JSON printed in the terminal, find:

```json
"stateOperators" : [ ]
```

An empty array means this query has no stateful operator. The query still has a checkpoint and source progress. Those are not business state.

## **Step 10 – Stop the stateless application**

After the program prints `Press Enter to stop the query.`, press Enter in that same terminal.

The query stops. http://localhost:4040 closes when the application exits. The cluster containers keep running. Do not start the stateful run until this UI has closed, so the next application can use port 4040.

## **Step 11 – Run the stateful operation**

Paste this as one line:

```
docker compose exec spark-client /opt/spark/bin/spark-submit --class com.training.spark.StatefulStatelessLab --master spark://spark-master:7077 --deploy-mode client --driver-memory 1g --executor-memory 1g --executor-cores 2 --total-executor-cores 4 --conf spark.driver.host=spark-client --conf spark.driver.bindAddress=0.0.0.0 --conf spark.ui.port=4040 --conf spark.sql.shuffle.partitions=4 /workspace/target/spark-java-training.jar stateful
```

Copy the `Checkpoint:` line from the terminal. You will use that path in Step 14.

### **What the totals must do**

The console shows customers updated in each micro-batch, not a fixed "first five rows" table. Check the totals against the generator. These are the totals if the first N generated records, and no others, had been aggregated.

**Records 0 through 4**

| Customer | Total | Count | Payments included |
| --- | --- | --- | --- |
| C101 | 25,000 | 2 | 5,000 + 20,000 |
| C102 | 35,000 | 2 | 10,000 + 25,000 |
| C103 | 15,000 | 1 | 15,000 |

**Records 0 through 9**

| transaction_id | customer_id | amount |
| --- | --- | --- |
| 0 | C101 | 5,000 |
| 1 | C102 | 10,000 |
| 2 | C103 | 15,000 |
| 3 | C101 | 20,000 |
| 4 | C102 | 25,000 |
| 5 | C103 | 5,000 |
| 6 | C101 | 10,000 |
| 7 | C102 | 15,000 |
| 8 | C103 | 20,000 |
| 9 | C101 | 25,000 |

| Customer | Total | Count |
| --- | --- | --- |
| C101 | 60,000 | 4 |
| C102 | 50,000 | 3 |
| C103 | 40,000 | 3 |

A running total for a customer must stay the same or increase. It must not fall. Counts must stay the same or increase. Once all three customers have appeared, you should see three groups, not a new customer on every row.

Micro-batches will quickly move past the first ten records because the source emits about five rows per second. Use the early batches for the arithmetic, then watch that later totals keep growing.

## **Step 12 – Understand the state store**

Spark partitions the customer keys across the shuffle partitions. For each batch, a task reads the previous aggregate for its keys, applies the new payments, and writes a new state version. That version is committed with the micro-batch in the checkpoint directory.

With `spark.sql.shuffle.partitions=4` and only three customers, some state partitions stay empty. `numRowsTotal` is the number of customer keys, not the number of shuffle partitions.

## **Step 13 – Inspect stateful operator metrics**

Open http://localhost:4040.

1. Select **Structured Streaming**.
2. Open `banking_stateful`.
3. Open **SQL / DataFrame** and a completed streaming execution.
4. In the physical plan, find state-store operators such as `StateStoreRestore` and `StateStoreSave`. The exact names can include a provider prefix.

In the terminal JSON, `stateOperators` is an array with one object after the aggregation starts. Spark 4.3 also prints timing fields. The fields to record are:

| Field | What it tells you |
| --- | --- |
| `numRowsTotal` | Customer keys currently stored. This should settle at 3 |
| `numRowsUpdated` | Keys changed in this batch. With this generator it is often 3 |
| `numRowsRemoved` | Keys deleted. This lab does not delete keys, so this stays 0 |
| `memoryUsedBytes` | Memory reported for the operator. The number will not match a sample from another machine |
| `numRowsDroppedByWatermark` | Rows dropped by watermark logic. There is no watermark here, so this stays 0 |

An empty `stateOperators` array on the stateful run means the query did not start the aggregate. Stop and check that the argument was `stateful`.

## **Step 14 – Inspect checkpoint directories**

In a second terminal, list the checkpoints:

```
docker compose exec spark-client bash -c "ls -d /opt/spark-labs/checkpoints/stateful-stateless-*"
```

You should see a `stateful-stateless-stateless-...` directory from Step 8 and a `stateful-stateless-stateful-...` directory from Step 11.

Inspect the stateful path printed by the application. Replace the placeholder with that full path:

```
docker compose exec spark-client ls -l /opt/spark-labs/checkpoints/stateful-stateless-stateful-REPLACE_WITH_ACTUAL_UUID
```

Typical entries:

```text
metadata
offsets
commits
state
sources
```

The names can vary slightly by Spark version. `offsets` and `commits` record source progress. `state` holds the operator state. List the same path on a worker:

```
docker compose exec spark-worker-1 ls -l /opt/spark-labs/checkpoints/stateful-stateless-stateful-REPLACE_WITH_ACTUAL_UUID
```

The worker must see the same entries. That is the check that the volume is shared.

## **Step 15 – Compare the two operations**

| Metric | Stateless | Stateful |
| --- | --- | --- |
| Transformation | Filter | Group by and aggregate |
| Output mode | Append | Update |
| State operators | Empty array | One operator |
| Customer state rows | 0 | 3 after all customers appear |
| Aggregation shuffle | No | Yes |
| Average batch duration | Record from the UI or JSON | Record from the UI or JSON |
| State memory | Not applicable | Record `memoryUsedBytes` |

## **Step 16 – Optional advanced exercise**

Stop the stateful query with Enter.

In `StatefulStatelessLab.java`, the customer expression contains `value % 3`. Change that `3` to `1000`:

```java
"value % 1000"
```

Rebuild with `docker compose run --rm maven mvn package -DskipTests` and submit the stateful command from Step 11 again.

The generator can now produce up to 1,000 customer IDs (`C101` through `C1100`). `numRowsTotal` grows as new customers appear, instead of stopping at 3. This is why an unbounded key space matters in a long-running stream. Stop the query when you have seen the growth.

## **Lab 04 – Completion checklist**

- [ ] The shared volume is visible on `spark-client` and at least one worker.
- [ ] The stateless query printed only amounts greater than 10000, with `HIGH_VALUE`.
- [ ] The stateless progress JSON showed `"stateOperators" : [ ]`.
- [ ] The stateful totals moved upward across batches, and the customer count settled at 3.
- [ ] State-store operators or state metrics were identified.
- [ ] The stateful checkpoint was listed from the client and from a worker.
- [ ] You can explain append mode versus update mode.

## **If a step fails**

Use [Troubleshooting, commands, and assessment](appendix-troubleshooting-commands-and-assessment.md). For this lab, the usual failures are a checkpoint path that exists on only one container, port 4040 still taken by the previous query, and pasting the `spark-submit` command across several lines.
