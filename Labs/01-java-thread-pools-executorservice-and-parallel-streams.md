# Lab 01 – Java Thread Pools, ExecutorService and Parallel Streams

| | |
| --- | --- |
| Duration | 35 minutes |
| Level | Intermediate |
| Domain | Banking transaction validation |
| Prerequisite | Lab 00 completed, with `spark-client` running |
| Technologies | Java 17, ExecutorService, ForkJoinPool, parallel streams |

## **Description**

The bank validates transactions one at a time, and the wait on each external check adds up. You will run the same 12 transactions sequentially, on fixed thread pools, and on a cached thread pool, then compare a CPU-heavy risk calculation using parallel streams.

These programs do not call Spark. They run with `java` inside the `spark-client` container so every learner uses the same Java 17 runtime. The container is only the runtime. The concurrency is inside one JVM, which is different from Spark spreading tasks across executor JVMs.

## **Learning outcomes**

- Explain how a fixed pool reuses a limited set of workers.
- Predict why 12 one-second waits take about 12, 6, 3, 2, or 1 seconds as the pool grows.
- Show that every execution mode returns the same six `REVIEW` and six `APPROVED` results.
- Separate an I/O-style wait from a CPU-bound parallel stream.
- See that parallel streams use a ForkJoinPool, and that more workers are not automatically faster.

## **Files this lab creates**

- `src/main/java/com/training/spark/ThreadPoolLab.java`
- `src/main/java/com/training/spark/ParallelStreamLab.java`
- `src/main/java/com/training/spark/ScheduledThreadPoolDemo.java` in the optional Part D

## **Setup**

This lab uses the project and the cluster from [Lab 00](00-setup-apache-spark-standalone-cluster.md).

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
5. Wait until any earlier Spark application has finished so port 4040 is free.

Lab 01 does not submit a Spark job. `spark-client` must still be running because that is where `java` executes.

## **1. Business scenario**

A bank receives thousands of financial transactions every day. Before processing a transaction, the system must perform validation, risk calculation and external service verification.

The existing application processes transactions sequentially, resulting in unnecessary delays.

The engineering team wants to evaluate:

- Sequential processing.
- Fixed and cached thread pools.
- Java Parallel Streams.
- Different levels of parallelism.
- CPU-bound and I/O-bound workloads.
- Performance and result correctness.

You are responsible for implementing and comparing these approaches.

## **2. Learning objectives**

By completing this exercise, you will understand how Java manages concurrent tasks, how thread pools reuse workers, how Parallel Streams use ForkJoinPool and when application-level parallelism differs from Spark distributed processing.

## **Part A – Sequential Transaction Processing**

### **Step 1 – Create the Java application**

In VS Code, navigate to:

```
src/main/java/com/training/spark/
```

Create a file named:

```
ThreadPoolLab.java
```

Paste the following complete Java program.

```
package com.training.spark;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

public class ThreadPoolLab {

    // Immutable transaction data
    record Transaction(String id, long amount) {}

    // Immutable validation result
    record Result(String id, String status) {}

    private static final List<Transaction> TRANSACTIONS =
            List.of(
                new Transaction("TXN001", 15000),
                new Transaction("TXN002", 8000),
                new Transaction("TXN003", 23000),
                new Transaction("TXN004", 3500),
                new Transaction("TXN005", 45000),
                new Transaction("TXN006", 9000),
                new Transaction("TXN007", 28000),
                new Transaction("TXN008", 1200),
                new Transaction("TXN009", 19000),
                new Transaction("TXN010", 7000),
                new Transaction("TXN011", 32000),
                new Transaction("TXN012", 5500)
            );

    // Simulate external transaction validation
    private static Result validate(Transaction transaction)
            throws InterruptedException {

        String threadName =
                Thread.currentThread().getName();

        System.out.printf(
                "%s processing %s%n",
                threadName,
                transaction.id()
        );

        // Simulate a one-second external API call
        Thread.sleep(1000);

        String status = transaction.amount() > 10000
                ? "REVIEW"
                : "APPROVED";

        return new Result(transaction.id(), status);
    }

    // Sequential transaction processing
    private static List<Result> sequential()
            throws InterruptedException {

        List<Result> results = new ArrayList<>();

        for (Transaction transaction : TRANSACTIONS) {
            results.add(validate(transaction));
        }

        return results;
    }

    // Process transactions using a thread pool
    private static List<Result> concurrent(
            ExecutorService executor) throws Exception {

        try {

            List<Callable<Result>> tasks =
                    new ArrayList<>();

            for (Transaction transaction : TRANSACTIONS) {

                tasks.add(() -> validate(transaction));
            }

            List<Future<Result>> futures =
                    executor.invokeAll(tasks);

            List<Result> results = new ArrayList<>();

            for (Future<Result> future : futures) {
                results.add(future.get());
            }

            return results;

        } finally {

            executor.shutdown();

            if (!executor.awaitTermination(
                    10, TimeUnit.SECONDS)) {

                executor.shutdownNow();
            }
        }
    }

    private static void validateResults(
            List<Result> expected,
            List<Result> actual) {

        if (!expected.equals(actual)) {
            throw new IllegalStateException(
                    "Transaction results do not match");
        }

        System.out.println("Validation: PASSED");
    }

    public static void main(String[] args)
            throws Exception {

        System.out.println(
                "Available Processors: "
                + Runtime.getRuntime().availableProcessors()
        );

        System.out.println("\nSEQUENTIAL PROCESSING");

        long start = System.nanoTime();

        List<Result> baseline = sequential();

        double sequentialTime =
                (System.nanoTime() - start)
                / 1_000_000_000.0;

        System.out.printf(
                "Sequential Time: %.2f seconds%n",
                sequentialTime
        );

        for (int workers : new int[]{2, 4, 8}) {

            System.out.println(
                    "\nFIXED THREAD POOL: "
                    + workers + " workers"
            );

            start = System.nanoTime();

            List<Result> results = concurrent(
                    Executors.newFixedThreadPool(workers)
            );

            double duration =
                    (System.nanoTime() - start)
                    / 1_000_000_000.0;

            System.out.printf(
                    "Execution Time: %.2f seconds%n",
                    duration
            );

            System.out.printf(
                    "Speedup: %.2fx%n",
                    sequentialTime / duration
            );

            validateResults(baseline, results);
        }

        System.out.println("\nCACHED THREAD POOL");

        start = System.nanoTime();

        List<Result> cachedPoolResults = concurrent(
                Executors.newCachedThreadPool()
        );

        double cachedTime =
                (System.nanoTime() - start)
                / 1_000_000_000.0;

        System.out.printf(
                "Cached Pool Time: %.2f seconds%n",
                cachedTime
        );

        validateResults(baseline, cachedPoolResults);

        System.out.println("\nFINAL TRANSACTION RESULTS");

        baseline.forEach(System.out::println);

        long reviewCount = baseline.stream()
                .filter(r -> r.status().equals("REVIEW"))
                .count();

        System.out.println("Review: " + reviewCount);

        System.out.println(
                "Approved: " + (baseline.size() - reviewCount)
        );
    }
}
```

Save the file.

### **Step 2 – Understand the important components**

| Component               | Explanation                                            |
| ----------------------- | ------------------------------------------------------ |
| `record`                | Defines immutable transaction and result objects       |
| `ExecutorService`       | Manages asynchronous task execution                    |
| `Callable`              | Represents a task that returns a result                |
| `Future`                | Represents the pending or completed task result        |
| `invokeAll()`           | Submits a collection of tasks and waits for completion |
| `Future.get()`          | Retrieves the task result                              |
| `newFixedThreadPool()`  | Creates a fixed number of reusable workers             |
| `newCachedThreadPool()` | Creates or reuses threads according to demand          |
| `shutdown()`            | Stops accepting new tasks                              |
| `awaitTermination()`    | Waits for executor termination                         |

The one-second sleep simulates waiting for an external validation API. No real banking service is contacted.

### **Step 3 – Compile and package the application**

In the VS Code terminal, execute:

```
docker compose run --rm maven mvn package -DskipTests
```

Expected:

```
[INFO] BUILD SUCCESS
```

### **Step 4 – Run the Java application**

Execute:

```
docker compose exec spark-client java -cp /workspace/target/spark-java-training.jar com.training.spark.ThreadPoolLab
```

This application does not use Spark APIs. We therefore execute it directly using Java rather than `spark-submit`.

## **Part B – Observe Fixed and Cached Thread Pools**

### **Step 5 – Observe sequential execution**

The initial terminal output should look similar to:

```
SEQUENTIAL PROCESSING

main processing TXN001
main processing TXN002
main processing TXN003
main processing TXN004
...
Sequential Time: 12.03 seconds
```

All 12 transactions are processed by the main thread.

Because every transaction waits approximately one second, the total processing time is approximately 12 seconds.

### **Step 6 – Observe the fixed thread pool with two workers**

Expected output pattern:

```
FIXED THREAD POOL: 2 workers

pool-1-thread-1 processing TXN001
pool-1-thread-2 processing TXN002
pool-1-thread-1 processing TXN003
pool-1-thread-2 processing TXN004
...
Execution Time: 6.02 seconds
Validation: PASSED
```

Two tasks can remain in progress while the remaining tasks wait.

### **Step 7 – Observe four-worker and eight-worker pools**

Compare the results printed by the program.

### **How a four-thread pool processes 12 tasks**

With 4 workers and 12 tasks of about one second each, the pool runs three waves. Elapsed time is about 3 seconds. With 8 workers the same 12 tasks take two waves, about 2 seconds.

A task can finish in a different order from the order it was submitted. The returned list still follows submission order because `invokeAll()` returns the futures in that order and the program reads them from first to last.

### **Step 8 – Observe the cached thread pool**

The cached thread pool may start many threads to process the 12 independent transactions.

For this bounded simulation, execution may finish in approximately one second.

However, an unrestricted cached thread pool can consume excessive memory or overwhelm downstream systems under heavy workloads. It should not automatically be selected for production applications.

### **Step 9 – Compare performance**

Record your actual results.

### **Expected approximate timings**

For 12 tasks with a one-second simulated I/O wait

Sequential

12s

2 workers

6s

4 workers

3s

8 workers

2s

Cached pool

1s

Illustrative timings; actual performance depends on the host and container.

| Execution mode         | Actual time | Speedup | Validation |
| ---------------------- | ----------- | ------- | ---------- |
| Sequential             |             | 1x      |            |
| Fixed pool – 2 workers |             |         |            |
| Fixed pool – 4 workers |             |         |            |
| Fixed pool – 8 workers |             |         |            |
| Cached pool            |             |         |            |

### **Step 10 – Verify the business results**

Expected output:

```
Review: 6
Approved: 6
```

A transaction is `REVIEW` when the amount is greater than 10,000. These six are `REVIEW`: TXN001, TXN003, TXN005, TXN007, TXN009, TXN011. The other six are `APPROVED`.

All execution modes must print `Validation: PASSED`. That check compares each pool's results with the sequential results, including order.

**Learning point:** Threads improve throughput for this simulated I/O-bound workload because multiple tasks can wait concurrently.

## **Part C – Java Parallel Streams and ForkJoinPool**

### **Step 11 – Create a CPU-intensive transaction processing application**

Inside the same Java package, create:

```
ParallelStreamLab.java
```

Paste the complete code.

```
package com.training.spark;

import java.util.Arrays;
import java.util.Random;
import java.util.concurrent.ForkJoinPool;
import java.util.function.LongSupplier;

public class ParallelStreamLab {

    private static final int TRANSACTION_COUNT =
            1_000_000;

    // Simulate CPU-intensive risk calculation
    private static boolean validateRisk(long amount) {

        double riskScore = 0;

        for (int i = 1; i <= 100; i++) {

            riskScore += Math.sqrt(amount + i);
        }

        return amount > 10000
                && riskScore > 15000;
    }

    private record Measurement(
            long count,
            double seconds) {}

    private static Measurement measure(
            LongSupplier operation) {

        long start = System.nanoTime();

        long count = operation.getAsLong();

        double duration =
                (System.nanoTime() - start)
                / 1_000_000_000.0;

        return new Measurement(count, duration);
    }

    public static void main(String[] args)
            throws Exception {

        long[] transactions = new Random(42)
                .longs(
                    TRANSACTION_COUNT,
                    100,
                    50000
                )
                .toArray();

        System.out.println(
                "Transactions: " + transactions.length
        );

        System.out.println(
                "Available Processors: "
                + Runtime.getRuntime().availableProcessors()
        );

        System.out.println(
                "Common Pool Parallelism: "
                + ForkJoinPool.getCommonPoolParallelism()
        );

        LongSupplier sequentialOperation = () ->
                Arrays.stream(transactions)
                    .filter(ParallelStreamLab::validateRisk)
                    .count();

        LongSupplier parallelOperation = () ->
                Arrays.stream(transactions)
                    .parallel()
                    .filter(ParallelStreamLab::validateRisk)
                    .count();

        // JVM warm-up
        sequentialOperation.getAsLong();
        parallelOperation.getAsLong();

        Measurement sequential =
                measure(sequentialOperation);

        Measurement parallel =
                measure(parallelOperation);

        System.out.println("\nSEQUENTIAL STREAM");

        System.out.println(
                "Matched Transactions: "
                + sequential.count()
        );

        System.out.printf(
                "Duration: %.3f seconds%n",
                sequential.seconds()
        );

        System.out.println("\nPARALLEL STREAM");

        System.out.println(
                "Matched Transactions: "
                + parallel.count()
        );

        System.out.printf(
                "Duration: %.3f seconds%n",
                parallel.seconds()
        );

        if (sequential.count() != parallel.count()) {
            throw new IllegalStateException(
                    "Parallel results do not match");
        }

        System.out.printf(
                "Speedup: %.2fx%n",
                sequential.seconds() / parallel.seconds()
        );

        System.out.println("Validation: PASSED");

        // Experiment with different ForkJoinPool sizes
        for (int workers : new int[]{2, 4, 8}) {

            ForkJoinPool customPool =
                    new ForkJoinPool(workers);

            try {

                Measurement result = measure(() ->
                    customPool.submit(
                        () -> Arrays.stream(transactions)
                            .parallel()
                            .filter(
                                ParallelStreamLab::validateRisk
                            )
                            .count()
                    ).join()
                );

                if (result.count() != sequential.count()) {
                    throw new IllegalStateException(
                            "Custom pool results differ");
                }

                System.out.printf(
                    "Custom Pool %d: %.3f seconds, "
                    + "speedup %.2fx%n",
                    workers,
                    result.seconds(),
                    sequential.seconds() / result.seconds()
                );

            } finally {
                customPool.shutdown();
            }
        }
    }
}
```

Save the file.

### **Step 12 – Understand the CPU-bound workload**

Unlike the previous exercise, this program does not use `Thread.sleep()`.

Instead, every transaction requires 100 mathematical calculations.

| Previous exercise            | Current exercise                   |
| ---------------------------- | ---------------------------------- |
| External API wait simulation | Mathematical calculation           |
| I/O-bound                    | CPU-bound                          |
| ExecutorService              | Parallel Streams                   |
| Task-level concurrency       | Data-oriented parallel computation |
| Little computation per task  | Repeated CPU computation           |

The risk score is synthetic and is not a real banking fraud or risk model.

### **Step 13 – Build the application**

```
docker compose run --rm maven mvn package -DskipTests
```

Confirm:

```
BUILD SUCCESS
```

### **Step 14 – Execute the Parallel Streams application**

```
docker compose exec spark-client java -XX:ActiveProcessorCount=4 -cp /workspace/target/spark-java-training.jar com.training.spark.ParallelStreamLab
```

`ActiveProcessorCount=4` tells the JVM to use four processors when calculating runtime parallelism defaults. It does not impose a physical CPU limit.

### **Step 15 – Inspect the output**

Example output:

```
Transactions: 1000000
Available Processors: 4
Common Pool Parallelism: 3

SEQUENTIAL STREAM
Matched Transactions: ...
Duration: ... seconds

PARALLEL STREAM
Matched Transactions: ...
Duration: ... seconds

Speedup: ...x
Validation: PASSED

Custom Pool 2: ... seconds
Custom Pool 4: ... seconds
Custom Pool 8: ... seconds
```

The sequential and parallel transaction counts must match exactly.

Execution time and speedup depend on the available host resources, JVM warm-up and workload.

### **Step 16 – Understand ForkJoinPool and work stealing**

Conceptual workload division. The stream framework determines actual partition sizes and subtask distribution.

Parallel Streams divide the input into smaller pieces, execute subtasks using worker threads and combine the results.

Idle ForkJoinPool workers can steal queued subtasks from other workers.

### **Step 17 – Experiment with different processor counts**

Run the same program with two processors:

```
docker compose exec spark-client java -XX:ActiveProcessorCount=2 -cp /workspace/target/spark-java-training.jar com.training.spark.ParallelStreamLab
```

Run it with four:

```
docker compose exec spark-client java -XX:ActiveProcessorCount=4 -cp /workspace/target/spark-java-training.jar com.training.spark.ParallelStreamLab
```

Run it with eight:

```
docker compose exec spark-client java -XX:ActiveProcessorCount=8 -cp /workspace/target/spark-java-training.jar com.training.spark.ParallelStreamLab
```

Compare the reported ForkJoinPool parallelism and measured execution times.

### **Step 18 – Record your results**

| Execution method        | Time | Matched transactions |
| ----------------------- | ---- | -------------------- |
| Sequential Stream       |      |                      |
| Parallel Stream         |      |                      |
| Custom ForkJoinPool – 2 |      |                      |
| Custom ForkJoinPool – 4 |      |                      |
| Custom ForkJoinPool – 8 |      |                      |

For rigorous benchmarking, repeat each test multiple times and consider using JMH. This exercise provides an introductory performance comparison rather than a production-grade benchmark.

## **Part D – Understand other thread pool types**

### **Step 19 – Optional scheduled thread pool demonstration**

Create:

```
ScheduledThreadPoolDemo.java
```

Paste:

```
package com.training.spark;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class ScheduledThreadPoolDemo {

    public static void main(String[] args)
            throws Exception {

        ScheduledExecutorService scheduler =
                Executors.newScheduledThreadPool(1);

        try {

            System.out.println("Scheduling report...");

            var future = scheduler.schedule(
                () -> System.out.println(
                    "Scheduled report generated"
                ),
                3,
                TimeUnit.SECONDS
            );

            future.get();

        } finally {
            scheduler.shutdown();
        }
    }
}
```

Build:

```
docker compose run --rm maven mvn package -DskipTests
```

Execute:

```
docker compose exec spark-client java -cp /workspace/target/spark-java-training.jar com.training.spark.ScheduledThreadPoolDemo
```

Expected output:

```
Scheduling report...

Scheduled report generated
```

The second message appears approximately three seconds later.

## **Lab 01 – Final understanding**

| Approach              | Suitable use case                              |
| --------------------- | ---------------------------------------------- |
| Sequential Stream     | Small workloads and straightforward processing |
| Parallel Stream       | Suitable independent CPU-intensive operations  |
| Fixed Thread Pool     | Controlled concurrent processing               |
| Cached Thread Pool    | Short-lived bounded asynchronous work          |
| Scheduled Thread Pool | Delayed or periodic execution                  |
| ForkJoinPool          | Divide-and-conquer processing                  |
| Spark                 | Distributed processing across executors        |

## **Lab 01 – Completion checklist**

Mark each item in this file when you have completed it.

- [ ] Sequential processing printed about 12 seconds and used the `main` thread.
- [ ] The 2, 4, and 8 worker pools printed `Validation: PASSED`.
- [ ] The cached pool printed `Validation: PASSED`.
- [ ] The final counts were Review 6 and Approved 6.
- [ ] Sequential and parallel streams printed the same matched-transaction count.
- [ ] You recorded timings for processor counts 2, 4, and 8.
- [ ] You can explain why more threads help the one-second wait and why they do not automatically help every CPU workload.

## **If a step fails**

Stop on the failing step. Do not skip ahead. Use [Troubleshooting, commands, and assessment](appendix-troubleshooting-commands-and-assessment.md), then repeat the step from the command that failed.
