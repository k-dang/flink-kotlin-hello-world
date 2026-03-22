package org.example

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment

fun main() {
    // 1. Get the execution environment
    val env = StreamExecutionEnvironment.getExecutionEnvironment()

    // Optional: make local output easier to read for this toy example
    env.parallelism = 1

    // 2. Create a small in-memory stream
    val input = env.fromData(
        "hello",
        "flink",
        "from kotlin"
    )

    // 3. Transform the stream
    val uppercased = input.map { value ->
        value.uppercase()
    }

    // 4. Send results to a sink
    uppercased.print()

    // 5. Trigger execution
    env.execute("kotlin flink hello world")
}