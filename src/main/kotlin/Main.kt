package org.example

import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment

fun main() {
    val env = StreamExecutionEnvironment.getExecutionEnvironment()
    env.parallelism = 1

    val uppercased = buildUppercaseJob(
        env,
        "hello",
        "flink",
        "from kotlin"
    )

    uppercased.print()
    env.execute("kotlin flink hello world")
}

fun buildUppercaseJob(
    env: StreamExecutionEnvironment,
    vararg values: String
): DataStream<String> {
    return env.fromData(*values)
        .map { value -> value.uppercase() }
}
