package org.example

import kotlin.test.Test
import kotlin.test.assertEquals
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment

class MainTest {
    @Test
    fun `buildUppercaseJob uppercases bounded input`() {
        val env = StreamExecutionEnvironment.getExecutionEnvironment()
        env.parallelism = 1

        val output = buildUppercaseJob(env, "hello", "flink", "from kotlin")
            .executeAndCollect()
            .use { iterator -> iterator.asSequence().toList() }

        assertEquals(listOf("HELLO", "FLINK", "FROM KOTLIN"), output)
    }
}
