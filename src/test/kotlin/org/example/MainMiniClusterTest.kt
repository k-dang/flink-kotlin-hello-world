package org.example

import java.nio.file.Files
import java.nio.file.Path
import java.util.stream.Collectors
import kotlin.test.Test
import kotlin.test.assertEquals
import org.apache.flink.api.common.serialization.SimpleStringEncoder
import org.apache.flink.connector.file.sink.FileSink
import org.apache.flink.core.fs.Path as FlinkPath
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment
import org.apache.flink.test.junit5.MiniClusterExtension
import org.junit.jupiter.api.extension.RegisterExtension
import org.junit.jupiter.api.io.TempDir

class MainMiniClusterTest {
    companion object {
        @JvmField
        @RegisterExtension
        val miniCluster = MiniClusterExtension(
            MiniClusterResourceConfiguration.Builder()
                .setNumberTaskManagers(1)
                .setNumberSlotsPerTaskManager(2)
                .build()
        )
    }

    @Test
    fun `buildUppercaseJob runs on a mini cluster`(@TempDir outputDir: Path) {
        val env = StreamExecutionEnvironment.getExecutionEnvironment()
        env.parallelism = 2

        buildUppercaseJob(env, "hello", "flink", "from kotlin")
            .sinkTo(
                FileSink.forRowFormat(
                    FlinkPath.fromLocalFile(outputDir.toFile()),
                    SimpleStringEncoder<String>("UTF-8")
                ).build()
            )

        env.execute("uppercase mini cluster test")

        assertEquals(
            listOf("FLINK", "FROM KOTLIN", "HELLO"),
            readOutputLines(outputDir).sorted()
        )
    }

    private fun readOutputLines(outputDir: Path): List<String> {
        Files.walk(outputDir).use { paths ->
            return paths
                .filter { Files.isRegularFile(it) }
                .flatMap { Files.lines(it) }
                .collect(Collectors.toList())
        }
    }
}
