package com.workflowengine.runtime;

import com.workflowengine.history.WorkflowHistory;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Guards the process boundary: the engine's decision-loop classes
 * ({@code runtime} and {@code history}) must not name the worker module or
 * {@code workflow-sdk}. Both are on the engine's test classpath only, so a
 * reference would compile in tests and break the engine jar. Decisions arrive
 * as commands; activities and workflow functions run in the worker.
 */
class WorkflowExecutorPackageTest {

    /** Fails if any runtime or history class file names a worker package. */
    @Test
    void runtimeAndHistoryBytecodeDoNotReferenceTheWorker() throws IOException, URISyntaxException {
        List<Path> classFiles = classFiles(WorkflowExecutor.class);
        classFiles.addAll(classFiles(WorkflowHistory.class));
        assertThat(classFiles).extracting(path -> path.getFileName().toString())
                .contains("WorkflowExecutor.class", "CommandMatcher.class", "WorkflowHistory.class",
                        "WorkflowProjection.class");
        for (Path classFile : classFiles) {
            String bytecode = new String(Files.readAllBytes(classFile), StandardCharsets.ISO_8859_1);
            assertThat(bytecode).as(classFile.toString())
                    .doesNotContain("com/workflowengine/worker")
                    .doesNotContain("com/workflowengine/sdk")
                    .doesNotContain("activity/stub");
        }

        Path source = Path.of("src/main/java/com/workflowengine/runtime/WorkflowExecutor.java");
        if (Files.exists(source)) {
            assertThat(Files.readString(source)).doesNotContain("com.workflowengine.worker");
        }
    }

    private static List<Path> classFiles(Class<?> anchor) throws IOException, URISyntaxException {
        Path directory = Path.of(anchor.getResource(anchor.getSimpleName() + ".class").toURI()).getParent();
        try (Stream<Path> files = Files.list(directory)) {
            return new java.util.ArrayList<>(files.filter(path -> path.toString().endsWith(".class")).toList());
        }
    }
}
