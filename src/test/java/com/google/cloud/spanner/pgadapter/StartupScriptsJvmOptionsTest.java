// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package com.google.cloud.spanner.pgadapter;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeFalse;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Verifies that Dockerfiles, {@code spanner-pg-connector} launchers, samples, and benchmarks pass
 * {@code -XX:+IgnoreUnrecognizedVMOptions -XX:UseAVX=2} in multi-arch-safe order and remain
 * compatible with distroless container images.
 */
@RunWith(JUnit4.class)
public class StartupScriptsJvmOptionsTest {

  private static final String IGNORE_UNRECOGNIZED_FLAG = "-XX:+IgnoreUnrecognizedVMOptions";
  private static final String USE_AVX2_FLAG = "-XX:UseAVX=2";
  private static final String EXPECTED_ENV_LINE =
      "ENV JDK_JAVA_OPTIONS=\"-XX:+IgnoreUnrecognizedVMOptions -XX:UseAVX=2\"";
  private static final String EXPECTED_THICK_ENTRYPOINT =
      "ENTRYPOINT [\"/usr/bin/java\", \"-XX:+IgnoreUnrecognizedVMOptions\", \"-XX:UseAVX=2\","
          + " \"-jar\", \"/home/pgadapter/pgadapter.jar\"]";
  private static final String EXPECTED_DISTROLESS_ENTRYPOINT =
      "ENTRYPOINT [\"/usr/bin/java\", \"-XX:+IgnoreUnrecognizedVMOptions\", \"-XX:UseAVX=2\","
          + " \"-jar\", \"pgadapter.jar\"]";
  private static final String EXPECTED_EMULATOR_ENTRYPOINT =
      "ENTRYPOINT [\"/usr/bin/java\", \"-XX:+IgnoreUnrecognizedVMOptions\", \"-XX:UseAVX=2\","
          + " \"-cp\", \"/home/pgadapter/pgadapter.jar\","
          + " \"com.google.cloud.spanner.pgadapter.EmulatorServer\"]";

  @Rule public final TemporaryFolder tempFolder = new TemporaryFolder();

  /**
   * Creates an executable stub {@code java} script that records every received CLI argument (one
   * per line) to {@code capturedArgsFile} and exits cleanly.
   */
  private Path createRecordingJavaStub(Path binDir, Path capturedArgsFile) throws IOException {
    Files.createDirectories(binDir);
    Path javaStub = binDir.resolve("java");
    String script =
        "#!/bin/sh\n"
            + ": > \""
            + capturedArgsFile.toAbsolutePath()
            + "\"\n"
            + "for arg in \"$@\"; do\n"
            + "  printf '%s\\n' \"$arg\" >> \""
            + capturedArgsFile.toAbsolutePath()
            + "\"\n"
            + "done\n";
    Files.write(javaStub, script.getBytes(StandardCharsets.UTF_8));
    assertTrue("Failed to mark stub java executable", javaStub.toFile().setExecutable(true));
    return javaStub;
  }

  /**
   * Runs a launcher command with {@code stubBinDir} prepended to {@code PATH} and returns the exact
   * argument list received by the stub {@code java} binary.
   */
  private List<String> runLauncherWithJavaStub(
      Path stubBinDir, Path capturedArgsFile, String... cmd)
      throws IOException, InterruptedException {
    ProcessBuilder pb = new ProcessBuilder(cmd);
    String currentPath = pb.environment().getOrDefault("PATH", "/usr/bin:/bin");
    pb.environment().put("PATH", stubBinDir.toAbsolutePath() + File.pathSeparator + currentPath);
    Process process = pb.start();
    try {
      assertTrue(
          "Launcher timed out: " + Arrays.toString(cmd), process.waitFor(15, TimeUnit.SECONDS));
      assertEquals("Launcher exited with non-zero code", 0, process.exitValue());
    } finally {
      if (process.isAlive()) {
        process.destroyForcibly();
      }
    }
    return Files.readAllLines(capturedArgsFile, StandardCharsets.UTF_8);
  }

  @Test
  public void testDockerfilesUseDistrolessAndExcludeGatewayMain() throws IOException {
    assertFalse("build/startup.sh must be removed", Files.exists(Paths.get("build", "startup.sh")));
    assertFalse(
        "build/emulator/startup.sh must be removed",
        Files.exists(Paths.get("build", "emulator", "startup.sh")));

    String mossContent =
        new String(
            Files.readAllBytes(Paths.get("build", "Dockerfile_moss")), StandardCharsets.UTF_8);
    assertTrue(
        "build/Dockerfile_moss must pin gcr.io/distroless/java25-debian13:latest",
        mossContent.contains("FROM gcr.io/distroless/java25-debian13:latest@sha256:"));
    assertFalse(
        "build/Dockerfile_moss must keep UID 0 (no USER 65532)",
        mossContent.contains("USER 65532"));
    assertFalse(
        "build/Dockerfile_moss must not retain eclipse-temurin:25-jre-noble",
        mossContent.contains("eclipse-temurin:25-jre-noble"));
    assertFalse(
        "build/Dockerfile_moss must not reference startup.sh or /bin/bash",
        mossContent.contains("startup.sh") || mossContent.contains("/bin/bash"));
    assertTrue(
        "build/Dockerfile_moss must set WORKDIR /home/pgadapter",
        mossContent.contains("WORKDIR /home/pgadapter"));

    String distrolessContent =
        new String(
            Files.readAllBytes(Paths.get("build", "distroless", "Dockerfile_moss")),
            StandardCharsets.UTF_8);
    assertTrue(
        "build/distroless/Dockerfile_moss must remain on java25-debian13:nonroot",
        distrolessContent.contains("FROM gcr.io/distroless/java25-debian13:nonroot@sha256:"));
    assertTrue(
        "build/distroless/Dockerfile_moss must retain USER 65532",
        distrolessContent.contains("USER 65532"));

    Path emulatorPath = Paths.get("build", "emulator", "Dockerfile");
    String emulatorDockerfile =
        new String(Files.readAllBytes(emulatorPath), StandardCharsets.UTF_8);
    List<String> emulatorLines = Files.readAllLines(emulatorPath, StandardCharsets.UTF_8);
    assertTrue(
        "build/emulator/Dockerfile must keep default FROM gcr.io/cloud-spanner-pg-adapter/pgadapter",
        emulatorDockerfile.contains("FROM gcr.io/cloud-spanner-pg-adapter/pgadapter AS pgadapter"));
    assertTrue(
        "build/emulator/Dockerfile must copy emulator_main",
        emulatorDockerfile.contains("COPY --from=emulator /emulator_main /emulator/emulator_main"));
    assertTrue(
        "build/emulator/Dockerfile must copy licenses.txt.gz",
        emulatorDockerfile.contains(
            "COPY --from=emulator /licenses.txt.gz /emulator/licenses.txt.gz"));
    for (String line : emulatorLines) {
      assertFalse(
          "build/emulator/Dockerfile must not execute RUN instructions on distroless: " + line,
          line.trim().startsWith("RUN "));
    }
    assertFalse(
        "build/emulator/Dockerfile must not reference startup.sh or /bin/bash",
        emulatorDockerfile.contains("startup.sh") || emulatorDockerfile.contains("/bin/bash"));
    assertFalse(
        "build/emulator/Dockerfile must exclude gateway_main",
        emulatorDockerfile.contains("gateway_main"));
    assertTrue(
        "build/emulator/Dockerfile must expose 5432 and 9010 only",
        emulatorLines.contains("EXPOSE 5432 9010"));
    assertFalse(
        "build/emulator/Dockerfile must not expose REST port 9020",
        emulatorDockerfile.contains("9020"));
    assertTrue(
        "build/emulator/Dockerfile must set WORKDIR /home/pgadapter",
        emulatorDockerfile.contains("WORKDIR /home/pgadapter"));
  }

  @Test
  public void testPythonSamplesAndBenchmarkDockerfilesAreDistrolessCompatible() throws IOException {
    List<Path> pythonSamples =
        Arrays.asList(
            Paths.get("samples", "python", "connectorx", "pgadapter.py"),
            Paths.get("samples", "python", "django", "pgadapter.py"),
            Paths.get("samples", "python", "psycopg3", "pgadapter.py"),
            Paths.get("samples", "python", "sqlalchemy2-sample", "pgadapter.py"));
    for (Path sample : pythonSamples) {
      String content = new String(Files.readAllBytes(sample), StandardCharsets.UTF_8);
      assertFalse(
          sample + " must not invoke shell exec inside distroless container",
          content.contains("container.exec(\"sh"));
      assertTrue(
          sample + " must write credentials via tarfile + put_archive",
          content.contains("tarfile") && content.contains("put_archive"));
    }

    List<Path> benchmarkDockerfiles =
        Arrays.asList(
            Paths.get("benchmarks", "latency-comparison", "golang", "Dockerfile"),
            Paths.get("benchmarks", "latency-comparison", "nodejs", "Dockerfile"));
    for (Path benchmarkDockerfile : benchmarkDockerfiles) {
      String content = new String(Files.readAllBytes(benchmarkDockerfile), StandardCharsets.UTF_8);
      assertTrue(
          benchmarkDockerfile + " must alias pgadapter stage",
          content.contains("FROM gcr.io/cloud-spanner-pg-adapter/pgadapter AS pgadapter"));
      assertTrue(
          benchmarkDockerfile + " must use eclipse-temurin:25-jre-noble runtime stage",
          content.contains("FROM eclipse-temurin:25-jre-noble"));
      assertTrue(
          benchmarkDockerfile + " must copy /home/pgadapter from pgadapter stage",
          content.contains("COPY --from=pgadapter /home/pgadapter /home/pgadapter"));
    }
  }

  @Test
  public void testSpannerPgConnectorUnixLauncherPassesUseAvx2InOrder() throws Exception {
    assumeFalse(
        "Requires POSIX shell", System.getProperty("os.name", "").toLowerCase().contains("win"));

    Path bundleDir = tempFolder.newFolder("spgc").toPath();
    Path launcherCopy = bundleDir.resolve("spanner-pg-connector");
    Files.copy(
        Paths.get("spanner-pg-connector", "spanner-pg-connector"),
        launcherCopy,
        StandardCopyOption.REPLACE_EXISTING);
    assertTrue(launcherCopy.toFile().setExecutable(true));

    Path customJreBin = bundleDir.resolve("custom-jre").resolve("bin");
    Path captured = tempFolder.newFile("spgc_args.txt").toPath();
    createRecordingJavaStub(customJreBin, captured);

    List<String> args =
        runLauncherWithJavaStub(
            customJreBin, captured, "/bin/sh", launcherCopy.toString(), "psql", "-d", "my-db");

    assertEquals(IGNORE_UNRECOGNIZED_FLAG, args.get(0));
    assertEquals(USE_AVX2_FLAG, args.get(1));
    int mainClassIdx = args.indexOf("com.google.cloud.spanner.pgadapter.SpannerPGConnector");
    assertTrue("Main class must follow JVM options", mainClassIdx > 1);
    assertEquals(Arrays.asList("psql", "-d", "my-db"), args.subList(mainClassIdx + 1, args.size()));
  }

  @Test
  public void testSpannerPgConnectorWindowsLauncherPassesUseAvx2InOrder() throws IOException {
    String cmdContent =
        new String(
            Files.readAllBytes(Paths.get("spanner-pg-connector", "spanner-pg-connector.cmd")),
            StandardCharsets.UTF_8);
    assertTrue(
        "Windows spanner-pg-connector.cmd must pass IgnoreUnrecognizedVMOptions before UseAVX=2",
        cmdContent.contains(
            "%JAVA_CMD% -XX:+IgnoreUnrecognizedVMOptions -XX:UseAVX=2"
                + " --enable-native-access=ALL-UNNAMED"));
  }

  @Test
  public void testDockerfilesConfigureUseAvx2DefenseInDepth() throws IOException {
    List<Path> dockerfiles =
        Arrays.asList(
            Paths.get("build", "Dockerfile_moss"),
            Paths.get("build", "distroless", "Dockerfile_moss"),
            Paths.get("build", "emulator", "Dockerfile"));

    for (Path dockerfile : dockerfiles) {
      String content = new String(Files.readAllBytes(dockerfile), StandardCharsets.UTF_8);
      int lastFromIdx = content.lastIndexOf("FROM ");
      assertTrue("Missing FROM in " + dockerfile, lastFromIdx >= 0);
      String releaseStage = content.substring(lastFromIdx);
      assertTrue(
          dockerfile + " release stage must set " + EXPECTED_ENV_LINE,
          releaseStage.contains(EXPECTED_ENV_LINE));
    }

    String thickContent =
        new String(
            Files.readAllBytes(Paths.get("build", "Dockerfile_moss")), StandardCharsets.UTF_8);
    assertTrue(
        "build/Dockerfile_moss must set " + EXPECTED_THICK_ENTRYPOINT,
        thickContent.contains(EXPECTED_THICK_ENTRYPOINT));

    Path distrolessDockerfile = Paths.get("build", "distroless", "Dockerfile_moss");
    String distrolessContent =
        new String(Files.readAllBytes(distrolessDockerfile), StandardCharsets.UTF_8);
    assertTrue(
        distrolessDockerfile + " must set " + EXPECTED_DISTROLESS_ENTRYPOINT,
        distrolessContent.contains(EXPECTED_DISTROLESS_ENTRYPOINT));

    String emulatorContent =
        new String(
            Files.readAllBytes(Paths.get("build", "emulator", "Dockerfile")),
            StandardCharsets.UTF_8);
    assertTrue(
        "build/emulator/Dockerfile must set " + EXPECTED_EMULATOR_ENTRYPOINT,
        emulatorContent.contains(EXPECTED_EMULATOR_ENTRYPOINT));
  }

  @Test
  public void testSampleAndBenchmarkJavaLaunchersPassUseAvx2() throws IOException {
    String cloudRunDockerfile =
        new String(
            Files.readAllBytes(Paths.get("samples", "java", "cloud-run", "Dockerfile")),
            StandardCharsets.UTF_8);
    assertTrue(
        "samples/java/cloud-run/Dockerfile CMD must pass IgnoreUnrecognizedVMOptions before UseAVX=2",
        cloudRunDockerfile.contains(
            "CMD [\"java\", \"-XX:+IgnoreUnrecognizedVMOptions\", \"-XX:UseAVX=2\","));

    for (Path benchmarkScript :
        Arrays.asList(
            Paths.get("benchmarks", "latency-comparison", "golang", "startup.sh"),
            Paths.get("benchmarks", "latency-comparison", "nodejs", "startup.sh"),
            Paths.get("benchmarks", "ycsb", "run.sh"))) {
      String content = new String(Files.readAllBytes(benchmarkScript), StandardCharsets.UTF_8);
      assertTrue(
          benchmarkScript + " must pass -XX:+IgnoreUnrecognizedVMOptions -XX:UseAVX=2 to java",
          content.contains("java -XX:+IgnoreUnrecognizedVMOptions -XX:UseAVX=2 "));
    }
  }
}
