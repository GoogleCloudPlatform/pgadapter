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
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Verifies that container startup scripts, Dockerfiles, and {@code spanner-pg-connector} launchers
 * pass {@code -XX:+IgnoreUnrecognizedVMOptions -XX:UseAVX=2} in multi-arch-safe order while
 * preserving shell word-splitting invariants relied upon by Cloud Run and GKE manifests.
 */
@RunWith(JUnit4.class)
public class StartupScriptsJvmOptionsTest {

  private static final String IGNORE_UNRECOGNIZED_FLAG = "-XX:+IgnoreUnrecognizedVMOptions";
  private static final String USE_AVX2_FLAG = "-XX:UseAVX=2";
  private static final String EXPECTED_ENV_LINE =
      "ENV JDK_JAVA_OPTIONS=\"-XX:+IgnoreUnrecognizedVMOptions -XX:UseAVX=2\"";
  private static final String EXPECTED_DISTROLESS_ENTRYPOINT =
      "ENTRYPOINT [\"/usr/bin/java\", \"-XX:+IgnoreUnrecognizedVMOptions\", \"-XX:UseAVX=2\","
          + " \"-jar\", \"pgadapter.jar\"]";

  @Rule public final TemporaryFolder tempFolder = new TemporaryFolder();

  /**
   * Creates an executable stub {@code java} script that records every received CLI argument (one
   * per line) to {@code capturedArgsFile}, optionally records {@code JDK_JAVA_OPTIONS} to {@code
   * capturedJdkOptionsFile}, and exits cleanly.
   */
  private Path createRecordingJavaStub(
      Path binDir, Path capturedArgsFile, Path capturedJdkOptionsFile) throws IOException {
    Files.createDirectories(binDir);
    Path javaStub = binDir.resolve("java");
    StringBuilder script = new StringBuilder();
    script.append("#!/bin/sh\n");
    script.append(": > \"").append(capturedArgsFile.toAbsolutePath()).append("\"\n");
    script.append("for arg in \"$@\"; do\n");
    script
        .append("  printf '%s\\n' \"$arg\" >> \"")
        .append(capturedArgsFile.toAbsolutePath())
        .append("\"\n");
    script.append("done\n");
    if (capturedJdkOptionsFile != null) {
      script
          .append("printf '%s' \"${JDK_JAVA_OPTIONS:-}\" > \"")
          .append(capturedJdkOptionsFile.toAbsolutePath())
          .append("\"\n");
    }
    Files.write(javaStub, script.toString().getBytes(StandardCharsets.UTF_8));
    assertTrue("Failed to mark stub java executable", javaStub.toFile().setExecutable(true));
    return javaStub;
  }

  private Path createRecordingJavaStub(Path binDir, Path capturedArgsFile) throws IOException {
    return createRecordingJavaStub(binDir, capturedArgsFile, null);
  }

  /**
   * Creates an executable stub {@code emulator_main} script that records its PID and every received
   * CLI argument before running {@code behaviorScript}.
   */
  private Path createEmulatorStub(
      Path binDir, String name, Path capturedArgsFile, Path pidFile, String behaviorScript)
      throws IOException {
    Files.createDirectories(binDir);
    Path stub = binDir.resolve(name);
    String script =
        "#!/bin/sh\n"
            + "printf '%s\\n' \"$$\" > \""
            + pidFile.toAbsolutePath()
            + "\"\n"
            + ": > \""
            + capturedArgsFile.toAbsolutePath()
            + "\"\n"
            + "for arg in \"$@\"; do\n"
            + "  printf '%s\\n' \"$arg\" >> \""
            + capturedArgsFile.toAbsolutePath()
            + "\"\n"
            + "done\n"
            + behaviorScript
            + "\n";
    Files.write(stub, script.getBytes(StandardCharsets.UTF_8));
    assertTrue("Failed to mark stub emulator executable", stub.toFile().setExecutable(true));
    return stub;
  }

  /** Forcibly terminates any background stub process whose PID was written to {@code pidFile}. */
  private void killRecordedPid(Path pidFile) {
    if (pidFile == null || !Files.exists(pidFile)) {
      return;
    }
    try {
      String raw = new String(Files.readAllBytes(pidFile), StandardCharsets.UTF_8).trim();
      if (!raw.matches("^[0-9]+$")) {
        return;
      }
      Process kill =
          new ProcessBuilder("/bin/sh", "-c", "kill -9 " + raw + " 2>/dev/null || true").start();
      kill.waitFor(5, TimeUnit.SECONDS);
    } catch (IOException | InterruptedException e) {
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /**
   * Copies {@code build/emulator/startup.sh} to a temp file with the hard-coded {@code
   * /emulator/emulator_main} path replaced by {@code emulatorStub} for hermetic host testing.
   */
  private Path copyEmulatorStartupScriptWithBinary(Path emulatorStub, String fileName)
      throws IOException {
    String original =
        new String(
            Files.readAllBytes(Paths.get("build", "emulator", "startup.sh")),
            StandardCharsets.UTF_8);
    String rewritten =
        original.replace("/emulator/emulator_main", emulatorStub.toAbsolutePath().toString());
    assertFalse(
        "build/emulator/startup.sh must invoke /emulator/emulator_main",
        original.equals(rewritten));
    Path copy = tempFolder.newFile(fileName).toPath();
    Files.write(copy, rewritten.getBytes(StandardCharsets.UTF_8));
    return copy;
  }

  /**
   * Runs a launcher command with {@code stubBinDir} prepended to {@code PATH} and returns the exact
   * argument list received by the stub {@code java} binary.
   */
  private List<String> runLauncherWithJavaStub(
      Path stubBinDir, Path capturedArgsFile, String... cmd)
      throws IOException, InterruptedException {
    return runLauncherWithJavaStub(
        stubBinDir, capturedArgsFile, Collections.<String, String>emptyMap(), null, cmd);
  }

  /**
   * Runs a launcher command with {@code stubBinDir} prepended to {@code PATH}, applies {@code
   * extraEnv} (removing keys mapped to {@code null}), redirects stdout/stderr to {@code outputFile}
   * when provided so background children cannot block EOF on a pipe, and returns the exact argument
   * list received by the stub {@code java} binary.
   */
  private List<String> runLauncherWithJavaStub(
      Path stubBinDir,
      Path capturedArgsFile,
      Map<String, String> extraEnv,
      Path outputFile,
      String... cmd)
      throws IOException, InterruptedException {
    ProcessBuilder pb = new ProcessBuilder(cmd);
    String currentPath = pb.environment().getOrDefault("PATH", "/usr/bin:/bin");
    pb.environment().put("PATH", stubBinDir.toAbsolutePath() + File.pathSeparator + currentPath);
    for (Map.Entry<String, String> entry : extraEnv.entrySet()) {
      if (entry.getValue() == null) {
        pb.environment().remove(entry.getKey());
      } else {
        pb.environment().put(entry.getKey(), entry.getValue());
      }
    }
    if (outputFile != null) {
      pb.redirectOutput(outputFile.toFile());
      pb.redirectErrorStream(true);
    }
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
  public void testBuildStartupScriptPassesUseAvx2AndPreservesWordSplitting() throws Exception {
    assumeFalse(
        "Requires POSIX shell", System.getProperty("os.name", "").toLowerCase().contains("win"));

    Path binDir = tempFolder.newFolder("bin").toPath();
    Path captured = tempFolder.newFile("startup_args.txt").toPath();
    Path capturedJdkOptions = tempFolder.newFile("startup_jdk_opts.txt").toPath();
    Path outputFile = tempFolder.newFile("startup_out.txt").toPath();
    createRecordingJavaStub(binDir, captured, capturedJdkOptions);

    Map<String, String> env = Collections.singletonMap("JDK_JAVA_OPTIONS", "-Xmx384m -Xms384m");
    // Cloud Run and GKE sidecar manifests pass combined "-dir /sockets" strings as single argv
    // elements and rely on startup.sh word-splitting them before exec.
    List<String> args =
        runLauncherWithJavaStub(
            binDir,
            captured,
            env,
            outputFile,
            "/bin/bash",
            Paths.get("build", "startup.sh").toAbsolutePath().toString(),
            "-Djavax.net.ssl.keyStore=/etc/ssl/keystore.jks",
            "-dir /sockets",
            "-x");

    assertEquals(
        Arrays.asList(
            IGNORE_UNRECOGNIZED_FLAG,
            USE_AVX2_FLAG,
            "-Djavax.net.ssl.keyStore=/etc/ssl/keystore.jks",
            "-jar",
            "pgadapter.jar",
            "-dir",
            "/sockets",
            "-x"),
        args);
    assertEquals(
        "-Xmx384m -Xms384m",
        new String(Files.readAllBytes(capturedJdkOptions), StandardCharsets.UTF_8));
  }

  @Test
  public void testEmulatorStartupScriptPassesUseAvx2AndPreservesWordSplitting() throws Exception {
    assumeFalse(
        "Requires POSIX shell", System.getProperty("os.name", "").toLowerCase().contains("win"));

    Path binDir = tempFolder.newFolder("emulator_bin").toPath();
    Path capturedJavaArgs = tempFolder.newFile("emulator_java_args.txt").toPath();
    Path capturedEmulatorArgs = tempFolder.newFile("emulator_args.txt").toPath();
    Path emulatorPidFile = tempFolder.newFile("emulator_pid.txt").toPath();
    Path outputFile = tempFolder.newFile("emulator_out.txt").toPath();
    createRecordingJavaStub(binDir, capturedJavaArgs);
    Path emulatorStub =
        createEmulatorStub(
            binDir,
            "emulator_main_stub",
            capturedEmulatorArgs,
            emulatorPidFile,
            "printf '%s\\n' 'Cloud Spanner Emulator running.' >&2\nexec sleep 5");

    Path startupCopy =
        copyEmulatorStartupScriptWithBinary(emulatorStub, "emulator_startup_copy.sh");
    Map<String, String> env = new HashMap<String, String>();
    env.put("MAX_DATABASES_PER_INSTANCE", null);

    try {
      List<String> args =
          runLauncherWithJavaStub(
              binDir,
              capturedJavaArgs,
              env,
              outputFile,
              "/bin/bash",
              startupCopy.toAbsolutePath().toString(),
              "-Dcustom.property=enabled",
              "-d test-db");

      int ignoreIdx = args.indexOf(IGNORE_UNRECOGNIZED_FLAG);
      int avxIdx = args.indexOf(USE_AVX2_FLAG);
      int sysPropIdx = args.indexOf("-Dcustom.property=enabled");
      int jarIdx = args.indexOf("-jar");
      assertEquals("IgnoreUnrecognizedVMOptions must be first JVM flag", 0, ignoreIdx);
      assertEquals("UseAVX=2 must immediately follow IgnoreUnrecognizedVMOptions", 1, avxIdx);
      assertTrue("System property must precede -jar", sysPropIdx > avxIdx && sysPropIdx < jarIdx);
      assertEquals("pgadapter.jar", args.get(jarIdx + 1));
      assertEquals("-d", args.get(args.size() - 2));
      assertEquals("test-db", args.get(args.size() - 1));

      List<String> emulatorArgs = Files.readAllLines(capturedEmulatorArgs, StandardCharsets.UTF_8);
      assertEquals(Collections.singletonList("--host_port=0.0.0.0:9010"), emulatorArgs);

      String output = new String(Files.readAllBytes(outputFile), StandardCharsets.UTF_8);
      assertTrue(
          "Expected ready confirmation in output: " + output,
          output.contains("The Spanner emulator is running"));
      assertFalse(
          "Unexpected timeout message in output: " + output,
          output.contains("did not start within"));
    } finally {
      killRecordedPid(emulatorPidFile);
    }
  }

  @Test
  public void testDockerfilesUseUbi10MinimalAndExcludeGatewayMain() throws IOException {
    List<String> mossLines =
        Files.readAllLines(Paths.get("build", "Dockerfile_moss"), StandardCharsets.UTF_8);
    assertTrue(
        "build/Dockerfile_moss must declare #eclipse-temurin:25-jre-ubi10-minimal",
        mossLines.contains("#eclipse-temurin:25-jre-ubi10-minimal"));
    assertFalse(
        "build/Dockerfile_moss must not retain #eclipse-temurin:25-jre",
        mossLines.contains("#eclipse-temurin:25-jre"));
    String mossContent =
        new String(
            Files.readAllBytes(Paths.get("build", "Dockerfile_moss")), StandardCharsets.UTF_8);
    assertTrue(
        "build/Dockerfile_moss must pin eclipse-temurin digest from docker-3p-trusted",
        mossContent.contains(
            "FROM us-docker.pkg.dev/artifact-foundry-prod/docker-3p-trusted/eclipse-temurin@sha256:"));

    List<String> dockerLines =
        Files.readAllLines(Paths.get("build", "Dockerfile"), StandardCharsets.UTF_8);
    assertTrue(
        "build/Dockerfile must use FROM eclipse-temurin:25-jre-ubi10-minimal",
        dockerLines.contains("FROM eclipse-temurin:25-jre-ubi10-minimal"));

    String emulatorDockerfile =
        new String(
            Files.readAllBytes(Paths.get("build", "emulator", "Dockerfile")),
            StandardCharsets.UTF_8);
    assertTrue(
        "build/emulator/Dockerfile must copy emulator_main",
        emulatorDockerfile.contains("COPY --from=emulator /emulator_main /emulator/emulator_main"));
    assertTrue(
        "build/emulator/Dockerfile must copy licenses.txt.gz",
        emulatorDockerfile.contains(
            "COPY --from=emulator /licenses.txt.gz /emulator/licenses.txt.gz"));
    assertTrue(
        "build/emulator/Dockerfile must chmod emulator_main",
        emulatorDockerfile.contains("RUN chmod u+x /emulator/emulator_main"));
    assertFalse(
        "build/emulator/Dockerfile must exclude gateway_main",
        emulatorDockerfile.contains("gateway_main"));
    List<String> emulatorLines =
        Files.readAllLines(Paths.get("build", "emulator", "Dockerfile"), StandardCharsets.UTF_8);
    assertTrue(
        "build/emulator/Dockerfile must expose 5432 and 9010 only",
        emulatorLines.contains("EXPOSE 5432 9010"));
    assertFalse(
        "build/emulator/Dockerfile must not expose REST port 9020",
        emulatorDockerfile.contains("9020"));
  }

  @Test
  public void testEmulatorStartupScriptMaxDatabasesEnvStates() throws Exception {
    assumeFalse(
        "Requires POSIX shell", System.getProperty("os.name", "").toLowerCase().contains("win"));

    String validatingBehavior =
        "for arg in \"$@\"; do\n"
            + "  case \"$arg\" in\n"
            + "    --override_max_databases_per_instance=*)\n"
            + "      val=\"${arg#--override_max_databases_per_instance=}\"\n"
            + "      case \"$val\" in\n"
            + "        ''|*[!0-9]*)\n"
            + "          printf \"ERROR: Illegal value '%s'\\n\" \"$val\" >&2\n"
            + "          exit 1\n"
            + "          ;;\n"
            + "      esac\n"
            + "      ;;\n"
            + "  esac\n"
            + "done\n"
            + "printf '%s\\n' 'Cloud Spanner Emulator running.' >&2\n"
            + "exec sleep 5";

    String[] envValues = new String[] {null, "", "200", "abc"};
    for (int i = 0; i < envValues.length; i++) {
      String maxDbVal = envValues[i];
      Path binDir = tempFolder.newFolder("maxdb_bin_" + i).toPath();
      Path capturedJavaArgs = tempFolder.newFile("maxdb_java_" + i + ".txt").toPath();
      Path capturedEmulatorArgs = tempFolder.newFile("maxdb_emu_" + i + ".txt").toPath();
      Path pidFile = tempFolder.newFile("maxdb_pid_" + i + ".txt").toPath();
      Path outputFile = tempFolder.newFile("maxdb_out_" + i + ".txt").toPath();
      createRecordingJavaStub(binDir, capturedJavaArgs);
      Path emulatorStub =
          createEmulatorStub(
              binDir, "emulator_main_stub", capturedEmulatorArgs, pidFile, validatingBehavior);

      Path startupCopy =
          copyEmulatorStartupScriptWithBinary(emulatorStub, "emulator_startup_maxdb_" + i + ".sh");
      Map<String, String> env = new HashMap<String, String>();
      env.put("MAX_DATABASES_PER_INSTANCE", maxDbVal);

      try {
        List<String> javaArgs =
            runLauncherWithJavaStub(
                binDir,
                capturedJavaArgs,
                env,
                outputFile,
                "/bin/bash",
                startupCopy.toAbsolutePath().toString());
        assertTrue(
            "PGAdapter must still start for MAX_DATABASES_PER_INSTANCE=" + maxDbVal,
            javaArgs.contains("pgadapter.jar"));

        List<String> emulatorArgs =
            Files.readAllLines(capturedEmulatorArgs, StandardCharsets.UTF_8);
        String output = new String(Files.readAllBytes(outputFile), StandardCharsets.UTF_8);
        if (maxDbVal == null || maxDbVal.isEmpty()) {
          assertEquals(Collections.singletonList("--host_port=0.0.0.0:9010"), emulatorArgs);
          assertTrue(output.contains("The Spanner emulator is running"));
        } else if ("200".equals(maxDbVal)) {
          assertEquals(
              Arrays.asList(
                  "--host_port=0.0.0.0:9010", "--override_max_databases_per_instance=200"),
              emulatorArgs);
          assertTrue(output.contains("The Spanner emulator is running"));
        } else {
          assertEquals(
              Arrays.asList(
                  "--host_port=0.0.0.0:9010", "--override_max_databases_per_instance=abc"),
              emulatorArgs);
          assertTrue(
              "Expected early-stop message in output: " + output,
              output.contains("The Spanner emulator stopped before it had started."));
          assertTrue(
              "Expected fallback start message in output: " + output,
              output.contains("Starting PGAdapter without a running Spanner emulator."));
        }
      } finally {
        killRecordedPid(pidFile);
      }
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
            Paths.get("build", "Dockerfile"),
            Paths.get("build", "Dockerfile_moss"),
            Paths.get("build", "distroless", "Dockerfile"),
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

    for (Path distrolessDockerfile :
        Arrays.asList(
            Paths.get("build", "distroless", "Dockerfile"),
            Paths.get("build", "distroless", "Dockerfile_moss"))) {
      String content = new String(Files.readAllBytes(distrolessDockerfile), StandardCharsets.UTF_8);
      assertTrue(
          distrolessDockerfile + " must set " + EXPECTED_DISTROLESS_ENTRYPOINT,
          content.contains(EXPECTED_DISTROLESS_ENTRYPOINT));
    }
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
