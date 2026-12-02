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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeFalse;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.PrintStream;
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
import java.util.concurrent.atomic.AtomicReference;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Verifies container argument normalization, {@link EmulatorLauncher}, {@code spanner-pg-connector}
 * launchers, and Dockerfile base-image / {@code jlink} / JVM option invariants.
 */
@RunWith(JUnit4.class)
public class StartupScriptsJvmOptionsTest {

  private static final String IGNORE_UNRECOGNIZED_FLAG = "-XX:+IgnoreUnrecognizedVMOptions";
  private static final String USE_AVX2_FLAG = "-XX:UseAVX=2";
  private static final String EXPECTED_ENV_LINE =
      "ENV JDK_JAVA_OPTIONS=\"-XX:+IgnoreUnrecognizedVMOptions -XX:UseAVX=2\"";
  private static final String EXPECTED_PGADAPTER_ENTRYPOINT =
      "ENTRYPOINT [\"/opt/jre/bin/java\", \"-XX:+IgnoreUnrecognizedVMOptions\", \"-XX:UseAVX=2\","
          + " \"-jar\", \"pgadapter.jar\"]";
  private static final String EXPECTED_EMULATOR_ENTRYPOINT =
      "ENTRYPOINT [\"/opt/jre/bin/java\", \"-XX:+IgnoreUnrecognizedVMOptions\", \"-XX:UseAVX=2\","
          + " \"-cp\", \"pgadapter.jar:lib/*\","
          + " \"com.google.cloud.spanner.pgadapter.EmulatorLauncher\"]";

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
   * Creates an executable stub {@code emulator_main} script that records every received CLI
   * argument before executing {@code behaviorScript}.
   */
  private Path createEmulatorStub(
      Path binDir, String name, Path capturedArgsFile, String behaviorScript) throws IOException {
    Files.createDirectories(binDir);
    Path stub = binDir.resolve(name);
    String script =
        "#!/bin/sh\n"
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

  /**
   * Runs a launcher command with {@code stubBinDir} prepended to {@code PATH} and returns the exact
   * argument list received by the stub {@code java} binary.
   */
  private List<String> runLauncherWithJavaStub(
      Path stubBinDir, Path capturedArgsFile, String... cmd)
      throws IOException, InterruptedException {
    ProcessBuilder processBuilder = new ProcessBuilder(cmd);
    String currentPath = processBuilder.environment().getOrDefault("PATH", "/usr/bin:/bin");
    processBuilder
        .environment()
        .put("PATH", stubBinDir.toAbsolutePath() + File.pathSeparator + currentPath);
    Process process = processBuilder.start();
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
  public void testServerProcessContainerArgsSplitsCombinedFlagsAndAppliesSystemProperties() {
    String propertyKey = "pgadapter.test.container.arg.prop";
    String flagKey = "pgadapter.test.container.arg.flag";
    System.clearProperty(propertyKey);
    System.clearProperty(flagKey);
    try {
      String[] processed =
          Server.processContainerArgs(
              new String[] {
                "-D" + propertyKey + "=enabled",
                "-D" + flagKey,
                "-dir /sockets",
                "-r autoConfigEmulator=true -c \"\" -x",
                "-cmd",
                "psql -Dignored=true -d mydb",
                "--server-version=14.1 (PGAdapter)"
              });

      assertEquals("enabled", System.getProperty(propertyKey));
      assertEquals("", System.getProperty(flagKey));
      assertArrayEquals(
          new String[] {
            "-dir",
            "/sockets",
            "-r",
            "autoConfigEmulator=true",
            "-c",
            "",
            "-x",
            "-cmd",
            "psql -Dignored=true -d mydb",
            "--server-version=14.1 (PGAdapter)"
          },
          processed);
      assertNull(System.getProperty("ignored"));
    } finally {
      System.clearProperty(propertyKey);
      System.clearProperty(flagKey);
    }
  }

  @Test
  public void testEmulatorLauncherPassesMaxDatabasesAndWaitsForReadyMessage() throws Exception {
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
    for (int index = 0; index < envValues.length; index++) {
      String maxDatabasesValue = envValues[index];
      Path binDir = tempFolder.newFolder("emu_bin_" + index).toPath();
      Path capturedEmulatorArgs = tempFolder.newFile("emu_args_" + index + ".txt").toPath();
      Path emulatorStub =
          createEmulatorStub(
              binDir, "emulator_main_stub", capturedEmulatorArgs, validatingBehavior);

      Map<String, String> environment = new HashMap<>();
      environment.put(EmulatorLauncher.MAX_DATABASES_ENV_VAR, maxDatabasesValue);
      ByteArrayOutputStream outBytes = new ByteArrayOutputStream();
      ByteArrayOutputStream errBytes = new ByteArrayOutputStream();
      AtomicReference<String[]> capturedPgAdapterArgs = new AtomicReference<>();

      Process process =
          EmulatorLauncher.launch(
              emulatorStub.toAbsolutePath().toString(),
              environment,
              5L,
              TimeUnit.SECONDS,
              new PrintStream(outBytes, true, "UTF-8"),
              new PrintStream(errBytes, true, "UTF-8"),
              capturedPgAdapterArgs::set,
              new String[] {"-Dcustom.property=enabled", "-d test-db"});
      try {
        assertArrayEquals(
            new String[] {
              "-p",
              "emulator-project",
              "-i",
              "test-instance",
              "-r",
              "autoConfigEmulator=true",
              "-c",
              "",
              "-x",
              "-Dcustom.property=enabled",
              "-d test-db"
            },
            capturedPgAdapterArgs.get());

        List<String> emulatorArgs =
            Files.readAllLines(capturedEmulatorArgs, StandardCharsets.UTF_8);
        String outText = new String(outBytes.toByteArray(), StandardCharsets.UTF_8);
        String errText = new String(errBytes.toByteArray(), StandardCharsets.UTF_8);
        if (maxDatabasesValue == null || maxDatabasesValue.isEmpty()) {
          assertEquals(Collections.singletonList(EmulatorLauncher.HOST_PORT_FLAG), emulatorArgs);
          assertTrue(outText.contains("The Spanner emulator is running"));
        } else if ("200".equals(maxDatabasesValue)) {
          assertEquals(
              Arrays.asList(
                  EmulatorLauncher.HOST_PORT_FLAG, "--override_max_databases_per_instance=200"),
              emulatorArgs);
          assertTrue(outText.contains("The Spanner emulator is running"));
        } else {
          assertEquals(
              Arrays.asList(
                  EmulatorLauncher.HOST_PORT_FLAG, "--override_max_databases_per_instance=abc"),
              emulatorArgs);
          assertTrue(errText.contains("The Spanner emulator stopped before it had started."));
          assertTrue(errText.contains("Starting PGAdapter without a running Spanner emulator."));
        }
      } finally {
        if (process != null && process.isAlive()) {
          process.destroyForcibly();
        }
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
    int mainClassIndex = args.indexOf("com.google.cloud.spanner.pgadapter.SpannerPGConnector");
    assertTrue("Main class must follow JVM options", mainClassIndex > 1);
    assertEquals(
        Arrays.asList("psql", "-d", "my-db"), args.subList(mainClassIndex + 1, args.size()));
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
  public void testDockerfilesUseDistrolessJlinkAndExcludeGatewayMain() throws IOException {
    List<Path> pgadapterDockerfiles =
        Arrays.asList(
            Paths.get("build", "Dockerfile"),
            Paths.get("build", "Dockerfile_moss"),
            Paths.get("build", "distroless", "Dockerfile"),
            Paths.get("build", "distroless", "Dockerfile_moss"));

    for (Path dockerfile : pgadapterDockerfiles) {
      String content = new String(Files.readAllBytes(dockerfile), StandardCharsets.UTF_8);
      assertTrue(dockerfile + " must run jlink", content.contains("RUN jlink"));
      assertFalse(
          dockerfile + " must exclude java.desktop from jlink modules",
          content.contains("--add-modules") && content.contains("java.desktop,"));
      int lastFromIndex = content.lastIndexOf("FROM ");
      assertTrue("Missing FROM in " + dockerfile, lastFromIndex >= 0);
      String releaseStage = content.substring(lastFromIndex);
      assertTrue(
          dockerfile + " release stage must use gcr.io/distroless/base-nossl-debian13",
          releaseStage.contains("gcr.io/distroless/base-nossl-debian13"));
      assertTrue(
          dockerfile + " release stage must set " + EXPECTED_ENV_LINE,
          releaseStage.contains(EXPECTED_ENV_LINE));
      assertTrue(
          dockerfile + " must set " + EXPECTED_PGADAPTER_ENTRYPOINT,
          releaseStage.contains(EXPECTED_PGADAPTER_ENTRYPOINT));
    }

    String emulatorDockerfile =
        new String(
            Files.readAllBytes(Paths.get("build", "emulator", "Dockerfile")),
            StandardCharsets.UTF_8);
    assertTrue(
        "build/emulator/Dockerfile must use gcr.io/distroless/cc-debian13:latest",
        emulatorDockerfile.contains("FROM gcr.io/distroless/cc-debian13:latest"));
    assertTrue(
        "build/emulator/Dockerfile must set " + EXPECTED_ENV_LINE,
        emulatorDockerfile.contains(EXPECTED_ENV_LINE));
    assertTrue(
        "build/emulator/Dockerfile must set " + EXPECTED_EMULATOR_ENTRYPOINT,
        emulatorDockerfile.contains(EXPECTED_EMULATOR_ENTRYPOINT));
    assertFalse(
        "build/emulator/Dockerfile must exclude gateway_main",
        emulatorDockerfile.contains("gateway_main"));
    assertFalse(
        "build/emulator/Dockerfile must not expose REST port 9020",
        emulatorDockerfile.contains("9020"));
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
