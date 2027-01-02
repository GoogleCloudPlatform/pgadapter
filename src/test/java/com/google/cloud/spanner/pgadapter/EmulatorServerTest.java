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
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeFalse;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.base.Stopwatch;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for {@link EmulatorServer}. */
@RunWith(JUnit4.class)
public class EmulatorServerTest {

  private static final String[] EXPECTED_DEFAULT_ARGS =
      new String[] {
        "-p",
        "emulator-project",
        "-i",
        "test-instance",
        "-r",
        "autoConfigEmulator=true",
        "-c",
        "",
        "-x"
      };

  @Rule public final TemporaryFolder tempFolder = new TemporaryFolder();

  private static boolean isWindows() {
    return System.getProperty("os.name", "").toLowerCase().contains("win");
  }

  private Path createEmulatorStub(
      String name, Path capturedArgsFile, Path pidFile, String behaviorScript) throws IOException {
    Path stub = tempFolder.newFile(name).toPath();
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
      kill.waitFor(5L, TimeUnit.SECONDS);
    } catch (IOException | InterruptedException ignored) {
      // Best-effort cleanup of the background emulator stub; failures must not mask test results.
    }
  }

  @Test
  public void testRunPrependsDefaultsAndForwardsCustomArgs() throws Exception {
    assumeFalse("Requires POSIX shell", isWindows());

    Path argsFile1 = tempFolder.newFile("emu_args_1.txt").toPath();
    Path pidFile1 = tempFolder.newFile("emu_pid_1.txt").toPath();
    Path stub1 =
        createEmulatorStub(
            "emu_stub_1.sh",
            argsFile1,
            pidFile1,
            "printf '%s\\n' 'Cloud Spanner Emulator running.' >&2\nexec sleep 5");

    Path argsFile2 = tempFolder.newFile("emu_args_2.txt").toPath();
    Path pidFile2 = tempFolder.newFile("emu_pid_2.txt").toPath();
    Path stub2 =
        createEmulatorStub(
            "emu_stub_2.sh",
            argsFile2,
            pidFile2,
            "printf '%s\\n' 'Cloud Spanner Emulator running.' >&2\nexec sleep 5");

    String originalProp = System.getProperty("emulator.test.prop");
    try {
      AtomicReference<String[]> capturedEmpty = new AtomicReference<>();
      ByteArrayOutputStream out1 = new ByteArrayOutputStream();
      assertEquals(
          0,
          EmulatorServer.run(
              new String[0],
              stub1.toAbsolutePath().toString(),
              null,
              5_000L,
              new PrintStream(out1),
              args -> {
                capturedEmpty.set(args);
                return 0;
              }));
      assertArrayEquals(EXPECTED_DEFAULT_ARGS, capturedEmpty.get());

      AtomicReference<String[]> capturedCustom = new AtomicReference<>();
      ByteArrayOutputStream out2 = new ByteArrayOutputStream();
      assertEquals(
          0,
          EmulatorServer.run(
              new String[] {"-p custom", "-d db", "-Demulator.test.prop=1"},
              stub2.toAbsolutePath().toString(),
              null,
              5_000L,
              new PrintStream(out2),
              args -> {
                capturedCustom.set(args);
                return 0;
              }));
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
            "-p custom",
            "-d db",
            "-Demulator.test.prop=1"
          },
          capturedCustom.get());

      String[] preprocessed = Server.preprocessArgs(capturedCustom.get());
      assertEquals("1", System.getProperty("emulator.test.prop"));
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
            "-p",
            "custom",
            "-d",
            "db"
          },
          preprocessed);
    } finally {
      if (originalProp == null) {
        System.clearProperty("emulator.test.prop");
      } else {
        System.setProperty("emulator.test.prop", originalProp);
      }
      killRecordedPid(pidFile1);
      killRecordedPid(pidFile2);
    }
  }

  @Test
  public void testRunHandlesMaxDatabasesPerInstanceEnvStates() throws Exception {
    assumeFalse("Requires POSIX shell", isWindows());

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
      Path capturedArgs = tempFolder.newFile("maxdb_args_" + i + ".txt").toPath();
      Path pidFile = tempFolder.newFile("maxdb_pid_" + i + ".txt").toPath();
      Path stub =
          createEmulatorStub("maxdb_stub_" + i + ".sh", capturedArgs, pidFile, validatingBehavior);

      AtomicBoolean serverInvoked = new AtomicBoolean(false);
      ByteArrayOutputStream outStream = new ByteArrayOutputStream();
      try {
        int exitCode =
            EmulatorServer.run(
                new String[0],
                stub.toAbsolutePath().toString(),
                maxDbVal,
                5_000L,
                new PrintStream(outStream),
                args -> {
                  serverInvoked.set(true);
                  return 0;
                });
        assertEquals(0, exitCode);
        assertTrue(
            "PGAdapter must still start for MAX_DATABASES_PER_INSTANCE=" + maxDbVal,
            serverInvoked.get());

        List<String> emulatorArgs = Files.readAllLines(capturedArgs, StandardCharsets.UTF_8);
        String output = outStream.toString();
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

  /** Runs {@link EmulatorServer} in a separate JVM that exits as soon as the server returns. */
  public static class ExitingEmulatorHost {
    public static void main(String[] args) {
      EmulatorServer.run(new String[0], args[0], null, 10_000L, System.out, serverArgs -> 0);
    }
  }

  @Test(timeout = 60_000L)
  public void testShutdownHookStopsEmulatorWhenJvmExits() throws Exception {
    assumeFalse("Requires POSIX shell", isWindows());

    Path capturedArgs = tempFolder.newFile("hook_args.txt").toPath();
    Path pidFile = tempFolder.newFile("hook_pid.txt").toPath();
    Path stub =
        createEmulatorStub(
            "hook_stub.sh",
            capturedArgs,
            pidFile,
            "printf '%s\\n' 'Cloud Spanner Emulator running.' >&2\nexec sleep 50");
    Process host =
        new ProcessBuilder(
                Paths.get(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp",
                System.getProperty("java.class.path"),
                ExitingEmulatorHost.class.getName(),
                stub.toAbsolutePath().toString())
            .redirectErrorStream(true)
            .start();
    try {
      assertTrue("Host JVM did not exit", host.waitFor(30L, TimeUnit.SECONDS));
      assertEquals(0, host.exitValue());
      String pid = new String(Files.readAllBytes(pidFile), StandardCharsets.UTF_8).trim();
      assertTrue(
          "Emulator must be stopped by the shutdown hook",
          new ProcessBuilder("kill", "-0", pid).start().waitFor() != 0);
    } finally {
      host.destroyForcibly();
      killRecordedPid(pidFile);
    }
  }

  @Test
  public void testRunDetectsReadyLogCaseInsensitively() throws Exception {
    assumeFalse("Requires POSIX shell", isWindows());

    String[] readyLines =
        new String[] {"Cloud Spanner Emulator running.", "CLOUD SPANNER EMULATOR RUNNING."};
    for (int i = 0; i < readyLines.length; i++) {
      String readyLine = readyLines[i];
      Path capturedArgs = tempFolder.newFile("ready_args_" + i + ".txt").toPath();
      Path pidFile = tempFolder.newFile("ready_pid_" + i + ".txt").toPath();
      Path stub =
          createEmulatorStub(
              "ready_stub_" + i + ".sh",
              capturedArgs,
              pidFile,
              "printf '%s\\n' '" + readyLine + "' >&2\nexec sleep 5");
      ByteArrayOutputStream outStream = new ByteArrayOutputStream();
      AtomicBoolean serverInvoked = new AtomicBoolean(false);
      try {
        Stopwatch stopwatch = Stopwatch.createStarted();
        int exitCode =
            EmulatorServer.run(
                new String[0],
                stub.toAbsolutePath().toString(),
                null,
                10_000L,
                new PrintStream(outStream),
                args -> {
                  serverInvoked.set(true);
                  return 0;
                });
        long elapsedMs = stopwatch.elapsed(TimeUnit.MILLISECONDS);
        assertEquals(0, exitCode);
        assertTrue(serverInvoked.get());
        assertTrue(
            "Expected immediate readiness detection, took " + elapsedMs + "ms", elapsedMs < 3_000L);
        String output = outStream.toString();
        assertTrue("Expected echoed emulator log line in: " + output, output.contains(readyLine));
        assertTrue(output.contains("The Spanner emulator is running"));
        assertFalse(output.contains("did not start within"));
      } finally {
        killRecordedPid(pidFile);
      }
    }
  }

  @Test
  public void testRunStartsServerWhenEmulatorTimesOut() throws Exception {
    assumeFalse("Requires POSIX shell", isWindows());

    Path timeoutArgs = tempFolder.newFile("timeout_args.txt").toPath();
    Path timeoutPid = tempFolder.newFile("timeout_pid.txt").toPath();
    Path timeoutStub =
        createEmulatorStub("timeout_stub.sh", timeoutArgs, timeoutPid, "exec sleep 5");
    ByteArrayOutputStream timeoutOut = new ByteArrayOutputStream();
    AtomicBoolean timeoutServerInvoked = new AtomicBoolean(false);
    try {
      assertEquals(
          0,
          EmulatorServer.run(
              new String[0],
              timeoutStub.toAbsolutePath().toString(),
              null,
              250L,
              new PrintStream(timeoutOut),
              args -> {
                timeoutServerInvoked.set(true);
                return 0;
              }));
      assertTrue(timeoutServerInvoked.get());
      String output = timeoutOut.toString();
      assertTrue(output.contains("The Spanner emulator did not start within"));
      assertTrue(output.contains("Starting PGAdapter without a running Spanner emulator."));
    } finally {
      killRecordedPid(timeoutPid);
    }
  }

  @Test
  public void testRunStartsServerWhenEmulatorIsMissing() {
    ByteArrayOutputStream missingOut = new ByteArrayOutputStream();
    AtomicBoolean missingServerInvoked = new AtomicBoolean(false);
    assertEquals(
        0,
        EmulatorServer.run(
            new String[0],
            "/nonexistent/emulator_main",
            null,
            5_000L,
            new PrintStream(missingOut),
            args -> {
              missingServerInvoked.set(true);
              return 0;
            }));
    assertTrue(missingServerInvoked.get());
    String missingOutput = missingOut.toString();
    assertTrue(missingOutput.contains("Failed to start the Spanner emulator:"));
    assertTrue(missingOutput.contains("Starting PGAdapter without a running Spanner emulator."));
  }

  @Test
  public void testRunReturnsServerExitCodeWhenEmulatorIsMissing() {
    assertEquals(
        7,
        EmulatorServer.run(
            new String[0],
            "/nonexistent/emulator_main",
            null,
            5_000L,
            new PrintStream(new ByteArrayOutputStream()),
            args -> 7));
  }

  @Test
  public void testRunStopsEmulatorOnNonZeroExit() throws Exception {
    assumeFalse("Requires POSIX shell", isWindows());

    Path capturedArgs = tempFolder.newFile("fail_args.txt").toPath();
    Path pidFile = tempFolder.newFile("fail_pid.txt").toPath();
    Path stub =
        createEmulatorStub(
            "fail_stub.sh",
            capturedArgs,
            pidFile,
            "printf '%s\\n' 'Cloud Spanner Emulator running.' >&2\nexec sleep 30");

    PrintStream originalOut = System.out;
    PrintStream originalErr = System.err;
    ByteArrayOutputStream serverOut = new ByteArrayOutputStream();
    ByteArrayOutputStream serverErr = new ByteArrayOutputStream();
    ByteArrayOutputStream emuOut = new ByteArrayOutputStream();
    System.setOut(new PrintStream(serverOut));
    System.setErr(new PrintStream(serverErr));
    try {
      int exitCode =
          EmulatorServer.run(
              new String[] {"-D=val"},
              stub.toAbsolutePath().toString(),
              null,
              5_000L,
              new PrintStream(emuOut),
              Server::run);
      assertEquals(1, exitCode);

      String pid = new String(Files.readAllBytes(pidFile), StandardCharsets.UTF_8).trim();
      Stopwatch timer = Stopwatch.createStarted();
      while (new ProcessBuilder("kill", "-0", pid).start().waitFor() == 0
          && timer.elapsed(TimeUnit.SECONDS) < 5L) {
        Thread.sleep(50L); // SLEEP-WAIVER: Polling external OS subprocess exit via kill -0.
      }
      assertTrue(
          "Emulator process should be stopped on non-zero Server.run exit",
          new ProcessBuilder("kill", "-0", pid).start().waitFor() != 0);
    } finally {
      System.setOut(originalOut);
      System.setErr(originalErr);
      killRecordedPid(pidFile);
    }
  }

  @Test
  public void testStopEmulatorProcessIsIdempotentAndForcesHungProcess() throws Exception {
    Process gracefulProcess = mock(Process.class);
    when(gracefulProcess.waitFor(anyLong(), any(TimeUnit.class))).thenReturn(true);
    AtomicBoolean stopped = new AtomicBoolean(false);
    EmulatorServer.stopEmulatorProcess(gracefulProcess, stopped, 5_000L);
    EmulatorServer.stopEmulatorProcess(gracefulProcess, stopped, 5_000L);
    verify(gracefulProcess, times(1)).destroy();
    verify(gracefulProcess, never()).destroyForcibly();

    Process hungProcess = mock(Process.class);
    when(hungProcess.waitFor(anyLong(), any(TimeUnit.class))).thenReturn(false);
    EmulatorServer.stopEmulatorProcess(hungProcess, new AtomicBoolean(false), 5_000L);
    verify(hungProcess, times(1)).destroy();
    verify(hungProcess, times(1)).destroyForcibly();
  }
}
