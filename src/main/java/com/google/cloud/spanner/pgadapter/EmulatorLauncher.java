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

import com.google.common.annotations.VisibleForTesting;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * Container entrypoint for the combined {@code pgadapter-emulator} image. Starts {@code
 * emulator_main} in the background, waits for gRPC readiness, and starts PGAdapter in-process
 * without requiring a shell runtime.
 */
public class EmulatorLauncher {

  static final String DEFAULT_EMULATOR_BINARY = "/emulator/emulator_main";
  static final String HOST_PORT_FLAG = "--host_port=0.0.0.0:9010";
  static final String MAX_DATABASES_ENV_VAR = "MAX_DATABASES_PER_INSTANCE";
  static final String OVERRIDE_MAX_DATABASES_FLAG_PREFIX = "--override_max_databases_per_instance=";
  static final String EMULATOR_READY_MESSAGE = "Cloud Spanner Emulator running.";
  static final long DEFAULT_STARTUP_TIMEOUT_SECONDS = 30L;

  private static final long POLL_INTERVAL_MILLIS = 50L;

  private static final List<String> DEFAULT_PGADAPTER_ARGUMENTS =
      Collections.unmodifiableList(
          Arrays.asList(
              "-p",
              "emulator-project",
              "-i",
              "test-instance",
              "-r",
              "autoConfigEmulator=true",
              "-c",
              "",
              "-x"));

  private EmulatorLauncher() {}

  public static void main(String[] args) {
    launch(
        DEFAULT_EMULATOR_BINARY,
        System.getenv(),
        DEFAULT_STARTUP_TIMEOUT_SECONDS,
        TimeUnit.SECONDS,
        System.out,
        System.err,
        Server::main,
        args);
  }

  @VisibleForTesting
  static Process launch(
      String emulatorBinary,
      Map<String, String> environment,
      long startupTimeout,
      TimeUnit startupTimeoutUnit,
      PrintStream out,
      PrintStream err,
      Consumer<String[]> serverRunner,
      String[] args) {
    List<String> emulatorCommand = buildEmulatorCommand(emulatorBinary, environment);
    Process emulatorProcess = startEmulatorProcess(emulatorCommand, err);

    if (emulatorProcess != null) {
      registerShutdownHook(emulatorProcess);
      waitForEmulator(emulatorProcess, startupTimeout, startupTimeoutUnit, out, err);
    }

    String[] combinedArguments = buildPgAdapterArguments(args);
    out.println("Starting PGAdapter with arguments: " + Arrays.toString(combinedArguments));
    serverRunner.accept(combinedArguments);
    return emulatorProcess;
  }

  @VisibleForTesting
  static List<String> buildEmulatorCommand(String emulatorBinary, Map<String, String> environment) {
    List<String> command = new ArrayList<>();
    command.add(emulatorBinary);
    command.add(HOST_PORT_FLAG);
    String maxDatabases = environment == null ? null : environment.get(MAX_DATABASES_ENV_VAR);
    if (maxDatabases != null && !maxDatabases.isEmpty()) {
      command.add(OVERRIDE_MAX_DATABASES_FLAG_PREFIX + maxDatabases);
    }
    return command;
  }

  @VisibleForTesting
  static String[] buildPgAdapterArguments(String[] args) {
    List<String> combined = new ArrayList<>(DEFAULT_PGADAPTER_ARGUMENTS);
    if (args != null) {
      combined.addAll(Arrays.asList(args));
    }
    return combined.toArray(new String[0]);
  }

  private static Process startEmulatorProcess(List<String> emulatorCommand, PrintStream err) {
    ProcessBuilder processBuilder = new ProcessBuilder(emulatorCommand);
    processBuilder.redirectErrorStream(true);
    try {
      return processBuilder.start();
    } catch (IOException exception) {
      err.println("Failed to start the Spanner emulator: " + exception.getMessage());
      err.println("Starting PGAdapter without a running Spanner emulator.");
      return null;
    }
  }

  private static void waitForEmulator(
      Process emulatorProcess,
      long startupTimeout,
      TimeUnit startupTimeoutUnit,
      PrintStream out,
      PrintStream err) {
    CountDownLatch readyLatch = new CountDownLatch(1);
    Thread outputReaderThread =
        new Thread(
            () -> {
              try (BufferedReader reader =
                  new BufferedReader(
                      new InputStreamReader(
                          emulatorProcess.getInputStream(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = reader.readLine()) != null) {
                  out.println(line);
                  if (line.contains(EMULATOR_READY_MESSAGE)) {
                    readyLatch.countDown();
                  }
                }
              } catch (IOException ignored) {
                // Stream closed when emulator process exits.
              }
            },
            "spanner-emulator-output-reader");
    outputReaderThread.setDaemon(true);
    outputReaderThread.start();

    out.println("Waiting for the Spanner emulator to start");
    long timeoutNanos = Math.max(0L, startupTimeoutUnit.toNanos(startupTimeout));
    long deadlineNanos = System.nanoTime() + timeoutNanos;
    try {
      while (true) {
        if (readyLatch.await(POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)) {
          out.println("The Spanner emulator is running");
          return;
        }
        if (!emulatorProcess.isAlive()) {
          err.println("The Spanner emulator stopped before it had started.");
          err.println("Starting PGAdapter without a running Spanner emulator.");
          return;
        }
        if (System.nanoTime() >= deadlineNanos) {
          err.println(
              "The Spanner emulator did not start within "
                  + startupTimeoutUnit.toSeconds(startupTimeout)
                  + " seconds.");
          err.println("Starting PGAdapter without a running Spanner emulator.");
          return;
        }
      }
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      err.println("Interrupted while waiting for the Spanner emulator.");
    }
  }

  private static void registerShutdownHook(Process emulatorProcess) {
    Runtime.getRuntime()
        .addShutdownHook(
            new Thread(
                () -> {
                  if (emulatorProcess.isAlive()) {
                    emulatorProcess.destroy();
                    try {
                      if (!emulatorProcess.waitFor(5L, TimeUnit.SECONDS)) {
                        emulatorProcess.destroyForcibly();
                      }
                    } catch (InterruptedException interrupted) {
                      Thread.currentThread().interrupt();
                      emulatorProcess.destroyForcibly();
                    }
                  }
                },
                "spanner-emulator-shutdown-hook"));
  }
}
