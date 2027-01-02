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

import com.google.api.core.InternalApi;
import com.google.common.annotations.VisibleForTesting;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.ToIntFunction;
import javax.annotation.Nullable;

/**
 * Container entrypoint that launches the Cloud Spanner Emulator alongside PGAdapter without
 * requiring a POSIX shell.
 */
@InternalApi
public final class EmulatorServer {

  private static final String DEFAULT_EMULATOR_BINARY = "/emulator/emulator_main";
  private static final String EMULATOR_HOST_PORT_FLAG = "--host_port=0.0.0.0:9010";
  private static final String EMULATOR_MAX_DATABASES_FLAG_PREFIX =
      "--override_max_databases_per_instance=";
  private static final String MAX_DATABASES_ENV_VAR = "MAX_DATABASES_PER_INSTANCE";
  private static final String EMULATOR_READY_MESSAGE_LOWER = "cloud spanner emulator running.";
  private static final long DEFAULT_STARTUP_TIMEOUT_MILLIS = TimeUnit.SECONDS.toMillis(30L);
  private static final long GRACEFUL_STOP_TIMEOUT_MILLIS = TimeUnit.SECONDS.toMillis(5L);

  /** Default PGAdapter flags prepended before user arguments, matching legacy emulator startup. */
  private static final String[] DEFAULT_PGADAPTER_ARGS =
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

  private EmulatorServer() {}

  /** Starts the Cloud Spanner Emulator and then starts PGAdapter with emulator defaults. */
  public static void main(String[] args) {
    int exitCode =
        run(
            args,
            DEFAULT_EMULATOR_BINARY,
            System.getenv(MAX_DATABASES_ENV_VAR),
            DEFAULT_STARTUP_TIMEOUT_MILLIS,
            System.out,
            Server::run);
    if (exitCode != 0) {
      System.exit(exitCode);
    }
  }

  /**
   * Starts the configured emulator binary, waits for readiness, and delegates to {@code
   * serverRunner} with emulator defaults prepended to {@code args}.
   */
  @VisibleForTesting
  static int run(
      String[] args,
      String emulatorBinary,
      @Nullable String maxDatabasesPerInstance,
      long startupTimeoutMillis,
      PrintStream out,
      ToIntFunction<String[]> serverRunner) {
    List<String> command = new ArrayList<>(3);
    command.add(emulatorBinary);
    command.add(EMULATOR_HOST_PORT_FLAG);
    if (maxDatabasesPerInstance != null && !maxDatabasesPerInstance.isEmpty()) {
      command.add(EMULATOR_MAX_DATABASES_FLAG_PREFIX + maxDatabasesPerInstance);
    }

    Process emulatorProcess = null;
    AtomicBoolean stopped = new AtomicBoolean(false);
    Thread shutdownHook = null;
    try {
      emulatorProcess = new ProcessBuilder(command).redirectErrorStream(true).start();
    } catch (IOException exception) {
      out.println("Failed to start the Spanner emulator: " + exception.getMessage());
      out.println("Starting PGAdapter without a running Spanner emulator.");
    }

    if (emulatorProcess != null) {
      Process processRef = emulatorProcess;
      shutdownHook =
          new Thread(
              () -> stopEmulatorProcess(processRef, stopped, GRACEFUL_STOP_TIMEOUT_MILLIS),
              "spanner-emulator-shutdown-hook");
      Runtime.getRuntime().addShutdownHook(shutdownHook);

      CountDownLatch readyLatch = new CountDownLatch(1);
      AtomicBoolean ready = new AtomicBoolean(false);
      Thread logReader =
          new Thread(
              () -> streamEmulatorOutput(processRef, out, ready, readyLatch),
              "spanner-emulator-log-reader");
      logReader.setDaemon(true);
      logReader.start();

      out.println("Waiting for the Spanner emulator to start");
      boolean latchReleased = false;
      try {
        latchReleased = readyLatch.await(startupTimeoutMillis, TimeUnit.MILLISECONDS);
      } catch (InterruptedException ignored) {
        // Do not re-interrupt per repository rule; fall through to the fallback startup message.
      }
      if (ready.get()) {
        out.println("The Spanner emulator is running");
      } else if (latchReleased) {
        out.println("The Spanner emulator stopped before it had started.");
        out.println("Starting PGAdapter without a running Spanner emulator.");
      } else {
        out.printf(
            "The Spanner emulator did not start within %d seconds.%n",
            TimeUnit.MILLISECONDS.toSeconds(startupTimeoutMillis));
        out.println("Starting PGAdapter without a running Spanner emulator.");
      }
    }

    String[] combinedArgs = new String[DEFAULT_PGADAPTER_ARGS.length + args.length];
    System.arraycopy(DEFAULT_PGADAPTER_ARGS, 0, combinedArgs, 0, DEFAULT_PGADAPTER_ARGS.length);
    System.arraycopy(args, 0, combinedArgs, DEFAULT_PGADAPTER_ARGS.length, args.length);

    int exitCode = serverRunner.applyAsInt(combinedArgs);
    if (exitCode != 0 && emulatorProcess != null) {
      stopEmulatorProcess(emulatorProcess, stopped, GRACEFUL_STOP_TIMEOUT_MILLIS);
      Server.removeShutdownHook(shutdownHook);
    }
    return exitCode;
  }

  private static void streamEmulatorOutput(
      Process process, PrintStream out, AtomicBoolean ready, CountDownLatch readyLatch) {
    try (BufferedReader reader =
        new BufferedReader(
            new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
      String line;
      while ((line = reader.readLine()) != null) {
        out.println(line);
        if (!ready.get() && line.toLowerCase(Locale.ROOT).contains(EMULATOR_READY_MESSAGE_LOWER)) {
          ready.set(true);
          readyLatch.countDown();
        }
      }
    } catch (IOException ignored) {
      // Stream closed when the emulator subprocess exits or is stopped.
    } finally {
      // Release the waiter immediately if the emulator exits before logging readiness.
      readyLatch.countDown();
    }
  }

  /** Idempotently stops the emulator subprocess if it has not already been stopped. */
  @VisibleForTesting
  static void stopEmulatorProcess(
      Process process, AtomicBoolean stopped, long gracefulTimeoutMillis) {
    if (!stopped.compareAndSet(false, true)) {
      return;
    }
    process.destroy();
    try {
      if (!process.waitFor(gracefulTimeoutMillis, TimeUnit.MILLISECONDS)) {
        process.destroyForcibly();
      }
    } catch (InterruptedException ignored) {
      // Do not re-interrupt per repository rule; force-terminate the emulator subprocess.
      process.destroyForcibly();
    }
  }
}
