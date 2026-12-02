// Copyright 2020 Google LLC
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

import com.google.auth.Credentials;
import com.google.cloud.opentelemetry.metric.GoogleCloudMetricExporter;
import com.google.cloud.opentelemetry.metric.MetricConfiguration;
import com.google.cloud.opentelemetry.trace.TraceConfiguration;
import com.google.cloud.opentelemetry.trace.TraceExporter;
import com.google.cloud.spanner.SpannerOptions;
import com.google.cloud.spanner.pgadapter.ProxyServer.ShutdownMode;
import com.google.cloud.spanner.pgadapter.logging.DefaultLogConfiguration;
import com.google.cloud.spanner.pgadapter.metadata.OptionsMetadata;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableMap;
import com.google.devtools.cloudtrace.v2.AttributeValue;
import com.google.devtools.cloudtrace.v2.TruncatableString;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.sdk.autoconfigure.AutoConfiguredOpenTelemetrySdk;
import io.opentelemetry.sdk.autoconfigure.AutoConfiguredOpenTelemetrySdkBuilder;
import io.opentelemetry.sdk.metrics.export.MetricExporter;
import io.opentelemetry.sdk.metrics.export.PeriodicMetricReader;
import io.opentelemetry.sdk.resources.Resource;
import io.opentelemetry.sdk.trace.export.BatchSpanProcessor;
import io.opentelemetry.sdk.trace.export.SpanExporter;
import io.opentelemetry.sdk.trace.samplers.Sampler;
import java.io.File;
import java.io.IOException;
import java.io.PrintStream;
import java.lang.invoke.CallSite;
import java.lang.invoke.LambdaMetafactory;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;
import javax.annotation.Nullable;
import javax.xml.parsers.DocumentBuilder;
import javax.xml.parsers.DocumentBuilderFactory;
import org.codehaus.mojo.animal_sniffer.IgnoreJRERequirement;
import org.w3c.dom.Document;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;

/** Effectively this is the main class */
public class Server {
  private static final Logger logger = Logger.getLogger(Server.class.getName());

  /** Exit code that is used when PGAdapter could not be started. */
  private static final int EXIT_CODE_STARTUP_FAILED = 1;

  /** Exit code that is used by POSIX shells for 'command not found'. */
  private static final int EXIT_CODE_COMMAND_NOT_FOUND = 127;

  /** Exit code that is used by POSIX shells for a process that was stopped by SIGINT (128 + 2). */
  private static final int EXIT_CODE_INTERRUPTED = 130;

  private static final Set<String> COMMAND_OPTIONS =
      new HashSet<>(Arrays.asList("-cmd", "--command"));

  private static volatile ShutdownHandler shutdownHandler;

  /**
   * Main method for running a Spanner PostgreSQL Adapter {@link Server} as a stand-alone
   * application. Here we call for parameter parsing and start the Proxy Server.
   */
  public static void main(String[] args) {
    int exitCode = run(args);
    if (exitCode != 0) {
      System.exit(exitCode);
    }
  }

  /**
   * Runs PGAdapter and returns the exit code that this process should use. Returns zero without
   * blocking when PGAdapter is started in the background, as the proxy keeps the JVM alive.
   */
  @VisibleForTesting
  static int run(String[] args) {
    try {
      String[] normalizedArgs = processContainerArgs(args);
      DefaultLogConfiguration.configureLogging(normalizedArgs);
      OptionsMetadata optionsMetadata = extractMetadata(normalizedArgs, System.out);
      OpenTelemetry openTelemetry = setupOpenTelemetry(optionsMetadata);
      ProxyServer proxyServer = new ProxyServer(optionsMetadata, openTelemetry);
      if (!optionsMetadata.hasCommand()) {
        // There's no command that should be executed against PGAdapter, so we should keep it
        // running in the background. The shutdown handler and the signal handlers must be in
        // place before the server starts accepting connections.
        Server.shutdownHandler = proxyServer.getOrCreateShutdownHandler();
        registerSignalHandlers();
      }
      proxyServer.startServer();

      if (optionsMetadata.hasCommand()) {
        // A command (tool) has been specified. This should be started and connected to PGAdapter.
        // This will take over stdin and stdout, so we disable PGAdapter logging to prevent it from
        // polluting standard output.
        DefaultLogConfiguration.disableLogging();
        String database = null;
        if (optionsMetadata.getDefaultDatabaseId() != null) {
          database = optionsMetadata.getDefaultDatabaseId().getDatabase();
        }
        Object previousIntHandler = ignoreInterruptSignal();
        try {
          // runCommand will block until the command has finished (e.g. when the user exits psql).
          return runCommand(proxyServer, database, optionsMetadata.getCommand());
        } catch (IOException couldNotStart) {
          System.err.printf(
              "The command could not be started: %s%n",
              couldNotStart.getMessage() == null
                  ? couldNotStart.toString()
                  : couldNotStart.getMessage());
          return EXIT_CODE_COMMAND_NOT_FOUND;
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          return EXIT_CODE_INTERRUPTED;
        } finally {
          restoreSignalHandler("INT", previousIntHandler);
          // Shut down PGAdapter when the command has finished.
          stopServerQuietly(proxyServer);
        }
      }
      return 0;
    } catch (Exception e) {
      printError(e, System.err, System.out);
      return EXIT_CODE_STARTUP_FAILED;
    }
  }

  /**
   * Runs the given command and returns the exit code of the command. The exit code is {@code 128 +
   * N} if the command was terminated by signal N.
   */
  @VisibleForTesting
  public static int runCommand(
      ProxyServer proxyServer, @Nullable String database, String... command)
      throws IOException, InterruptedException {
    ProcessBuilder builder = new ProcessBuilder();
    builder.command(command);
    builder.environment().put("PGHOST", "localhost");
    builder.environment().put("PGPORT", String.valueOf(proxyServer.getLocalPort()));
    if (database != null) {
      builder.environment().put("PGDATABASE", database);
    }
    builder.inheritIO();
    return startAndWait(builder, proxyServer);
  }

  /**
   * Starts the process that is described by the given builder and waits for it to finish, returning
   * its exit code. The process is stopped together with the given server if this JVM is terminated
   * before the process has finished, or if the waiting thread is interrupted.
   */
  @VisibleForTesting
  static int startAndWait(ProcessBuilder builder, ProxyServer proxyServer)
      throws IOException, InterruptedException {
    Process process = builder.start();
    Thread shutdownHook =
        new Thread(() -> stopCommand(process, proxyServer), "pgadapter-cmd-shutdown-hook");
    try {
      Runtime.getRuntime().addShutdownHook(shutdownHook);
    } catch (IllegalStateException shutdownInProgress) {
      stopCommand(process, proxyServer);
      return process.waitFor();
    }
    try {
      return process.waitFor();
    } catch (InterruptedException interrupted) {
      stopCommand(process, proxyServer);
      throw interrupted;
    } finally {
      removeShutdownHook(shutdownHook);
    }
  }

  @VisibleForTesting
  static void stopCommand(@Nullable Process process, ProxyServer proxyServer) {
    if (process != null) {
      process.destroy();
      try {
        if (!process.waitFor(5L, TimeUnit.SECONDS)) {
          process.destroyForcibly();
        }
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        process.destroyForcibly();
      }
    }
    // stopServer() defaults to ShutdownMode.FAST, which actively closes open client connections
    // rather than waiting indefinitely for active sessions to finish.
    stopServerQuietly(proxyServer);
  }

  static void stopServerQuietly(@Nullable ProxyServer proxyServer) {
    if (proxyServer == null) {
      return;
    }
    try {
      proxyServer.stopServer();
    } catch (Exception exception) {
      logger.log(Level.FINE, "Error while stopping server", exception);
    }
  }

  static void removeShutdownHook(Thread shutdownHook) {
    try {
      Runtime.getRuntime().removeShutdownHook(shutdownHook);
    } catch (IllegalStateException ignore) {
      // The JVM is already shutting down and executing the hook.
    }
  }

  /**
   * Registers signal handlers for TERM, INT, and QUIT. This method uses reflection and fails
   * gracefully if signal handling is not available on this JVM.
   *
   * <p>Signal handlers are process-global: registering them replaces any handler the surrounding
   * JVM already installed. Only call this when PGAdapter owns the process lifecycle, which is the
   * case when it runs as a stand-alone server. An application that embeds {@link ProxyServer} keeps
   * its own handlers and is responsible for its own shutdown.
   */
  static void registerSignalHandlers() {
    registerSignalHandler("TERM", "handleTerm", Level.WARNING);
    registerSignalHandler("INT", "handleInt", Level.WARNING);
    // Log this at FINE level, as QUIT is normally already registered by the JVM. This means that
    // registering QUIT will fail on most JVMs, and QUIT signals are handled directly by the JVM.
    registerSignalHandler("QUIT", "handleQuit", Level.FINE);
  }

  /**
   * Prevents Ctrl+C (SIGINT) from stopping PGAdapter while wrapping a client tool (-cmd /
   * --command). The terminal sends INT to the entire foreground process group, so the client tool
   * (e.g. psql) handles INT itself to cancel active queries without terminating the connection.
   *
   * <p>A Java no-op handler ({@link #handleIgnore}) is used instead of {@code SIG_IGN} because
   * {@code SIG_IGN} dispositions are inherited across {@code fork}/{@code exec}, which would cause
   * the child process (psql) to ignore Ctrl+C as well. A custom handler resets to {@code SIG_DFL}
   * upon {@code exec}.
   */
  @Nullable
  static Object ignoreInterruptSignal() {
    return registerSignalHandler("INT", "handleIgnore", Level.WARNING);
  }

  @Nullable
  static Object registerSignalHandler(
      String signalName, String methodName, Level registrationFailLevel) {
    Class<?> signalClass = getSignalClass();
    if (signalClass == null) {
      return null;
    }
    Class<?> signalHandlerClass = getSignalHandlerClass();
    if (signalHandlerClass == null) {
      return null;
    }
    try {
      Object handler = createSignalHandler(signalClass, signalHandlerClass, methodName);
      return setSignalHandler(
          signalClass, signalHandlerClass, signalName, handler, registrationFailLevel);
    } catch (Throwable exception) {
      logger.log(Level.WARNING, "Failed to register signal handlers", exception);
      return null;
    }
  }

  @Nullable
  static Object restoreSignalHandler(String signalName, @Nullable Object previousHandler) {
    if (previousHandler == null) {
      return null;
    }
    Class<?> signalClass = getSignalClass();
    if (signalClass == null) {
      return null;
    }
    Class<?> signalHandlerClass = getSignalHandlerClass();
    if (signalHandlerClass == null) {
      return null;
    }
    return setSignalHandler(
        signalClass, signalHandlerClass, signalName, previousHandler, Level.FINE);
  }

  @Nullable
  private static Object setSignalHandler(
      Class<?> signalClass,
      Class<?> signalHandlerClass,
      String signalName,
      Object handler,
      Level failLevel) {
    try {
      Method handleMethod =
          signalClass.getDeclaredMethod("handle", signalClass, signalHandlerClass);
      Constructor<?> signalConstructor = signalClass.getConstructor(String.class);
      Object signal = signalConstructor.newInstance(signalName);
      return handleMethod.invoke(null, signal, handler);
    } catch (Throwable throwable) {
      logger.log(failLevel, "Failed to register signal handler for " + signalName, throwable);
      return null;
    }
  }

  private static Class<?> getSignalClass() {
    try {
      return Class.forName("sun.misc.Signal");
    } catch (ClassNotFoundException exception) {
      logMissingSignalSupport("sun.misc.Signal");
      return null;
    }
  }

  private static Class<?> getSignalHandlerClass() {
    try {
      return Class.forName("sun.misc.SignalHandler");
    } catch (ClassNotFoundException exception) {
      logMissingSignalSupport("sun.misc.SignalHandler");
      return null;
    }
  }

  private static void logMissingSignalSupport(String className) {
    logger.log(
        Level.INFO,
        "Cannot register shutdown signal handlers as "
            + className
            + " is not available on this JVM");
  }

  /**
   * This method dynamically creates the signal handler lambdas that call the handleTerm, handleInt,
   * and handleQuit methods. We need to do this through reflection, because we cannot use the
   * sun.misc.SignalHandler interface directly to create the lambda expressions.
   */
  @IgnoreJRERequirement
  private static Object createSignalHandler(
      Class<?> signalClass, Class<?> signalHandlerClass, String handleMethodName) throws Throwable {
    MethodHandles.Lookup caller = MethodHandles.lookup();
    MethodType signalHandlerHandleMethodType = MethodType.methodType(void.class, signalClass);
    MethodType invokedType = MethodType.methodType(signalHandlerClass);

    CallSite handleTermSite =
        LambdaMetafactory.metafactory(
            caller,
            "handle",
            invokedType,
            signalHandlerHandleMethodType,
            caller.findStatic(
                Server.class, handleMethodName, MethodType.methodType(void.class, Object.class)),
            signalHandlerHandleMethodType);
    MethodHandle factory = handleTermSite.getTarget();
    return factory.invoke();
  }

  /** This method is called by the signal handler that is registered for TERM. */
  static void handleTerm(Object ignoredSignal) {
    if (Server.shutdownHandler == null) {
      return;
    }
    logger.log(Level.INFO, "Server received TERM");
    Server.shutdownHandler.shutdown(ShutdownMode.SMART);
  }

  /** This method is called by the signal handler that is registered for INT. */
  static void handleInt(Object ignoredSignal) {
    if (Server.shutdownHandler == null) {
      return;
    }
    logger.log(Level.INFO, "Server received INT");
    Server.shutdownHandler.shutdown(ShutdownMode.FAST);
  }

  /** Signal handler that does nothing. Used for INT in -cmd / --command mode. */
  static void handleIgnore(Object ignoredSignal) {}

  /** This method is called by the signal handler that is registered for QUIT. */
  static void handleQuit(Object ignoredSignal) {
    if (Server.shutdownHandler == null) {
      return;
    }
    logger.log(Level.INFO, "Server received QUIT");
    Server.shutdownHandler.shutdown(ShutdownMode.IMMEDIATE);
  }

  /** Creates an {@link OpenTelemetry} object from the given options. */
  static OpenTelemetry setupOpenTelemetry(OptionsMetadata optionsMetadata) {
    if (!optionsMetadata.isEnableOpenTelemetry()
        && !optionsMetadata.isEnableOpenTelemetryMetrics()) {
      return OpenTelemetry.noop();
    }

    if (getOpenTelemetrySetting("otel.traces.exporter") == null) {
      System.setProperty("otel.traces.exporter", "none");
    }
    if (getOpenTelemetrySetting("otel.metrics.exporter") == null) {
      System.setProperty("otel.metrics.exporter", "none");
    }
    if (getOpenTelemetrySetting("otel.logs.exporter") == null) {
      System.setProperty("otel.logs.exporter", "none");
    }
    if (getOpenTelemetrySetting("otel.service.name") == null) {
      System.setProperty("otel.service.name", "pgadapter-" + ThreadLocalRandom.current().nextInt());
    }
    String serviceName = Objects.requireNonNull(getOpenTelemetrySetting("otel.service.name"));

    try {
      String projectId = optionsMetadata.getTelemetryProjectId();
      Credentials credentials = optionsMetadata.getTelemetryCredentials();
      AutoConfiguredOpenTelemetrySdkBuilder openTelemetryBuilder =
          AutoConfiguredOpenTelemetrySdk.builder();
      if (optionsMetadata.isEnableOpenTelemetry()) {
        SpannerOptions.enableOpenTelemetryTraces();
        TraceConfiguration.Builder builder =
            TraceConfiguration.builder().setDeadline(Duration.ofSeconds(60L));
        if (projectId != null) {
          builder.setProjectId(projectId);
        }
        if (credentials != null) {
          builder.setCredentials(credentials);
        }
        builder.setFixedAttributes(
            ImmutableMap.of(
                "service.name",
                AttributeValue.newBuilder()
                    .setStringValue(TruncatableString.newBuilder().setValue(serviceName).build())
                    .build()));
        TraceConfiguration configuration = builder.build();
        SpanExporter traceExporter = TraceExporter.createWithConfiguration(configuration);
        Sampler sampler;
        if (optionsMetadata.getOpenTelemetryTraceRatio() == null) {
          sampler = Sampler.parentBased(Sampler.traceIdRatioBased(0.05d));
        } else {
          sampler =
              Sampler.parentBased(
                  Sampler.traceIdRatioBased(optionsMetadata.getOpenTelemetryTraceRatio()));
        }
        openTelemetryBuilder.addTracerProviderCustomizer(
            (sdkTracerProviderBuilder, configProperties) ->
                sdkTracerProviderBuilder
                    .setSampler(sampler)
                    .addSpanProcessor(BatchSpanProcessor.builder(traceExporter).build()));
      }
      if (optionsMetadata.isEnableOpenTelemetryMetrics()) {
        SpannerOptions.enableOpenTelemetryMetrics();
        MetricExporter cloudMonitoringExporter =
            GoogleCloudMetricExporter.createWithConfiguration(
                MetricConfiguration.builder()
                    // Configure the cloud project id.
                    .setProjectId(projectId)
                    // Set the credentials to use when writing to the Cloud Monitoring API
                    .setCredentials(credentials)
                    .build());
        openTelemetryBuilder.addMeterProviderCustomizer(
            (sdkMeterProviderBuilder, configProperties) ->
                sdkMeterProviderBuilder
                    .addResource(
                        Resource.create(
                            Attributes.of(AttributeKey.stringKey("service.name"), serviceName)))
                    .registerMetricReader(
                        PeriodicMetricReader.builder(cloudMonitoringExporter).build()));
      }
      return openTelemetryBuilder.build().getOpenTelemetrySdk();
    } catch (IOException exception) {
      throw new RuntimeException(exception);
    }
  }

  static String getOpenTelemetrySetting(String systemProperty) {
    if (System.getProperties().containsKey(systemProperty)) {
      return System.getProperty(systemProperty);
    }
    String envVar = convertOpenTelemetrySystemPropertyToEnvVar(systemProperty);
    if (System.getenv().containsKey(envVar)) {
      return System.getenv(envVar);
    }
    return null;
  }

  static String convertOpenTelemetrySystemPropertyToEnvVar(String systemProperty) {
    return systemProperty.replaceAll("\\.", "_").toUpperCase(Locale.ENGLISH);
  }

  static OptionsMetadata extractMetadata(String[] args, PrintStream out) {
    out.printf("-- Starting PGAdapter version %s --\n", getVersion());
    OptionsMetadata optionsMetadata = new OptionsMetadata(args);
    out.printf("-- PostgreSQL version: %s -- \n", optionsMetadata.getServerVersion());
    if (System.getProperty("javax.net.ssl.keyStore") != null) {
      if (!new File(System.getProperty("javax.net.ssl.keyStore")).exists()) {
        throw new IllegalArgumentException(
            "Key store " + System.getProperty("javax.net.ssl.keyStore") + " does not exist");
      }
    }

    return optionsMetadata;
  }

  static void printError(Exception exception, PrintStream err, PrintStream out) {
    err.printf(
        "The server could not be started because an error occurred: %s\n",
        (exception.getMessage() == null ? exception.toString() : exception.getMessage()));
    out.print("Run with option -h or --help to get help\n");
    out.printf("Version: %s\n", getVersion());
  }

  public static String getVersion() {
    String version = Server.class.getPackage().getImplementationVersion();
    if (version != null) {
      return version;
    }

    try {
      File pomFile = new File("pom.xml");
      if (pomFile.exists()) {
        DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
        DocumentBuilder builder = factory.newDocumentBuilder();
        Document doc = builder.parse(pomFile);
        NodeList list = doc.getElementsByTagName("version");
        for (int i = 0; i < list.getLength(); i++) {
          Node node = list.item(i);
          if (node.getParentNode().getNodeName().equals("project")) {
            return node.getTextContent();
          }
        }
      }
    } catch (Exception e) {
      // ignore
    }

    return null;
  }

  /**
   * Normalizes container-style arguments so distroless images without a shell entrypoint preserve
   * the behavior of the legacy {@code startup.sh} script: splits combined option strings such as
   * {@code "-dir /sockets"} used in Cloud Run/GKE manifests and applies {@code -Dkey=value} system
   * property arguments before logging and option parsing.
   */
  @VisibleForTesting
  static String[] processContainerArgs(@Nullable String[] args) {
    if (args == null || args.length == 0) {
      return args == null ? new String[0] : args;
    }
    List<String> expandedArgs = new ArrayList<>(args.length);
    boolean expectCommandValue = false;
    for (String arg : args) {
      if (arg == null) {
        continue;
      }
      if (!expectCommandValue && shouldSplitCombinedFlag(arg)) {
        expandedArgs.addAll(splitShellStyleArg(arg));
      } else {
        expandedArgs.add(arg);
      }
      expectCommandValue = COMMAND_OPTIONS.contains(arg);
    }

    List<String> filteredArgs = new ArrayList<>(expandedArgs.size());
    boolean skipNextOptionValue = false;
    for (String token : expandedArgs) {
      if (skipNextOptionValue) {
        filteredArgs.add(token);
        skipNextOptionValue = false;
        continue;
      }
      if (COMMAND_OPTIONS.contains(token)) {
        filteredArgs.add(token);
        skipNextOptionValue = true;
        continue;
      }
      if (token.startsWith("-D") && token.length() > 2) {
        applySystemPropertyArg(token);
        continue;
      }
      filteredArgs.add(token);
    }
    return filteredArgs.toArray(new String[0]);
  }

  private static boolean shouldSplitCombinedFlag(String arg) {
    if (!arg.startsWith("-")) {
      return false;
    }
    int firstWhitespaceIndex = -1;
    int firstEqualsIndex = arg.indexOf('=');
    for (int index = 0; index < arg.length(); index++) {
      if (Character.isWhitespace(arg.charAt(index))) {
        firstWhitespaceIndex = index;
        break;
      }
    }
    if (firstWhitespaceIndex < 0) {
      return false;
    }
    return firstEqualsIndex < 0 || firstWhitespaceIndex < firstEqualsIndex;
  }

  @VisibleForTesting
  static List<String> splitShellStyleArg(String input) {
    List<String> tokens = new ArrayList<>();
    StringBuilder currentToken = new StringBuilder();
    boolean hasToken = false;
    boolean inSingleQuote = false;
    boolean inDoubleQuote = false;
    boolean escaping = false;

    for (int index = 0; index < input.length(); index++) {
      char currentChar = input.charAt(index);
      if (escaping) {
        currentToken.append(currentChar);
        hasToken = true;
        escaping = false;
        continue;
      }
      if (currentChar == '\\' && !inSingleQuote) {
        escaping = true;
        hasToken = true;
        continue;
      }
      if (currentChar == '\'' && !inDoubleQuote) {
        inSingleQuote = !inSingleQuote;
        hasToken = true;
        continue;
      }
      if (currentChar == '"' && !inSingleQuote) {
        inDoubleQuote = !inDoubleQuote;
        hasToken = true;
        continue;
      }
      if (Character.isWhitespace(currentChar) && !inSingleQuote && !inDoubleQuote) {
        if (hasToken) {
          tokens.add(currentToken.toString());
          currentToken.setLength(0);
          hasToken = false;
        }
        continue;
      }
      currentToken.append(currentChar);
      hasToken = true;
    }
    if (escaping) {
      currentToken.append('\\');
      hasToken = true;
    }
    if (hasToken) {
      tokens.add(currentToken.toString());
    }
    return tokens;
  }

  private static void applySystemPropertyArg(String argument) {
    String propertyAssignment = argument.substring(2);
    int equalsIndex = propertyAssignment.indexOf('=');
    String key;
    String value;
    if (equalsIndex >= 0) {
      key = propertyAssignment.substring(0, equalsIndex);
      value = propertyAssignment.substring(equalsIndex + 1);
    } else {
      key = propertyAssignment;
      value = "";
    }
    if (!key.isEmpty()) {
      System.setProperty(key, value);
    }
  }
}
