// Copyright 2024 Google LLC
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

package com.google.cloud.spanner.pgadapter.logging;

import static com.google.cloud.spanner.pgadapter.logging.DefaultLogConfiguration.shouldUseDefaultLogging;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.logging.Level;
import java.util.logging.LogManager;
import java.util.logging.Logger;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class DefaultLogConfigurationTest {
  @Rule public TemporaryFolder folder = new TemporaryFolder();

  @Test
  public void testShouldUseDefaultLogging() {
    assumeTrue(System.getProperty("java.util.logging.config.file") == null);
    assumeTrue(System.getProperty("java.util.logging.config.class") == null);

    assertTrue(shouldUseDefaultLogging(null));
    assertTrue(shouldUseDefaultLogging(new String[0]));
    assertTrue(shouldUseDefaultLogging(new String[] {"foo"}));

    assertFalse(shouldUseDefaultLogging(new String[] {"-legacy_logging"}));
    assertFalse(shouldUseDefaultLogging(new String[] {"--enable_legacy_logging"}));
    runWithSystemProperty(
        "java.util.logging.config.file",
        "foo",
        () -> assertFalse(shouldUseDefaultLogging(new String[0])));
    runWithSystemProperty(
        "java.util.logging.config.class",
        "TestClass",
        () -> assertFalse(shouldUseDefaultLogging(new String[0])));
  }

  @Test
  public void testConfigureLoggingReloadsCustomConfigFileAfterLogManagerInit() throws Exception {
    String loggerName = "com.google.cloud.spanner.pgadapter.logging.test.custom";
    // Initialize LogManager before setting java.util.logging.config.file, matching Server.<clinit>.
    Logger logger = Logger.getLogger(loggerName);
    logger.setLevel(null);

    File configFile = folder.newFile("custom-logging.properties");
    Files.write(
        configFile.toPath(), (loggerName + ".level = FINE\n").getBytes(StandardCharsets.UTF_8));

    String originalConfigFile = System.getProperty("java.util.logging.config.file");
    String originalConfigClass = System.getProperty("java.util.logging.config.class");
    try {
      System.setProperty("java.util.logging.config.file", configFile.getAbsolutePath());
      System.clearProperty("java.util.logging.config.class");

      DefaultLogConfiguration.configureLogging(new String[0]);

      assertEquals(Level.FINE, Logger.getLogger(loggerName).getLevel());
    } finally {
      restoreSystemProperty("java.util.logging.config.file", originalConfigFile);
      restoreSystemProperty("java.util.logging.config.class", originalConfigClass);
      LogManager.getLogManager().readConfiguration();
    }
  }

  @Test
  public void testConfigureLoggingWarnsAndContinuesOnMissingConfigFile() throws Exception {
    String originalConfigFile = System.getProperty("java.util.logging.config.file");
    String originalConfigClass = System.getProperty("java.util.logging.config.class");
    PrintStream originalErr = System.err;
    ByteArrayOutputStream errStream = new ByteArrayOutputStream();
    System.setErr(new PrintStream(errStream));

    try {
      System.setProperty("java.util.logging.config.file", "/does/not/exist/logging.properties");
      System.clearProperty("java.util.logging.config.class");

      DefaultLogConfiguration.configureLogging(new String[0]);

      String errOutput = errStream.toString();
      assertTrue(
          "Expected warning for unreadable logging configuration in: " + errOutput,
          errOutput.contains("Failed to load custom logging configuration"));
    } finally {
      System.setErr(originalErr);
      restoreSystemProperty("java.util.logging.config.file", originalConfigFile);
      restoreSystemProperty("java.util.logging.config.class", originalConfigClass);
      LogManager.getLogManager().readConfiguration();
    }
  }

  private static void restoreSystemProperty(String key, String value) {
    if (value == null) {
      System.clearProperty(key);
    } else {
      System.setProperty(key, value);
    }
  }

  void runWithSystemProperty(String key, String value, Runnable runnable) {
    String original = System.getProperty(key);
    try {
      System.setProperty(key, value);
      runnable.run();
    } finally {
      if (original == null) {
        System.clearProperty(key);
      } else {
        System.setProperty(key, original);
      }
    }
  }
}
