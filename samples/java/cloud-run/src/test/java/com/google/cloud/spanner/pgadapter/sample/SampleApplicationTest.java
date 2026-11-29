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

package com.google.cloud.spanner.pgadapter.sample;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.context.ConfigurableApplicationContext;

public class SampleApplicationTest {

  @Test
  public void testApplicationStartsAndStopsPGAdapterOnShutdown() {
    PGAdapter pgAdapter = null;
    try {
      try (ConfigurableApplicationContext context =
          SpringApplication.run(SampleApplication.class, "--server.port=0")) {
        pgAdapter = context.getBean(PGAdapter.class);
        assertNotNull(pgAdapter.getServer());
        assertTrue(pgAdapter.getServer().isRunning());
        assertTrue(pgAdapter.getServer().getLocalPort() > 0);
        assertTrue(pgAdapter.getConnectionUrl().contains("/my-database?"));
      }
      assertFalse(
          pgAdapter.getServer().isRunning(),
          "PGAdapter should have been stopped by @PreDestroy on shutdown");
    } finally {
      if (pgAdapter != null && pgAdapter.getServer().isRunning()) {
        pgAdapter.stopPGAdapter();
      }
    }
  }
}
