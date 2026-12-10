<?php

// Copyright 2025 Google LLC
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

error_reporting(E_ALL ^ E_DEPRECATED);
require '../vendor/autoload.php';
require '../samples/create_tables.php';
require '../samples/create_connection.php';
require '../samples/write_data_with_dml.php';
require '../samples/write_data_with_dml_batch.php';
require '../samples/write_data_with_copy.php';
require '../samples/query_data.php';
require '../samples/query_data_with_parameter.php';
require '../samples/statement_timeout.php';
require '../samples/add_column.php';
require '../samples/ddl_batch.php';
require '../samples/update_data_with_copy.php';
require '../samples/query_data_with_new_column.php';
require '../samples/update_data_with_transaction.php';
require '../samples/tags.php';
require '../samples/read_only_transaction.php';
require '../samples/data_boost.php';
require '../samples/partitioned_dml.php';

use PHPUnit\Framework\TestCase;

class SamplesTest extends TestCase
{
    private ?string $container_id = null;

    protected function tearDown(): void
    {
        if ($this->container_id !== null) {
            stop_pg_adapter($this->container_id);
            $this->container_id = null;
        }
    }

    function test_run_samples(): void
    {
        [$this->container_id, $port] = start_pg_adapter();
        $host = "127.0.0.1";
        $database = "test-database";

        ob_start();
        create_tables($host, $port, $database);
        $this->assertEquals("Created Singers & Albums tables in database: [test-database]\n", ob_get_clean());

        ob_start();
        create_connection($host, $port, $database);
        $this->assertEquals("Greeting from Cloud Spanner PostgreSQL: Hello world!\n", ob_get_clean());

        ob_start();
        write_data_with_dml($host, $port, $database);
        $this->assertEquals("4 records inserted\n", ob_get_clean());

        ob_start();
        write_data_with_dml_batch($host, $port, $database);
        $this->assertEquals("{1,1,1} records inserted\n", ob_get_clean());

        ob_start();
        write_data_with_copy($host, $port, $database);
        $this->assertEquals("Copied 5 singers\nCopied 5 albums\n", ob_get_clean());

        ob_start();
        query_data($host, $port, $database);
        $this->assertEquals("1\t1\tTotal Junk\n"
            ."1\t2\tGo, Go, Go\n"
            ."2\t1\tGreen\n"
            ."2\t2\tForever Hold Your Peace\n"
            ."2\t3\tTerrified\n",
            ob_get_clean());

        ob_start();
        query_data_with_parameter($host, $port, $database);
        $this->assertEquals("12\tMelissa\tGarcia\n", ob_get_clean());

        ob_start();
        query_with_timeout($host, $port, $database);
        $this->assertEquals("", ob_get_clean());

        ob_start();
        add_column($host, $port, $database);
        $this->assertEquals("Added marketing_budget column\n", ob_get_clean());

        ob_start();
        ddl_batch($host, $port, $database);
        $this->assertEquals("Added venues and concerts tables\n", ob_get_clean());

        ob_start();
        update_data_with_copy($host, $port, $database);
        $this->assertEquals("Updated 2 albums\n", ob_get_clean());

        ob_start();
        query_data_with_new_column($host, $port, $database);
        $this->assertEquals("1\t1\t100000\n"
            ."1\t2\t\n"
            ."2\t1\t\n"
            ."2\t2\t500000\n"
            ."2\t3\t\n",
            ob_get_clean());

        ob_start();
        update_data_with_transaction($host, $port, $database);
        $this->assertEquals("Transferred marketing budget from Album 2 to Album 1\n", ob_get_clean());

        ob_start();
        tags($host, $port, $database);
        $this->assertEquals("Reduced marketing budget\n", ob_get_clean());
        
        ob_start();
        read_only_transaction($host, $port, $database);
        $this->assertEquals(
            "1\t1\tTotal Junk\n"
            ."1\t2\tGo, Go, Go\n"
            ."2\t1\tGreen\n"
            ."2\t2\tForever Hold Your Peace\n"
            ."2\t3\tTerrified\n"
            ."2\t2\tForever Hold Your Peace\n"
            ."1\t2\tGo, Go, Go\n"
            ."2\t1\tGreen\n"
            ."2\t3\tTerrified\n"
            ."1\t1\tTotal Junk\n",
            ob_get_clean());

        ob_start();
        data_boost($host, $port, $database);
        $this->assertStringContainsString("17\tEthan\tMiller\n", ob_get_clean());

        ob_start();
        execute_partitioned_dml($host, $port, $database);
        $this->assertEquals("Updated at least 3 albums\n", ob_get_clean());
    }
    
}

function start_pg_adapter(): array
{
    // The 'pgadapter-emulator' Docker image is a combined Docker image of PGAdapter + the Spanner emulator.
    // This Docker image automatically creates any Spanner instance and database that you try to connect to,
    // which means that you don't have to manually create the instance/database before connecting to it.
    [$exit_code, $stdout, $stderr] = run_docker_command([
        'run', '-d', '--rm', '-p', '127.0.0.1::5432',
        'gcr.io/cloud-spanner-pg-adapter/pgadapter-emulator',
    ]);
    $container_id = trim($stdout);
    if ($exit_code !== 0 || !preg_match('/^[a-f0-9]+$/i', $container_id)) {
        throw new RuntimeException("Failed to start PGAdapter container: {$stderr}");
    }

    try {
        // Get the mapped host port of port '5432' in the container and use that port number to connect
        // to PGAdapter using the PHP PDO driver.
        [$port_exit_code, $port_stdout, $port_stderr] = run_docker_command(['port', $container_id, '5432/tcp']);
        if ($port_exit_code !== 0 || !preg_match('/:([1-9]\d*)\s*$/m', $port_stdout, $matches)) {
            throw new RuntimeException(
                "Failed to determine mapped port for PGAdapter container: {$port_stderr}{$port_stdout}"
            );
        }
        $port = $matches[1];

        // Wait until PGAdapter logs that it has started listening.
        $deadline = microtime(true) + 60.0;
        $logs = '';
        while (microtime(true) < $deadline) {
            [, $logs_stdout, $logs_stderr] = run_docker_command(['logs', $container_id]);
            $logs = $logs_stdout . $logs_stderr;
            if (str_contains($logs, 'Server started on port')) {
                return [$container_id, $port];
            }
            [$inspect_exit_code, $running_state] = run_docker_command([
                'inspect', '-f', '{{.State.Running}}', $container_id,
            ]);
            if ($inspect_exit_code !== 0 || trim($running_state) !== 'true') {
                throw new RuntimeException("PGAdapter container exited before becoming ready:\n{$logs}");
            }
            usleep(250_000);
        }
        throw new RuntimeException("Timed out waiting for PGAdapter container to start:\n{$logs}");
    } catch (Throwable $exception) {
        stop_pg_adapter($container_id);
        throw $exception;
    }
}

function stop_pg_adapter(string $container_id): void
{
    try {
        run_docker_command(['stop', $container_id]);
    } catch (Throwable) {
        // Best-effort cleanup; suppress secondary exceptions to preserve any primary error.
    }
}

function run_docker_command(array $arguments): array
{
    $stderr_stream = tmpfile();
    if ($stderr_stream === false) {
        throw new RuntimeException('Failed to create temporary stream for docker stderr.');
    }
    try {
        $process = proc_open(
            array_merge(['docker'], $arguments),
            [0 => ['pipe', 'r'], 1 => ['pipe', 'w'], 2 => $stderr_stream],
            $pipes
        );
        if (!is_resource($process)) {
            throw new RuntimeException('Failed to execute docker command.');
        }
        fclose($pipes[0]);
        $stdout = stream_get_contents($pipes[1]);
        fclose($pipes[1]);
        $exit_code = proc_close($process);
        rewind($stderr_stream);
        $stderr = stream_get_contents($stderr_stream);
        return [$exit_code, $stdout === false ? '' : $stdout, $stderr === false ? '' : $stderr];
    } finally {
        fclose($stderr_stream);
    }
}
