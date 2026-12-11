<?php

/*
 * Sample for connecting to PGAdapter with the PostgreSQL PDO driver.
 *
 * This sample application shows how to connect to PGAdapter and Cloud Spanner
 * using the PostgreSQL PDO driver. The sample starts PGAdapter in an embedded
 * Docker container and then connects through this container to the Cloud Spanner
 * emulator or real Cloud Spanner.
 *
 * The sample uses the Cloud Spanner emulator by default.
 *
 * This sample requires Docker to be installed on the local environment.
 *
 * Usage (emulator):
 *   php pdo_sample.php
 *
 * Usage (Cloud Spanner):
 *   php pdo_sample.py -p my-project -i my-instance -d my-database
*/

error_reporting(E_ALL ^ E_DEPRECATED);

// Start PGAdapter+Emulator in a Docker container.
[$container_id, $port] = start_pg_adapter();
$rows = null;
$statement = null;
$connection = null;

try {
    // Connect to PGAdapter using the PostgreSQL PDO driver.
    $dsn = sprintf("pgsql:host=127.0.0.1;port=%s;dbname=test", $port);
    $connection = new PDO($dsn);

    // Execute a query on Spanner through PGAdapter.
    $statement = $connection->query("SELECT 'Hello World!' as hello");
    $rows = $statement->fetchAll();

    echo sprintf("Greeting from Cloud Spanner PostgreSQL: %s\n", $rows[0][0]);
} finally {
    // Cleanup resources.
    $rows = null;
    $statement = null;
    $connection = null;
    stop_pg_adapter($container_id);
}

// Starts PGAdapter+Emulator in a Docker container. This setup is useful for development and test
// purposes, but should not be used in production, as the host-to-Docker network bridge can be slow.
// The recommended setup in production for PGAdapter is to run it as a side-car container or directly
// on the host as a Java application. See https://cloud.google.com/spanner/docs/pgadapter-start#run-pgadapter
// for more information.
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