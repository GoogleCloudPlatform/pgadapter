/*
Copyright 2023 Google LLC
Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at
    http://www.apache.org/licenses/LICENSE-2.0
Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package pgadapter

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/testcontainers/testcontainers-go"
)

func TestStartWithDefaultCredentials(t *testing.T) {
	for i, config := range []Config{
		{ExecutionEnvironment: &Docker{}},
		{ExecutionEnvironment: &Docker{AlwaysPullImage: true}},
		{ExecutionEnvironment: &Docker{}, Version: "v0.20.0"},
	} {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			runStartTest(t, config)
		})
	}
}

func TestStart(t *testing.T) {
	home, err := os.UserCacheDir()
	if err != nil {
		t.Fatalf("failed to get cache dir: %v", err)
	}
	downloadLocation := filepath.Join(home, "pgadapter-downloads")
	for _, tc := range []struct {
		name               string
		config             Config
		disableDefaultCred bool
	}{
		{
			name:               "docker_emulator",
			config:             Config{ExecutionEnvironment: &Docker{}, ConnectToEmulator: true},
			disableDefaultCred: true,
		},
		{
			name:               "docker_require_authentication",
			config:             Config{ExecutionEnvironment: &Docker{}, RequireAuthentication: true},
			disableDefaultCred: true,
		},
		{
			name:   "java_default",
			config: Config{ExecutionEnvironment: &Java{}},
		},
		{
			name:   "java_download_location",
			config: Config{ExecutionEnvironment: &Java{DownloadSettings: DownloadSettings{DownloadLocation: downloadLocation}}},
		},
		{
			name:   "java_disable_automatic_download",
			config: Config{ExecutionEnvironment: &Java{DownloadSettings: DownloadSettings{DisableAutomaticDownload: true, DownloadLocation: filepath.Join(downloadLocation, "pgadapter-latest")}}},
		},
		{
			name:   "java_pinned_version",
			config: Config{ExecutionEnvironment: &Java{}, Version: "v0.20.0"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.disableDefaultCred {
				// Point ADC at a nonexistent path so Start fails if it attempts to load default credentials.
				t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", filepath.Join(t.TempDir(), "nonexistent.json"))
			}
			runStartTest(t, tc.config)
		})
	}
}

func runStartTest(t *testing.T, config Config) {
	t.Helper()
	pgadapter, err := Start(context.Background(), config)
	if err != nil {
		t.Fatalf("failed to start PGAdapter: %v", err)
	}
	defer func() {
		_ = pgadapter.Stop(context.Background())
	}()
	port, err := pgadapter.GetHostPort()
	if err != nil {
		t.Fatalf("failed to get port from PGAdapter: %v", err)
	}
	if port == 0 {
		t.Fatalf("Port should be non-zero")
	}
	if pgadapter.container != nil {
		inspect, err := pgadapter.container.Inspect(context.Background())
		if err != nil {
			t.Fatalf("failed to inspect PGAdapter container: %v", err)
		}
		bindings := inspect.NetworkSettings.Ports[dockerContainerPort]
		if len(bindings) == 0 {
			t.Fatalf("expected port bindings for %s", dockerPortSpec)
		}
		for p, portBindings := range inspect.NetworkSettings.Ports {
			if p != dockerContainerPort {
				if len(portBindings) > 0 {
					t.Fatalf("unexpected published port bindings for %s: %+v", p, portBindings)
				}
				continue
			}
			for _, b := range portBindings {
				if b.HostIP != loopbackAddr {
					t.Fatalf("expected HostIP %s for %s, got %s", loopbackAddr, p, b.HostIP)
				}
			}
		}
		if (config.ConnectToEmulator || config.RequireAuthentication) && inspect.Config != nil {
			for _, env := range inspect.Config.Env {
				if strings.HasPrefix(env, "GOOGLE_APPLICATION_CREDENTIALS=") {
					t.Fatalf("unexpected credentials env in container: %s", env)
				}
			}
		}
	}

	host := "localhost"
	if pgadapter.container != nil {
		host = loopbackHostIP
	}
	servAddr := net.JoinHostPort(host, strconv.Itoa(port))
	conn, err := net.Dial("tcp", servAddr)
	if err != nil {
		t.Fatalf("Dial failed: %v", err)
	}
	defer conn.Close()
	// Send an invalid startup message. This should validate that we are talking to
	// a working PGAdapter instance.
	err = binary.Write(conn, binary.BigEndian, int32(8))
	if err != nil {
		t.Fatalf("Write length failed: %v", err)
	}
	err = binary.Write(conn, binary.BigEndian, int32(9999))
	if err != nil {
		t.Fatalf("Write startup message failed: %v", err)
	}
	buf := make([]byte, 0, 4096)
	tmp := make([]byte, 256)
	for {
		n, err := conn.Read(tmp)
		if err != nil {
			if err != io.EOF && !strings.Contains(err.Error(), "connection reset by peer") {
				t.Fatalf("Read failed: %v", err)
			}
			break
		}
		buf = append(buf, tmp[:n]...)
	}
	if g, w := len(buf), 42; g != w {
		t.Fatalf("Received unexpected buffer length\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := string(buf[0]), "E"; g != w {
		t.Fatalf("Received unexpected server response type\nGot:  %v\nWant: %v", g, w)
	}
	// The encoded message length does not include the message type, which is 1 byte long.
	if g, w := binary.BigEndian.Uint32(buf[1:5]), uint32(36); g != w {
		t.Fatalf("Received unexpected server response length\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := string(buf[20:35]), "Unknown message"; g != w {
		t.Fatalf("Received unexpected error message\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := string(buf[37]), "X"; g != w {
		t.Fatalf("Missing terminate message\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := binary.BigEndian.Uint32(buf[38:]), uint32(4); g != w {
		t.Fatalf("Received unexpected server response length\nGot:  %v\nWant: %v", g, w)
	}
	err = pgadapter.Stop(context.Background())
	if err != nil {
		msg := err.Error()
		if strings.Contains(msg, "removal of container") && strings.Contains(msg, "is already in progress") {
			// warn and ignore
			t.Logf("container already being removed: %v", err)
		} else {
			t.Fatalf("failed to stop PGAdapter: %v", err)
		}
	}
}

func TestCommand(t *testing.T) {
	for i, exec := range []struct {
		conf    Config
		want    string
		wantErr error
	}{
		{
			Config{ExecutionEnvironment: &Docker{}},
			"docker run -d --rm -p 127.0.0.1::5432 gcr.io/cloud-spanner-pg-adapter/pgadapter ",
			nil,
		},
		{
			Config{ExecutionEnvironment: &Docker{KeepContainer: true}},
			"docker run -d -p 127.0.0.1::5432 gcr.io/cloud-spanner-pg-adapter/pgadapter ",
			nil,
		},
		{
			Config{ExecutionEnvironment: &Docker{}, Port: 9999},
			"docker run -d --rm -p 127.0.0.1:9999:5432 gcr.io/cloud-spanner-pg-adapter/pgadapter ",
			nil,
		},
		{
			Config{ExecutionEnvironment: &Docker{}, Version: "0.20.0"},
			"docker run -d --rm -p 127.0.0.1::5432 gcr.io/cloud-spanner-pg-adapter/pgadapter:0.20.0 ",
			nil,
		},
		{
			Config{ExecutionEnvironment: &Docker{}, Project: "my-project"},
			"docker run -d --rm -p 127.0.0.1::5432 gcr.io/cloud-spanner-pg-adapter/pgadapter -p my-project",
			nil,
		},
		{
			Config{ExecutionEnvironment: &Docker{}, Instance: "my-instance"},
			"",
			fmt.Errorf("you must also set a project when you set an instance"),
		},
		{
			Config{ExecutionEnvironment: &Docker{}, Project: "my-project", Instance: "my-instance"},
			"docker run -d --rm -p 127.0.0.1::5432 gcr.io/cloud-spanner-pg-adapter/pgadapter -p my-project -i my-instance",
			nil,
		},
		{
			Config{ExecutionEnvironment: &Docker{}, Database: "my-database"},
			"",
			fmt.Errorf("you must also set an instance when you set a database"),
		},
		{
			Config{ExecutionEnvironment: &Docker{}, Project: "my-project", Instance: "my-instance", Database: "my-database"},
			"docker run -d --rm -p 127.0.0.1::5432 gcr.io/cloud-spanner-pg-adapter/pgadapter -p my-project -i my-instance -d my-database",
			nil,
		},
		{
			Config{ExecutionEnvironment: &Docker{}, RequireAuthentication: true},
			"docker run -d --rm -p 127.0.0.1::5432 gcr.io/cloud-spanner-pg-adapter/pgadapter -a",
			nil,
		},
		{
			Config{ExecutionEnvironment: &Docker{}, CredentialsFile: "/path/to/credentials.json"},
			"docker run -d --rm -p 127.0.0.1::5432 -v /path/to/credentials.json:/credentials.json:ro gcr.io/cloud-spanner-pg-adapter/pgadapter -c /credentials.json",
			nil,
		},
		{
			Config{ExecutionEnvironment: &Docker{}, CredentialsFile: "/path/to/credentials.json", RequireAuthentication: true},
			"",
			fmt.Errorf("cannot set both a credentials file and require authentication"),
		},
		{
			Config{ExecutionEnvironment: &Docker{}, MinSessions: 100, MaxSessions: 50},
			"",
			fmt.Errorf("MaxSessions must be >= MinSessions"),
		},
		{
			Config{ExecutionEnvironment: &Docker{}, MinSessions: -1},
			"",
			fmt.Errorf("MinSessions must be non-negative"),
		},
		{
			Config{ExecutionEnvironment: &Docker{}, MaxSessions: -1},
			"",
			fmt.Errorf("MaxSessions must be non-negative"),
		},
		{
			Config{ExecutionEnvironment: &Docker{}, NumChannels: -1},
			"",
			fmt.Errorf("NumChannels must be non-negative"),
		},
		{
			Config{ExecutionEnvironment: &Docker{}, MinSessions: 50, MaxSessions: 100},
			"docker run -d --rm -p 127.0.0.1::5432 gcr.io/cloud-spanner-pg-adapter/pgadapter -r minSessions=50;maxSessions=100;",
			nil,
		},
		{
			Config{ExecutionEnvironment: &Docker{}, NumChannels: 10},
			"docker run -d --rm -p 127.0.0.1::5432 gcr.io/cloud-spanner-pg-adapter/pgadapter -r numChannels=10;",
			nil,
		},
		{
			Config{ExecutionEnvironment: &Java{DownloadSettings: DownloadSettings{DownloadLocation: "/opt/pgadapter"}}},
			"java -XX:+IgnoreUnrecognizedVMOptions -XX:UseAVX=2 -jar /opt/pgadapter/pgadapter.jar ",
			nil,
		},
		{
			Config{
				ExecutionEnvironment: &Java{DownloadSettings: DownloadSettings{DownloadLocation: "/opt/pgadapter/"}},
				Project:              "my-project",
				Instance:             "my-instance",
			},
			"java -XX:+IgnoreUnrecognizedVMOptions -XX:UseAVX=2 -jar /opt/pgadapter/pgadapter.jar -p my-project -i my-instance",
			nil,
		},
	} {
		cmd, err := exec.conf.ExecutionEnvironment.Command(exec.conf)
		if (exec.wantErr == nil && err != nil) || (exec.wantErr != nil && err == nil) || (exec.wantErr != nil && err != nil && exec.wantErr.Error() != err.Error()) {
			t.Errorf("%d: error mismatch\n Got: %v\nWant: %v", i, err, exec.wantErr)
		}
		if g, w := cmd, exec.want; g != w {
			t.Errorf("%d: command mismatch\n Got: %v\nWant: %v", i, g, w)
		}
	}
}

func TestBuildJavaCommandArgs(t *testing.T) {
	gotDynamic := buildJavaCommandArgs("/opt/pgadapter/pgadapter.jar", []string{"-p", "my-project"}, 54321, false)
	wantDynamic := []string{"-XX:+IgnoreUnrecognizedVMOptions", "-XX:UseAVX=2", "-jar", "/opt/pgadapter/pgadapter.jar", "-p", "my-project", "-s", "54321"}
	if !reflect.DeepEqual(gotDynamic, wantDynamic) {
		t.Errorf("dynamic port args mismatch\n Got: %v\nWant: %v", gotDynamic, wantDynamic)
	}

	gotFixed := buildJavaCommandArgs("/opt/pgadapter/pgadapter.jar", []string{"-p", "my-project"}, 5432, true)
	wantFixed := []string{"-XX:+IgnoreUnrecognizedVMOptions", "-XX:UseAVX=2", "-jar", "/opt/pgadapter/pgadapter.jar", "-p", "my-project"}
	if !reflect.DeepEqual(gotFixed, wantFixed) {
		t.Errorf("fixed port args mismatch\n Got: %v\nWant: %v", gotFixed, wantFixed)
	}
}

func TestBuildDockerContainerRequest(t *testing.T) {
	wantLoopback := netip.MustParseAddr("127.0.0.1")
	wantPort := network.MustParsePort("5432/tcp")

	for _, tc := range []struct {
		name            string
		config          Config
		cmd             []string
		credentialsFile string
		initialHostCfg  *container.HostConfig
		wantImage       string
		wantAutoRemove  bool
		wantCredsFile   bool
		wantCmd         []string
	}{
		{
			name:            "default binds loopback with credentials",
			config:          Config{ExecutionEnvironment: &Docker{}},
			cmd:             []string{"-p", "my-project", "-x"},
			credentialsFile: "/tmp/creds.json",
			wantImage:       dockerImage,
			wantAutoRemove:  true,
			wantCredsFile:   true,
			wantCmd:         []string{"-p", "my-project", "-x"},
		},
		{
			name:            "keep container and pinned version still binds loopback",
			config:          Config{ExecutionEnvironment: &Docker{KeepContainer: true, AlwaysPullImage: true}, Version: "v0.20.0"},
			cmd:             []string{"-x"},
			credentialsFile: "/tmp/creds.json",
			wantImage:       dockerImage + ":v0.20.0",
			wantAutoRemove:  false,
			wantCredsFile:   true,
			wantCmd:         []string{"-x"},
		},
		{
			name:            "emulator mode binds loopback without credentials or cmd",
			config:          Config{ExecutionEnvironment: &Docker{}, ConnectToEmulator: true},
			cmd:             []string{"-x"},
			credentialsFile: "/tmp/creds.json",
			wantImage:       dockerImageWithEmulator,
			wantAutoRemove:  true,
			wantCredsFile:   false,
			wantCmd:         nil,
		},
		{
			name:            "require authentication skips credentials file and binds loopback",
			config:          Config{ExecutionEnvironment: &Docker{}, RequireAuthentication: true},
			cmd:             []string{"-a", "-x"},
			credentialsFile: "/tmp/creds.json",
			wantImage:       dockerImage,
			wantAutoRemove:  true,
			wantCredsFile:   false,
			wantCmd:         []string{"-a", "-x"},
		},
		{
			name:            "overrides pre-existing wildcard port binding with loopback",
			config:          Config{ExecutionEnvironment: &Docker{}},
			cmd:             []string{"-x"},
			credentialsFile: "/tmp/creds.json",
			initialHostCfg: &container.HostConfig{
				PortBindings: network.PortMap{
					wantPort: {{HostIP: netip.MustParseAddr("0.0.0.0"), HostPort: "5432"}},
				},
			},
			wantImage:      dockerImage,
			wantAutoRemove: true,
			wantCredsFile:  true,
			wantCmd:        []string{"-x"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := buildDockerContainerRequest(tc.config, tc.cmd, tc.credentialsFile)
			if req.Image != tc.wantImage {
				t.Errorf("image mismatch\n Got: %s\nWant: %s", req.Image, tc.wantImage)
			}
			if wantAlwaysPull := tc.config.ExecutionEnvironment.(*Docker).AlwaysPullImage; req.AlwaysPullImage != wantAlwaysPull {
				t.Errorf("AlwaysPullImage mismatch\n Got: %v\nWant: %v", req.AlwaysPullImage, wantAlwaysPull)
			}
			if !reflect.DeepEqual(req.ExposedPorts, []string{"5432/tcp"}) {
				t.Errorf("exposed ports mismatch\n Got: %v\nWant: [5432/tcp]", req.ExposedPorts)
			}
			if !reflect.DeepEqual(req.Cmd, tc.wantCmd) {
				t.Errorf("cmd mismatch\n Got: %v\nWant: %v", req.Cmd, tc.wantCmd)
			}
			if req.HostConfigModifier == nil {
				t.Fatalf("HostConfigModifier must not be nil")
			}

			hc := tc.initialHostCfg
			if hc == nil {
				hc = &container.HostConfig{}
			}
			req.HostConfigModifier(hc)

			if hc.AutoRemove != tc.wantAutoRemove {
				t.Errorf("AutoRemove mismatch\n Got: %v\nWant: %v", hc.AutoRemove, tc.wantAutoRemove)
			}
			bindings := hc.PortBindings[wantPort]
			wantBindings := []network.PortBinding{
				{
					HostIP:   wantLoopback,
					HostPort: "0",
				},
			}
			if !reflect.DeepEqual(bindings, wantBindings) {
				t.Errorf("PortBindings[%s] mismatch\n Got: %+v\nWant: %+v", wantPort, bindings, wantBindings)
			}

			if tc.wantCredsFile {
				if len(req.Files) != 1 || req.Files[0].HostFilePath != tc.credentialsFile || req.Files[0].ContainerFilePath != "/credentials.json" {
					t.Errorf("unexpected credentials files: %+v", req.Files)
				}
				if req.Env["GOOGLE_APPLICATION_CREDENTIALS"] != "/credentials.json" {
					t.Errorf("unexpected GOOGLE_APPLICATION_CREDENTIALS env: %+v", req.Env)
				}
			} else {
				if len(req.Files) != 0 {
					t.Errorf("expected no files mounted, got: %+v", req.Files)
				}
				if len(req.Env) != 0 {
					t.Errorf("expected no env vars, got: %+v", req.Env)
				}
			}
		})
	}
}

func TestShouldLoadDefaultCredentials(t *testing.T) {
	for _, tc := range []struct {
		name   string
		config Config
		want   bool
	}{
		{
			name:   "default config loads ADC",
			config: Config{ExecutionEnvironment: &Docker{}},
			want:   true,
		},
		{
			name:   "explicit credentials file skips ADC",
			config: Config{ExecutionEnvironment: &Docker{}, CredentialsFile: "/path/to/credentials.json"},
			want:   false,
		},
		{
			name:   "emulator mode skips ADC",
			config: Config{ExecutionEnvironment: &Docker{}, ConnectToEmulator: true},
			want:   false,
		},
		{
			name:   "require authentication skips ADC",
			config: Config{ExecutionEnvironment: &Docker{}, RequireAuthentication: true},
			want:   false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := shouldLoadDefaultCredentials(tc.config); got != tc.want {
				t.Errorf("shouldLoadDefaultCredentials(%+v) = %v, want %v", tc.config, got, tc.want)
			}
		})
	}
}

type fakeTerminateContainer struct {
	testcontainers.Container
	called  bool
	ctxErr  error
	hasDead bool
}

func (f *fakeTerminateContainer) Terminate(ctx context.Context, _ ...testcontainers.TerminateOption) error {
	f.called = true
	f.ctxErr = ctx.Err()
	_, f.hasDead = ctx.Deadline()
	return nil
}

func TestTerminateContainer(t *testing.T) {
	t.Run("nil container is a no-op", func(t *testing.T) {
		terminateContainer(nil)
	})

	t.Run("uses detached context with timeout", func(t *testing.T) {
		fake := &fakeTerminateContainer{}
		terminateContainer(fake)
		if !fake.called {
			t.Fatalf("expected Terminate to be called")
		}
		if fake.ctxErr != nil {
			t.Fatalf("expected active context during Terminate, got err: %v", fake.ctxErr)
		}
		if !fake.hasDead {
			t.Fatalf("expected cleanup context to have a deadline")
		}
	})
}

func TestWaitForPortLoopback(t *testing.T) {
	t.Run("succeeds for listening port", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("failed to start loopback listener: %v", err)
		}
		defer ln.Close()

		done := make(chan struct{})
		go func() {
			defer close(done)
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			defer conn.Close()
			// Keep the socket open silently, matching PGAdapter's behavior before a startup message.
			buf := make([]byte, 1)
			_, _ = conn.Read(buf)
		}()

		port := ln.Addr().(*net.TCPAddr).Port
		if err := waitForPort(loopbackHostIP, port, 0, 10*time.Millisecond, 5); err != nil {
			t.Fatalf("waitForPort failed against loopback listener: %v", err)
		}
		<-done
	})

	t.Run("returns error for unused port", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("failed to reserve temporary loopback port: %v", err)
		}
		unusedPort := ln.Addr().(*net.TCPAddr).Port
		if err := ln.Close(); err != nil {
			t.Fatalf("failed to close temporary listener: %v", err)
		}

		if err := waitForPort(loopbackHostIP, unusedPort, 0, 5*time.Millisecond, 2); err == nil {
			t.Fatalf("expected waitForPort to return an error for unused port %d", unusedPort)
		}
	})
}
