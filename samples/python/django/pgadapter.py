# Copyright 2023 Google LLC All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Utility for starting and stopping PGAdapter in an embedded container

Defines functions for starting and stopping PGAdapter in an embedded Docker
container. Requires that Docker is installed on the local system.
"""

import io
import json
import os
import socket
import tarfile
import time
import google.auth
import google.oauth2.credentials
import google.oauth2.service_account
from testcontainers.core.container import DockerContainer
from testcontainers.core.waiting_utils import wait_for_logs

# Global variables for the in-process PGAdapter instance.
in_process_pgadapter_host = None
in_process_pgadapter_port = None


def start_pgadapter(project: str,
                    instance: str,
                    emulator: bool = False,
                    credentials: str = None,
                    # Django 6 requires PostgreSQL 15 or later. PGAdapter by default claims
                    # to be PostgreSQL 14.1, so we instruct it to report version 15.0.
                    options: str = "-v 15.0") -> (DockerContainer, str):
  """Starts PGAdapter in an embedded Docker container

  Starts PGAdapter in an embedded Docker container and returns the TCP port
  number where PGAdapter is listening for incoming connections. You can Use any
  standard PostgreSQL driver to connect to this port.

  Parameters
  ----------
  project : str
      The Google Cloud project that PGAdapter should connect to.
  instance : str
      The Cloud Spanner instance that PGAdapter should connect to.
  emulator: bool
      Whether PGAdapter should connect to the Cloud Spanner emulator or real
      Cloud Spanner.
  credentials : str or None
      The credentials file that PGAdapter should use. If None, then this
      function will try to load the default credentials from the environment.
  options : str or None
      Additional command-line options to pass to PGAdapter. Defaults to
      "-v 15.0" because Django 6 requires PostgreSQL 15 or later, whereas
      PGAdapter defaults to claiming version 14.1.

  Returns
  -------
  container, port : tuple[DockerContainer, str]
      The Docker container running PGAdapter and
      the port where PGAdapter is listening. Connect to this port on localhost
      with a standard PostgreSQL driver to connect to Cloud Spanner.
  """

  command = "-p " + project + " -i " + instance
  if options:
    command += " " + options

  if emulator:
    # Start PGAdapter with the Cloud Spanner emulator in a Docker container
    container =(
      DockerContainer("gcr.io/cloud-spanner-pg-adapter/pgadapter-emulator")
      .with_exposed_ports(5432)
      .with_command(command))
    container.start()
  else:
    # Start PGAdapter in a Docker container
    container = DockerContainer("gcr.io/cloud-spanner-pg-adapter/pgadapter") \
      .with_exposed_ports(5432) \
      .with_command(command
                    + " -x -c /credentials.json")
    container.start()
    # Determine the credentials that should be used by PGAdapter and write these
    # to a file in the container without requiring a shell.
    credentials_info = _determine_credentials(credentials)
    _write_credentials_to_container(container, credentials_info)
  # Wait until PGAdapter has started and is listening on the exposed port.
  wait_for_logs(container, "PostgreSQL version:")
  port = container.get_exposed_port("5432")
  _wait_for_port(port=int(port))

  global in_process_pgadapter_host
  global in_process_pgadapter_port
  in_process_pgadapter_port = port
  in_process_pgadapter_host = "127.0.0.1"

  return container, port


def _write_credentials_to_container(container: DockerContainer,
                                    credentials_info: dict):
  payload = json.dumps(credentials_info, indent=0).encode("utf-8")
  tar_stream = io.BytesIO()
  with tarfile.open(fileobj=tar_stream, mode="w") as tar:
    tar_info = tarfile.TarInfo(name="credentials.json")
    tar_info.size = len(payload)
    tar_info.mode = 0o400
    tar_info.uid = 0
    tar_info.gid = 0
    tar.addfile(tar_info, io.BytesIO(payload))
  container.get_wrapped_container().put_archive("/", tar_stream.getvalue())


def _determine_credentials(credentials: str):
  if credentials is None:
    explicit_file = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")
  else:
    explicit_file = credentials
  if explicit_file is None:
    credentials, _ = google.auth.default()
    if type(credentials).__name__ == \
       google.oauth2.credentials.Credentials.__name__:
      info = json.loads(credentials.to_json())
      info["type"] = "authorized_user"
    else:
      raise ValueError("GOOGLE_APPLICATION_CREDENTIALS has not been set "
                       "and no explicit credentials were supplied")
  else:
    with io.open(explicit_file, "r") as file_obj:
      info = json.load(file_obj)
  return info


def _wait_for_port(port: int, poll_interval: float = 0.1, timeout: float = 5.0):
  start = time.time()
  while True:
    try:
      with socket.create_connection(("localhost", port), timeout=timeout):
        break
    except OSError:
      duration = time.time() - start
      if timeout and duration > timeout:
        raise TimeoutError("container did not listen on port {} in {} seconds"
                           .format(port, timeout))
      time.sleep(poll_interval)
