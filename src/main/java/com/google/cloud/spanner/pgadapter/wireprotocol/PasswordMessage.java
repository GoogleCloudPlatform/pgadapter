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

package com.google.cloud.spanner.pgadapter.wireprotocol;

import static com.google.cloud.spanner.pgadapter.wireprotocol.StartupMessage.DATABASE_KEY;
import static com.google.cloud.spanner.pgadapter.wireprotocol.StartupMessage.createConnectionAndSendStartupMessage;

import com.google.api.client.http.HttpTransport;
import com.google.api.client.http.LowLevelHttpRequest;
import com.google.api.client.util.Strings;
import com.google.api.core.InternalApi;
import com.google.auth.Credentials;
import com.google.auth.http.HttpTransportFactory;
import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.OAuth2Credentials;
import com.google.auth.oauth2.ServiceAccountCredentials;
import com.google.cloud.spanner.pgadapter.ConnectionHandler;
import com.google.cloud.spanner.pgadapter.ConnectionHandler.ConnectionStatus;
import com.google.cloud.spanner.pgadapter.error.PGException;
import com.google.cloud.spanner.pgadapter.error.SQLState;
import com.google.cloud.spanner.pgadapter.error.Severity;
import com.google.cloud.spanner.pgadapter.wireoutput.ErrorResponse;
import com.google.cloud.spanner.pgadapter.wireoutput.TerminateResponse;
import com.google.common.annotations.VisibleForTesting;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.text.MessageFormat;
import java.util.Map;

/**
 * PGAdapter will convert a password message into gRPC authentication in the following ways:
 *
 * <ol>
 *   <li>If the username is 'oauth2' the password will be interpreted as an OAuth2 token.
 *   <li>If the password is a JSON object, PGAdapter will try to construct service account
 *       credentials from it. The username will be ignored.
 *   <li>If the username is an email address and the password contains a private key section,
 *       PGAdapter will construct a service account from the email address and private key.
 * </ol>
 */
@InternalApi
public class PasswordMessage extends ControlMessage {

  /**
   * {@link HttpTransportFactory} that rejects all outbound HTTP requests. Client-supplied service
   * account credentials sign JWTs locally and never need to call an external token endpoint.
   */
  private static final class DenyAllHttpTransportFactory implements HttpTransportFactory {
    static final DenyAllHttpTransportFactory INSTANCE = new DenyAllHttpTransportFactory();
    private static final HttpTransport TRANSPORT = new DenyAllHttpTransport();

    private DenyAllHttpTransportFactory() {}

    @Override
    public HttpTransport create() {
      return TRANSPORT;
    }
  }

  private static final class DenyAllHttpTransport extends HttpTransport {
    @Override
    protected LowLevelHttpRequest buildRequest(String method, String url) throws IOException {
      throw new IOException("Outbound HTTP requests are disabled for client-supplied credentials.");
    }
  }

  static final int MAX_PASSWORD_LENGTH = 1024 * 1024;
  private static final int MIN_PASSWORD_LENGTH = 5;

  private static final String USER_KEY = "user";
  protected static final char IDENTIFIER = 'p';

  private final Map<String, String> parameters;
  private final String username;
  private final String password;

  public PasswordMessage(ConnectionHandler connection, Map<String, String> parameters)
      throws Exception {
    super(connection, MIN_PASSWORD_LENGTH, MAX_PASSWORD_LENGTH, "Password");
    this.parameters = parameters;
    this.username = parameters.get(USER_KEY);
    this.password = this.readAll();
  }

  protected void sendPayload() throws Exception {
    if (!useAuthentication()) {
      new ErrorResponse(
              this.connection,
              PGException.newBuilder("Received PasswordMessage while authentication is disabled.")
                  .setSQLState(SQLState.ProtocolViolation)
                  .setSeverity(Severity.ERROR)
                  .build())
          .send(false);
      new TerminateResponse(this.outputStream).send();
      this.connection.setStatus(ConnectionStatus.TERMINATED);
      return;
    }

    Credentials credentials = checkCredentials(this.username, this.password);
    if (credentials == null) {
      new ErrorResponse(
              this.connection,
              PGException.newBuilder("Invalid credentials received.")
                  .setHints(
                      "PGAdapter expects credentials to be one of the following:\n"
                          + "1. Username contains the fixed string 'oauth2' and the password field contains a valid OAuth2 token.\n"
                          + "2. Username contains any string and the password field contains the JSON payload of a service account credentials file. Note: Only service account JSON files are supported; use an OAuth2 access token with username 'oauth2' for user accounts.\n"
                          + "3. Username contains the email address of a service account and the password contains the corresponding private key for the service account.")
                  .setSQLState(SQLState.InvalidPassword)
                  .setSeverity(Severity.ERROR)
                  .build())
          .send(false);
      new TerminateResponse(this.outputStream).send();
      this.connection.setStatus(ConnectionStatus.TERMINATED);
    } else {
      createConnectionAndSendStartupMessage(
          this.connection, this.parameters.get(DATABASE_KEY), this.parameters, credentials);
    }
  }

  private boolean useAuthentication() {
    return this.connection.getServer().getOptions().shouldAuthenticate();
  }

  @VisibleForTesting
  static Credentials checkCredentials(String username, String password) {
    if (Strings.isNullOrEmpty(password) || password.indexOf('\0') >= 0) {
      return null;
    }

    if (!Strings.isNullOrEmpty(username) && username.equalsIgnoreCase("oauth2")) {
      if (password.trim().isEmpty()) {
        return null;
      }
      return OAuth2Credentials.create(new AccessToken(password, null));
    }

    if (password.trim().startsWith("{")) {
      return tryParseServiceAccountJsonCredentials(password);
    }

    // A raw private key is only allowed when the username is a service account email address.
    if (!Strings.isNullOrEmpty(username) && username.indexOf('@') > -1) {
      return tryParsePrivateKeyCredentials(username, password);
    }

    return null;
  }

  private static Credentials tryParseServiceAccountJsonCredentials(String password) {
    // Only service account JSON files are supported here because they sign JWTs locally and never
    // make outbound HTTP requests.
    try {
      ServiceAccountCredentials credentials =
          ServiceAccountCredentials.fromStream(
              new ByteArrayInputStream(password.getBytes(StandardCharsets.UTF_8)),
              DenyAllHttpTransportFactory.INSTANCE);
      return credentials.toBuilder()
          .setTokenServerUri(null)
          .setServiceAccountUser(null)
          .setUseJwtAccessWithScope(true)
          .setDefaultRetriesEnabled(false)
          .build();
    } catch (IOException | RuntimeException exception) {
      return null;
    }
  }

  private static Credentials tryParsePrivateKeyCredentials(String username, String password) {
    try {
      String privateKeyText = password.replace("\\n", "\n");
      return ServiceAccountCredentials.newBuilder()
          .setClientEmail(username)
          .setPrivateKeyString(privateKeyText)
          .setHttpTransportFactory(DenyAllHttpTransportFactory.INSTANCE)
          .setUseJwtAccessWithScope(true)
          .setDefaultRetriesEnabled(false)
          .build();
    } catch (IOException | RuntimeException exception) {
      return null;
    }
  }

  @Override
  protected int getMaxMessageLength() {
    return MAX_PASSWORD_LENGTH;
  }

  @Override
  protected String getMessageName() {
    return "Password Exchange";
  }

  @Override
  protected String getPayloadString() {
    return new MessageFormat("Length: {0}, " + "Username: {1}, " + "Password: {2}")
        .format(new Object[] {this.length, this.username, "<REDACTED>"});
  }

  @Override
  public String getIdentifier() {
    return String.valueOf(IDENTIFIER);
  }

  public String getUsername() {
    return this.username;
  }

  public String getPassword() {
    return this.password;
  }
}
