################################################################################
#                                     BUILD                                    #
################################################################################

FROM maven:3-eclipse-temurin-21 AS build

# Copy over build files to docker image.
COPY LICENSE ./
COPY CONTRIBUTING.md ./
COPY README.md ./
COPY NOTIFICATIONS.md ./
COPY logging.properties ./
COPY src src/
COPY pom.xml ./
COPY license-checks.xml ./
COPY java.header ./
# Download dependencies
RUN mvn dependency:go-offline

# Build from source.
RUN mvn package -Passembly -DskipTests

################################################################################
#                                  JRE BUILD                                   #
################################################################################

FROM eclipse-temurin:25-jdk AS jre-build

# Build a minimal Java 25 runtime excluding java.desktop so the runtime image
# does not depend on fontconfig, libexpat1, libfreetype6, or X11 libraries.
RUN jlink \
    --add-modules java.base,java.logging,java.management,java.naming,java.net.http,java.security.jgss,java.security.sasl,java.sql,java.transaction.xa,java.xml,jdk.charsets,jdk.crypto.ec,jdk.jfr,jdk.management,jdk.naming.dns,jdk.net,jdk.unsupported \
    --strip-debug \
    --no-header-files \
    --no-man-pages \
    --compress=zip-6 \
    --output /opt/jre

################################################################################
#                                   RELEASE                                    #
################################################################################

FROM gcr.io/distroless/base-nossl-debian13:nonroot

COPY --from=jre-build --chown=nonroot /opt/jre /opt/jre
COPY --from=build --chown=nonroot target/pgadapter /home/pgadapter
COPY --from=build --chown=nonroot LICENSE /home/pgadapter/
COPY --from=build --chown=nonroot CONTRIBUTING.md /home/pgadapter/
COPY --from=build --chown=nonroot README.md /home/pgadapter/
COPY --from=build --chown=nonroot NOTIFICATIONS.md /home/pgadapter/
COPY --from=build --chown=nonroot logging.properties /home/pgadapter/

# Run as nonroot
USER 65532
WORKDIR /home/pgadapter
ENV JAVA_HOME="/opt/jre"
ENV PATH="/opt/jre/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
ENV JDK_JAVA_OPTIONS="-XX:+IgnoreUnrecognizedVMOptions -XX:UseAVX=2"
ENTRYPOINT ["/opt/jre/bin/java", "-XX:+IgnoreUnrecognizedVMOptions", "-XX:UseAVX=2", "-jar", "pgadapter.jar"]
