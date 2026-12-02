ARG PGADAPTER_IMAGE=gcr.io/cloud-spanner-pg-adapter/pgadapter

################################################################################
#                                   EMULATOR                                   #
################################################################################
FROM gcr.io/cloud-spanner-emulator/emulator AS emulator

################################################################################
#                                     PGADAPTER                                #
################################################################################
FROM ${PGADAPTER_IMAGE} AS pgadapter

################################################################################
#                                   RELEASE                                    #
################################################################################
# emulator_main dynamically links libc6, libstdc++6, and libgcc-s1, which are
# provided by distroless cc-debian13 without introducing fontconfig or expat.
FROM gcr.io/distroless/cc-debian13:latest

COPY --from=pgadapter /opt/jre /opt/jre
COPY --from=pgadapter /home/pgadapter /home/pgadapter

# Add the emulator gRPC binary directly.
COPY --from=emulator --chmod=0755 /emulator_main /emulator/emulator_main
COPY --from=emulator /licenses.txt.gz /emulator/licenses.txt.gz

# Expose PGAdapter PostgreSQL port and Emulator gRPC port
EXPOSE 5432 9010

WORKDIR /home/pgadapter
ENV JAVA_HOME="/opt/jre"
ENV PATH="/opt/jre/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
ENV JDK_JAVA_OPTIONS="-XX:+IgnoreUnrecognizedVMOptions -XX:UseAVX=2"

ENTRYPOINT ["/opt/jre/bin/java", "-XX:+IgnoreUnrecognizedVMOptions", "-XX:UseAVX=2", "-cp", "pgadapter.jar:lib/*", "com.google.cloud.spanner.pgadapter.EmulatorLauncher"]
