################################################################################
#                                   EMULATOR                                   #
################################################################################
FROM gcr.io/cloud-spanner-emulator/emulator:1.5.62@sha256:b8d3977d9904f5d1b8ba921fc42bb968d75025befd1930d0d497966789f64a9f AS emulator

################################################################################
#                                     PGADAPTER                                #
################################################################################
FROM gcr.io/cloud-spanner-pg-adapter/pgadapter AS pgadapter

# Add the emulator binary (pre-executable 0555 in the upstream emulator image).
COPY --from=emulator /emulator_main /emulator/emulator_main
COPY --from=emulator /licenses.txt.gz /emulator/licenses.txt.gz

WORKDIR /home/pgadapter

# Expose 5432 (PGAdapter PostgreSQL port) and 9010 (Emulator gRPC port)
EXPOSE 5432 9010

ENV JDK_JAVA_OPTIONS="-XX:+IgnoreUnrecognizedVMOptions -XX:UseAVX=2"

ENTRYPOINT ["/usr/bin/java", "-XX:+IgnoreUnrecognizedVMOptions", "-XX:UseAVX=2", "-cp", "/home/pgadapter/pgadapter.jar", "com.google.cloud.spanner.pgadapter.EmulatorServer"]
