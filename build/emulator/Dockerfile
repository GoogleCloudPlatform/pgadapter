################################################################################
#                                   EMULATOR                                   #
################################################################################
FROM gcr.io/cloud-spanner-emulator/emulator:1.5.62@sha256:b8d3977d9904f5d1b8ba921fc42bb968d75025befd1930d0d497966789f64a9f AS emulator

################################################################################
#                                     PGADAPTER                                #
################################################################################
FROM gcr.io/cloud-spanner-pg-adapter/pgadapter AS pgadapter

# Replace the startup script with one that also starts the emulator.
ADD build/emulator/startup.sh /home/pgadapter/startup.sh
RUN chmod +x /home/pgadapter/startup.sh

# Add the emulator binary.
COPY --from=emulator /emulator_main /emulator/emulator_main
COPY --from=emulator /licenses.txt.gz /emulator/licenses.txt.gz
RUN chmod u+x /emulator/emulator_main

# Expose 5432 (PGAdapter PostgreSQL port) and 9010 (Emulator gRPC port)
EXPOSE 5432 9010

ENV JDK_JAVA_OPTIONS="-XX:+IgnoreUnrecognizedVMOptions -XX:UseAVX=2"

ENTRYPOINT ["/bin/bash", "/home/pgadapter/startup.sh"]
