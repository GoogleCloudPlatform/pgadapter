################################################################################
#                                   EMULATOR                                   #
################################################################################
FROM gcr.io/cloud-spanner-emulator/emulator:1.5.59@sha256:5f71fecd6330211789b75065ade9587d67b3a6b4678e7e5408e42c22f778c63e AS emulator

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
