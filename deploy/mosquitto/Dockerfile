# Optional podman image for hosts whose AppArmor policy attaches to
# /usr/sbin/mosquitto and denies the broker read access to its own config.
#
# Build and use with:
#   podman build -t localhost/orchestreca_mosquitto:local deploy/mosquitto
#   MOSQUITTO_IMAGE=localhost/orchestreca_mosquitto:local podman-compose up -d
#
# The default compose image remains eclipse-mosquitto:2; this file only renames
# the broker binary so the host path-based profile no longer matches.
FROM docker.io/library/eclipse-mosquitto:2
RUN cp /usr/sbin/mosquitto /usr/local/bin/mosquitto-broker
CMD ["/usr/local/bin/mosquitto-broker", "-c", "/mosquitto/config/mosquitto.conf"]
