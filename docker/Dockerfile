# Needs the programs of a portable build as amd64/stanxx-server and arm64/stanxx-server,
# see .github/workflows/release.yml.
FROM debian:13-slim AS files
RUN mkdir -p /files/usr/lib /files/data \
    && cp -L /usr/lib/*-linux-gnu/libcrypt.so.1 /files/usr/lib/ \
    && chown 65532:65532 /files/data

# Has the C++ library, OpenSSL and the time zones for cron schedules, but no shell and no libcrypt.
# Runs as user 65532.
FROM gcr.io/distroless/cc-debian13:nonroot
ARG TARGETARCH

# A new volume for /data gets the same owner.
COPY --from=files /files /
COPY ${TARGETARCH}/LICENSE /usr/share/doc/stanxx/LICENSE
COPY ${TARGETARCH}/stanxx-server /usr/local/bin/stanxx-server

# Finds out whether a library is missing.
RUN ["/usr/local/bin/stanxx-server", "--version"]

WORKDIR /data
EXPOSE 4222 8222
ENTRYPOINT ["/usr/local/bin/stanxx-server"]
