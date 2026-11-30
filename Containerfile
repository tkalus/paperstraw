FROM gcr.io/distroless/static-debian13:nonroot
ARG TARGETARCH
COPY release-bin/linux-${TARGETARCH} /paperstraw
ENTRYPOINT ["/paperstraw"]
