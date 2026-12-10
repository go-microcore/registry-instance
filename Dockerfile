FROM gcr.io/distroless/static:nonroot
ARG TARGETARCH
WORKDIR /
COPY --chmod=755 bin/registry-instance_linux_${TARGETARCH} /registry-instance
ENTRYPOINT ["/registry-instance"]
CMD ["help"]
