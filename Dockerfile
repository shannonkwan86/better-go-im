FROM scratch
COPY bin/linux/logic bin/linux/gateway /
USER 65532:65532
CMD ["/logic"]
