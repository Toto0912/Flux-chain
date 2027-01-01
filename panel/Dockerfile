FROM golang:1.23.4 AS build
WORKDIR /src
COPY shared/ shared/
COPY panel/ panel/
WORKDIR /src/panel
ARG PANEL_GO_MOD=readonly
RUN CGO_ENABLED=0 GOWORK=off go build -mod="$PANEL_GO_MOD" -trimpath -ldflags="-s -w" -o /out/panel ./cmd/panel && \
    mkdir -p /layout/var/lib/fluxchain /layout/tmp /layout/app/logs/v2 && \
    chmod 0700 /layout/var/lib/fluxchain /layout/tmp /layout/app/logs/v2

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /usr/share/zoneinfo/ /usr/share/zoneinfo/
COPY --from=build --chown=65532:65532 /layout/ /
COPY --from=build /out/panel /panel
COPY panel/internal/captcha/assets/fonts/OFL.txt LICENSE /licenses/
ENV TZ=Asia/Shanghai LOG_DIR=/app/logs/v2
USER 65532:65532
EXPOSE 6365
ENTRYPOINT ["/panel"]
CMD ["serve"]
