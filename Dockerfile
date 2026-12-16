# syntax=docker/dockerfile:1

FROM node:22-alpine AS web-builder
WORKDIR /src/web
COPY web/package.json web/package-lock.json ./
RUN npm ci
COPY web/ ./
RUN npm run build

FROM golang:alpine AS go-builder
ARG VERSION=dev
ENV GOTOOLCHAIN=auto
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
COPY --from=web-builder /src/web/dist ./web/dist
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /out/tachyon ./cmd/tachyon

FROM gcr.io/distroless/static-debian12:nonroot
USER nonroot:nonroot
COPY --from=go-builder /out/tachyon /usr/local/bin/tachyon
EXPOSE 8080
HEALTHCHECK --interval=15s --timeout=3s --start-period=10s --retries=3 \
  CMD ["/usr/local/bin/tachyon", "healthcheck"]
ENTRYPOINT ["/usr/local/bin/tachyon"]
CMD ["serve", "-config", "/etc/tachyon/tachyon.yaml"]
