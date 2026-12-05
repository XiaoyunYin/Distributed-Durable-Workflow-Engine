FROM golang:1.27.4-bookworm@sha256:4fa7c968ba93f1635670522dbb01a2c78150443e1385746924566079f36570ea AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY cmd ./cmd
COPY internal ./internal
COPY migrations ./migrations
ENV CGO_ENABLED=0 GOMAXPROCS=2
RUN go build -p 1 -mod=readonly -trimpath -buildvcs=false -o /out/runtime ./cmd/runtime \
 && go build -p 1 -mod=readonly -trimpath -buildvcs=false -o /out/j6-witness ./cmd/j6-witness \
 && go build -p 1 -mod=readonly -trimpath -buildvcs=false -o /out/j2-sender ./cmd/j2-sender

FROM scratch AS runtime
ARG REVISION
LABEL org.opencontainers.image.revision=$REVISION
COPY --from=build /out/ /
USER 65532:65532
ENTRYPOINT ["/runtime"]

FROM python:3.12.7-slim-bookworm@sha256:60d9996b6a8a3689d36db740b49f4327be3be09a21122bd02fb8895abb38b50d AS worker
ARG REVISION
LABEL org.opencontainers.image.revision=$REVISION
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONPATH=/app/python
WORKDIR /app
COPY requirements-worker.txt ./
RUN pip install --no-cache-dir --require-hashes -r requirements-worker.txt
COPY python ./python
COPY --from=build /out/j2-sender /j2-sender
USER 65532:65532
ENTRYPOINT ["python", "-m", "workers"]
