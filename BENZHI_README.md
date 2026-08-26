基于 Go 实现的 Webhook 事件投递 Web 项目，一款后端中间件服务，负责事件路由、签名投递、失败重试、熔断限流与投递状态管理。

# BENZHI_README - relaycore

`relaycore` is a pure-Go webhook and event-delivery middleware project. It
contains a complete Go 1.22 toolchain validation image, a usable HTTP API, an
embedded operator page, and deterministic tests. The repository has no
third-party modules.

## Local validation

```bash
export GOTOOLCHAIN=local
go build ./...
go test ./...
go run ./cmd/relaycore -once
```

## Multi-architecture container validation

```bash
chmod +x build_benzhi_docker.sh
./build_benzhi_docker.sh benzhi-relaycore linux/arm64
./build_benzhi_docker.sh benzhi-relaycore linux/amd64
```

The build script enters each image and runs `go version`, `go build ./...`,
and `go test ./...` with `GOPROXY=off`. `CONTAINER_OK` confirms that the image
can compile and test without network access after startup.
