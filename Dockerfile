# syntax=docker/dockerfile:1
# 네 바이너리를 이미지 하나에 담는다(ADR-015). Deployment 의 command 로 고른다.
# 빌드 단계는 러너의 네이티브 아키텍처로 돌고, Go 교차 컴파일로 대상 아키텍처 바이너리를 만든다(QEMU 불필요).
FROM --platform=$BUILDPLATFORM golang:1.27 AS build
ARG TARGETOS
ARG TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/gateway ./cmd/worker ./cmd/mockllm ./cmd/collector

FROM gcr.io/distroless/static:nonroot
COPY --from=build /out/gateway /out/worker /out/mockllm /out/collector /
# 숫자 ID: k8s runAsNonRoot 가 이름("nonroot")은 검증하지 못한다
USER 65532:65532
