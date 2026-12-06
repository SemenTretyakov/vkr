FROM golang:1.26.1-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -o /out/producer ./cmd/producer \
 && CGO_ENABLED=0 go build -trimpath -o /out/consumer ./cmd/consumer \
 && CGO_ENABLED=0 go build -trimpath -o /out/migrate ./cmd/migrate

FROM alpine:3.23
COPY --from=build /out/ /app/
COPY migrations /migrations
USER 65532:65532

