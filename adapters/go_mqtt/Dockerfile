FROM golang:1.22-alpine AS builder

WORKDIR /app
COPY . .
RUN go mod tidy
RUN go build -o mqtt_adapter main.go

FROM alpine:latest
WORKDIR /app
COPY --from=builder /app/mqtt_adapter .

CMD ["./mqtt_adapter"]
