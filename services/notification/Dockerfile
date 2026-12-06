FROM golang:1.26-alpine AS builder

RUN apk add --no-cache git ca-certificates tzdata

WORKDIR /app

COPY go.work go.work.sum ./

COPY services/notification/go.mod services/notification/go.sum ./services/notification/
COPY go.mod go.sum ./    

COPY . .

RUN go work sync && go mod download


RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-w -s" -o /notification-service ./services/notification/cmd


FROM alpine:latest

RUN apk --no-cache add ca-certificates tzdata

WORKDIR /root/

COPY --from=builder /notification-service .

EXPOSE 50054

CMD ["./notification-service"]