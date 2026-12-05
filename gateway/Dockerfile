FROM golang:1.26-alpine AS builder

RUN apk add --no-cache git ca-certificates tzdata

WORKDIR /app

COPY go.work go.work.sum ./

COPY gateway/go.mod gateway/go.sum ./gateway/
COPY go.mod go.sum ./    

COPY . .

RUN go work sync && go mod download


RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-w -s" -o /gateway ./gateway/cmd/main.go


FROM alpine:latest

RUN apk --no-cache add ca-certificates tzdata

WORKDIR /root/

COPY --from=builder /gateway .

EXPOSE 8080

CMD ["./gateway"]