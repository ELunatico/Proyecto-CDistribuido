FROM golang:alpine

RUN apk add --no-cache protobuf protobuf-dev git

WORKDIR /app

RUN go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.31.0 && \
    go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.3.0

COPY . .

RUN mkdir -p pb && protoc --go_out=. --go-grpc_out=. ml.proto

RUN go mod tidy && go build -o main .

CMD ["./main"]