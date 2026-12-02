FROM golang:alpine
WORKDIR /app

COPY . .
RUN go mod tidy && go build -o orquestador main.go

EXPOSE 8080
CMD ["./orquestador"]
