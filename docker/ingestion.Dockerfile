FROM golang:1.25

WORKDIR /app
COPY . .

RUN go mod tidy
RUN go build -o ingestion ./services/ingestion

CMD ["./ingestion"]