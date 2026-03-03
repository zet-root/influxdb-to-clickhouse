BIN_NAME := influxdb-to-clickhouse

.PHONY: build fmt vet tidy clean

build:
	go build -o $(BIN_NAME) .

fmt:
	go fmt ./...

vet:
	go vet ./...

tidy:
	go mod tidy

clean:
	rm -f $(BIN_NAME)
