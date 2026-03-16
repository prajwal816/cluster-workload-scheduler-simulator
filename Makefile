.PHONY: build run test docker-build docker-up clean

build:
	go build -o bin/simulator ./cmd/simulator

run: build
	./bin/simulator

test:
	go test ./... -v -count=1

lint:
	golangci-lint run ./...

docker-build:
	docker build -t cluster-scheduler-sim:latest .

docker-up:
	docker-compose up --build

clean:
	rm -rf bin/
