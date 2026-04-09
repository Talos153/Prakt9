.PHONY: server client clean

server:
	go run server.go

client:
	go run client.go

server-build:
	go build -o bin/server server.go

client-build:
	go build -o bin/client client.go

clean:
	rm -rf bin/