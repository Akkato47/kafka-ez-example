.PHONY: producer consumer migrate-up migrate-down test test-v swagger

producer:
	go run ./cmd/producer

consumer:
	go run ./cmd/consumer

migrate-up:
	migrate -path ./migrations -database "$(POSTGRES_URL)" up

migrate-down:
	migrate -path ./migrations -database "$(POSTGRES_URL)" down 1

swagger:
	swag init -g cmd/producer/main.go -o docs

test:
	go test ./tests/...

test-v:
	go test -v ./tests/...

docker-up:
	docker compose up --build -d

docker-down:
	docker compose down
