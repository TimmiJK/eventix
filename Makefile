include .env
export

docker-up:
	sudo docker compose --env-file .env -f deployments/development_docker-compose.yml up -d

docker-check:
	sudo docker exec -it ${DB_NAME}-postgres psql -U ${DB_USER} -d ${DB_NAME}

docker-stop:
	sudo docker stop ${DB_NAME}-postgres

docker-down:
	sudo docker compose --env-file .env -f deployments/development_docker-compose.yml down -v

docker-logs:
	sudo docker compose --env-file .env -f deployments/development_docker-compose.yml logs -f

proto-%:
	protoc \
		--proto_path=proto/$* \
		--go_out=proto/$*/pb \
		--go_opt=paths=source_relative \
		--go-grpc_out=proto/$*/pb \
		--go-grpc_opt=paths=source_relative \
		proto/$*/$*.proto

migrate-up:
	migrate -path migrations -database "postgresql://${DB_USER}:${DB_PASSWORD}@${DB_HOST}:${DB_PORT}/${DB_NAME}?sslmode=disable" up

migrate-down:
	migrate -path migrations -database "postgresql://${DB_USER}:${DB_PASSWORD}@${DB_HOST}:${DB_PORT}/${DB_NAME}?sslmode=disable" down 1

migrate-up-test:
	migrate -path migrations -database "postgresql://${DB_USER_TEST}:${DB_PASSWORD_TEST}@${DB_HOST_TEST}:${DB_PORT_TEST}/${DB_NAME_TEST}?sslmode=disable" up

migrate-down-test:
	migrate -path migrations -database "postgresql://${DB_USER_TEST}:${DB_PASSWORD_TEST}@${DB_HOST_TEST}:${DB_PORT_TEST}/${DB_NAME_TEST}?sslmode=disable" down 1

migrate-create:
	@test -n "$(NAME)" || (echo "Ошибка: укажи NAME=название" && exit 1)
	migrate create -ext sql -dir migrations -seq $(NAME)

test-coverage-%:
	cd services/$* && \
	go test -v -race \
		-coverpkg=./internal/... \
		-coverprofile=./tests/cover.out \
		./tests && \
	go tool cover -html=./tests/cover.out -o ./tests/cover.html

test-coverage-gateway:
	cd gateway && \
	go test -v -race \
		-coverpkg=./... \
		-coverprofile=./tests/cover.out \
		./tests && \
	go tool cover -html=./tests/cover.out -o ./tests/cover.html

run-%:
	go run services/$*/cmd/main.go

run-gateway:
	go run gateway/cmd/main.go

generate-graphql:
	cd gateway && \
	go run github.com/99designs/gqlgen generate