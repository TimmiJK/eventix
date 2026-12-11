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

docker-build:
	sudo docker compose --env-file .env -f deployments/development_docker-compose.yml up -d --build

front-up:
	node frontend/server.mjs

proto-%:
	protoc \
		--proto_path=proto/$* \
		--go_out=proto/$*/pb \
		--go_opt=paths=source_relative \
		--go-grpc_out=proto/$*/pb \
		--go-grpc_opt=paths=source_relative \
		proto/$*/$*.proto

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

test-all:
	go test -race -count=1 ./...

run-%:
	go run services/$*/cmd/main.go

run-gateway:
	go run gateway/cmd/main.go

generate-graphql:
	cd gateway && \
	go run github.com/99designs/gqlgen generate

sync-branches:
	@set -eu; \
	start_branch=$$(git symbolic-ref --quiet --short HEAD) || { \
		echo "Сначала переключись на локальную ветку"; exit 1; \
	}; \
	if [ -n "$$(git status --porcelain)" ]; then \
		echo "Сохрани локальные правки в stash или коммите"; exit 1; \
	fi; \
	git fetch origin; \
	git merge-base --is-ancestor main origin/main || { \
		echo "main содержит коммиты, которых нет в origin/main"; exit 1; \
	}; \
	branches=$$(git for-each-ref --format='%(refname:short)' refs/heads/features/); \
	for branch in $$branches; do \
		if ! git merge-base --is-ancestor "$$branch" origin/main && \
		   ! git merge-base --is-ancestor origin/main "$$branch"; then \
			echo "$$branch разошлась с origin/main. Нужно отдельное слияние"; exit 1; \
		fi; \
	done; \
	trap 'git switch --quiet "$$start_branch"' EXIT; \
	git switch --quiet main; \
	git merge --ff-only origin/main; \
	for branch in $$branches; do \
		git switch --quiet "$$branch"; \
		git merge --ff-only main; \
	done