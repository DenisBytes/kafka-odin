test:
	KAFKA_SKIP_NETTEST=1 \
	odin test ./protocol/... -vet -strict-style && \
	odin test ./kafka/... -vet -strict-style

docker:
	docker compose up -d
