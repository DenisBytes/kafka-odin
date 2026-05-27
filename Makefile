PACKAGES = protocol protocol/apiversions protocol/metadata protocol/produce protocol/fetch protocol/listoffsets protocol/findcoordinator protocol/heartbeat protocol/leavegroup protocol/syncgroup protocol/joingroup protocol/offsetcommit protocol/offsetfetch protocol/createtopics protocol/deletetopics protocol/listgroups protocol/describegroups protocol/initproducerid protocol/endtxn protocol/addpartitionstotxn protocol/addoffsetstotxn protocol/txnoffsetcommit protocol/saslhandshake protocol/saslauthenticate protocol/describeconfigs protocol/alterconfigs protocol/createpartitions protocol/deletegroups protocol/createacls protocol/describeacls protocol/deleteacls protocol/electleaders protocol/offsetdelete protocol/consumergroupheartbeat protocol/consumergroupdescribe protocol/describecluster kafka

check:
	@for pkg in $(PACKAGES); do \
		echo "==> odin check $$pkg"; \
		odin check $$pkg -vet -strict-style -no-entry-point || exit 1; \
	done

test:
	@for pkg in $(PACKAGES); do \
		echo "==> odin test $$pkg"; \
		KAFKA_SKIP_NETTEST=1 odin test $$pkg || exit 1; \
	done

docker:
	docker compose up -d
