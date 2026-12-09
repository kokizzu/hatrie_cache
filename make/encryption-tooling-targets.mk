test-stream-cipher:
	sh ./scripts/test-stream-cipher.sh

format-stream-cipher:
	sh ./scripts/format-stream-cipher.sh

test-sql-spill-encryption:
	sh ./scripts/test-sql-spill-encryption.sh

format-sql-spill-encryption:
	sh ./scripts/format-sql-spill-encryption.sh

commit-encrypted-spills:
	sh ./scripts/commit-encrypted-spills.sh

push-encrypted-spills:
	sh ./scripts/push-encrypted-spills.sh

test-persistent-encryption:
	sh ./scripts/test-persistent-encryption.sh

format-persistent-encryption:
	sh ./scripts/format-persistent-encryption.sh

commit-leveldb-record-encryption:
	sh ./scripts/commit-leveldb-record-encryption.sh

push-leveldb-record-encryption:
	sh ./scripts/push-leveldb-record-encryption.sh

commit-pebble-record-encryption:
	sh ./scripts/commit-pebble-record-encryption.sh

push-pebble-record-encryption:
	sh ./scripts/push-pebble-record-encryption.sh
