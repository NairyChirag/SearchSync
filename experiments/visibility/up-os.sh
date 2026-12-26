#!/bin/bash
export MSYS_NO_PATHCONV=1
docker run -d --name ssexp-os --network ssexp-net -m 2g -e discovery.type=single-node -e DISABLE_SECURITY_PLUGIN=true -e DISABLE_INSTALL_DEMO_CONFIG=true -e "OPENSEARCH_JAVA_OPTS=-Xms1g -Xmx1g" "$@" opensearchproject/opensearch:3.10.1
for i in $(seq 90); do docker exec ssexp-os curl -sf 'localhost:9200/_cluster/health?wait_for_status=yellow&timeout=2s' && break; sleep 2; done; echo
