# The harness's platform image is the base: agent_harness (its agents' graphs), LangGraph, Starlette, uvicorn and
# psycopg come with it. CI passes the digest quantlay-infra pins for the harness (ci/server_image.py); the default is
# only for a build by hand.
ARG BASE=registry.local:5000/agent-harness/platform@sha256:0bc6fc1f87b15e1718771b8ae4493e53dfd1f5f3c17d23daf3a2e3daf0981504
FROM ${BASE}
# what it was built on, so CI can tell when the harness's image has moved past it
ARG BASE
LABEL org.opencontainers.image.base.name="${BASE}"
USER root
WORKDIR /srv/ap-server
COPY pyproject.toml README.md ./
COPY ap_server ./ap_server
RUN pip install --no-cache-dir "fastapi==0.142.2" "a2a-sdk[http-server]==1.2.2" "cedarpy==4.12.1" "pyjwt[crypto]==2.15.1" \
    "nats-py==2.16.0" "langfuse==5.3.0" \
 && pip install --no-cache-dir --no-deps .
USER 10001:10001
EXPOSE 2026
CMD ["python", "-m", "ap_server", "--host", "0.0.0.0", "--port", "2026"]
