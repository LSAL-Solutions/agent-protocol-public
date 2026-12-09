.PHONY: gen-server gen-client-python format-tooling format-client-python format-server format-openapi format lint-tooling lint-client-python lint-server lint-openapi lint

# The stubs in ../server/ap_server are filled in (the harness's server), so regenerating over them would replace
# the implementation. gen-server writes elsewhere by default: diff it against ap_server after a spec change and
# carry the differences over. OUT=../server/ap_server writes over the stubs.
OUT ?= ../server/ap_server.generated

# perl -pi rather than sed -i, whose arguments differ between macOS and Linux.
gen-server:
	rm -rf $(OUT).tmp && mkdir -p $(OUT).tmp
	uv run fastapi-codegen --input ../openapi.json --output-model-type pydantic_v2.BaseModel --output $(OUT).tmp --generate-routers --disable-timestamp
	uv run autoflake -i -r --remove-all-unused-imports --expand-star-imports --ignore-pass-statements $(OUT).tmp
	rm $(OUT).tmp/dependencies.py
	perl -pi -e 's|from \.\.dependencies|from ..models|g; s|Action1|Action|g' $(OUT).tmp/routers/*.py
	uv run ruff format $(OUT).tmp
	perl -pi -e 's|^from fastapi import APIRouter$$|from fastapi import APIRouter, Query|; $$_ = "" if /^    Query,$$/' $(OUT).tmp/routers/store.py   # after formatting: one import a line
	touch $(OUT).tmp/__init__.py
	touch $(OUT).tmp/routers/__init__.py
	mkdir -p $(OUT) && cp -R $(OUT).tmp/. $(OUT)/ && rm -rf $(OUT).tmp

gen-client-python:
	docker run --rm -v "${PWD}/..:/local" openapitools/openapi-generator-cli:v7.13.0 generate \
    -i /local/openapi.json \
    -g python \
    -o /local/client-python \
    --package-name=ap_client
	sed -i '' 's|elif klass == object|elif klass is object|g' ../client-python/ap_client/*.py
	uv run ruff format ../client-python/ap_client
	uv run ruff check --fix --unsafe-fixes ../client-python/ap_client

format-tooling:
	uv run ruff format .
	uv run ruff check --fix --unsafe-fixes .

format-client-python:
	uv run ruff format ../client-python/ap_client
	uv run ruff check --fix --unsafe-fixes ../client-python/ap_client

format-server:
	uv run ruff format ../server/ap_server
	uv run ruff check --fix --unsafe-fixes ../server/ap_server

format-openapi:
	npx --yes prettier@$(PRETTIER_VERSION) --write "../openapi.json"

format: format-tooling format-client-python format-server format-openapi

lint-tooling:
	uv run ruff check .

lint-client-python:
	uv run ruff check ../client-python/ap_client

lint-server:
	uv run ruff check ../server/ap_server

lint: lint-tooling lint-client-python lint-server

