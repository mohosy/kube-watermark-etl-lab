SHELL := /bin/bash

.PHONY: bootstrap deploy seed trigger verify failcase teardown install-dev test lint typecheck

bootstrap:
	./scripts/bootstrap.sh

deploy:
	./scripts/deploy.sh

seed:
	./scripts/seed.sh

trigger:
	./scripts/trigger.sh

verify:
	./scripts/verify.sh

failcase:
	./scripts/failcase.sh

teardown:
	./scripts/teardown.sh

install-dev:
	python3 -m pip install -r requirements-dev.txt

test:
	PYTHONPATH=src pytest

lint:
	ruff check src tests dags
	black --check src tests dags

typecheck:
	mypy src
