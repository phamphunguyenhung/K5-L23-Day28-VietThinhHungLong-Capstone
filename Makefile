COMPOSE := docker compose --profile core --profile data --profile agents --profile observability
PYTHON := python

.PHONY: init-env models up test verify stop status

init-env:
	$(PYTHON) scripts/init_env.py

models:
	$(PYTHON) scripts/download_models.py

up: init-env
	$(COMPOSE) up -d --build
	$(PYTHON) scripts/wait_for_services.py

test:
	$(PYTHON) tests/run_acceptance.py

verify:
	$(PYTHON) scripts/wait_for_services.py
	$(PYTHON) scripts/status.py

stop:
	$(COMPOSE) down

status:
	$(PYTHON) scripts/status.py
