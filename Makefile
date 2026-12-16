PROJECT  := vin-day28
PYTHON   := $(shell command -v python3 2>/dev/null || echo python)
COMPOSE  := docker compose -p $(PROJECT)
ALL_PROF := --profile core --profile data --profile agents --profile observability

.PHONY: init-env models seed up up-core up-data up-agents test verify verify-cp1 verify-cp2 verify-cp3 verify-cp4 verify-cp6 stop status clean-volumes

init-env:
	$(PYTHON) scripts/init-env.py

models:
	$(PYTHON) scripts/download-models.py

up-core: init-env models
	@test -f .llm.env || (echo "ERROR: .llm.env missing. Create .llm.env with LLM_MODEL and LLM_API_KEY." && exit 1)
	$(COMPOSE) --profile core up -d
	$(PYTHON) scripts/wait-ready.py --stage core --timeout 360
	$(PYTHON) scripts/provision-litellm-keys.py

seed:
	$(PYTHON) scripts/seed_data.py

up: up-core seed
	$(COMPOSE) $(ALL_PROF) up -d --build
	$(PYTHON) scripts/wait-ready.py --stage all --timeout 360

verify-cp1:
	$(PYTHON) tests/verify_cp1.py

verify-cp2:
	$(PYTHON) tests/verify_cp2.py

verify-cp3:
	$(PYTHON) tests/verify_cp3.py

verify-cp4:
	$(PYTHON) tests/verify_cp4.py

verify-cp6:
	$(PYTHON) tests/verify_cp6.py

verify: verify-cp1 verify-cp2 verify-cp3 verify-cp4 verify-cp6

test:
	$(PYTHON) tests/test_acceptance.py --require-langfuse

stop:
	$(COMPOSE) $(ALL_PROF) stop

status:
	$(COMPOSE) $(ALL_PROF) ps -a

clean-volumes:
	$(COMPOSE) $(ALL_PROF) down -v --remove-orphans
