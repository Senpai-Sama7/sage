.PHONY: install test cov lint format security clean gateway

install:
	pip install -e ".[all]"

install-full:
	pip install -e ".[full,dev]"

test:
	pytest tests/ testing/ -v

test-fast:
	pytest tests/ -v -k "not slow"

cov:
	pytest --cov --cov-report=term-missing --cov-report=html

lint:
	ruff check contracts security infrastructure compiler intelligence governance gateway
	ruff format --check contracts security infrastructure compiler intelligence governance gateway

format:
	ruff format contracts security infrastructure compiler intelligence governance gateway
	black contracts security infrastructure compiler intelligence governance gateway

security:
	python -m pip install bandit
	bandit -r contracts security infrastructure compiler intelligence governance gateway -ll
	python -c "import contracts, security, infrastructure, compiler, intelligence, governance, gateway; print('Import check OK')"

gateway:
	uvicorn gateway.main:app --reload --port 8080 --log-level info

clean:
	find . -type d -name "__pycache__" -exec rm -rf {} +
	find . -type f -name "*.pyc" -delete
	rm -rf .pytest_cache .coverage htmlcov .ruff_cache
	rm -rf dist build *.egg-info

docker-up:
	docker-compose -f deployment/docker-compose.yml up -d

docker-down:
	docker-compose -f deployment/docker-compose.yml down

audit:
	python -c "import ast, sys; print('Audit: checking for eval, exec, dangerous patterns'); \
	import pathlib; \
	for f in pathlib.Path('.').rglob('*.py'): \
	    if '__pycache__' in str(f): continue; \
	    content = f.read_text(errors='ignore'); \
	    if 'eval(' in content and 'knowledge_graph' not in str(f) or 'eval(' in content and 'json.loads' not in content: \
	        print(f'WARNING: eval found in {f}'); \
	    if 'os.system' in content: print(f'WARNING: os.system in {f}')"
