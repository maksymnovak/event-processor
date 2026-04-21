.PHONY: help up down logs test install load

help:
	@echo "make install   - install dev deps in current venv"
	@echo "make test      - run unit tests"
	@echo "make up        - docker compose up --build"
	@echo "make down      - docker compose down -v"
	@echo "make logs      - tail worker + api logs"
	@echo "make load      - run scripts/load_gen.py against localhost:8000"

install:
	pip install -e ".[dev]"

test:
	pytest -q

up:
	docker compose up --build

down:
	docker compose down -v

logs:
	docker compose logs -f api worker

load:
	python scripts/load_gen.py --rate 500 --duration 5
