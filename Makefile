.PHONY: test lint image deploy

test:
	.venv/bin/python -m pytest -q

image:
	docker build -t refuel-platform:$$(git rev-parse --short HEAD) .

deploy:
	kubectl apply -k deploy/base
