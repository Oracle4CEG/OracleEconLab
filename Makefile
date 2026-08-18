.PHONY: reproduce public-ai-live compile-release test check

reproduce:
	python src/reproduce.py

public-ai-live:
	python scripts/applications/trustworthy_ai/run_public_source_demo.py

test:
	python -m unittest discover -s tests -v

compile-release:
	python -m compileall -q src/oracle_ledger scripts

check: reproduce compile-release test
