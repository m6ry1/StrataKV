.PHONY: test bench demo clean

test:
	python3 -m unittest discover -s tests -v

bench:
	python3 benchmarks/run_benchmarks.py

demo:
	python3 -m stratakv.cli cluster-demo

clean:
	rm -rf stratakv_data __pycache__ stratakv/__pycache__ tests/__pycache__ .pytest_cache *.egg-info build dist
