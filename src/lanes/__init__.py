"""Lane tester: one command that asks the same questions of a public data
feed every time and ends in "kill", "test with 20 calls" or "build".

  python -m src.lanes.tester <spec file> [--out DIR] [--offline FIXTURE]

spec.py     reads and checks a lane spec
score.py    pure measurements, scorecard and verdict (no network, no files)
readers.py  counts and a capped sample from ArcGIS, Socrata or a local file
tester.py   the command
"""
