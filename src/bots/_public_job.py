"""What a job may print. Logs and result files of a GitHub Actions run can be
read by people outside FALCO, so nothing about a lead beyond its id belongs
in one. Run the same command on your own machine to see the full output.
"""

import os


def public_job() -> bool:
    return os.environ.get("GITHUB_ACTIONS") == "true"
