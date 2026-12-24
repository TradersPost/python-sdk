"""Runs every test module in a process of its own, side by side; those that use the mock of the API one after another.

The output of a module that fails is printed last: `bin/dev sdk:build` shows the end of it."""
import os
import re
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Tuple

TESTS = Path(__file__).parent
PYTHONPATH = os.pathsep.join(filter(None, [os.environ.get("PYTHONPATH"), str(TESTS)]))


def run(module: Path) -> Tuple[bool, str]:
    done = subprocess.run([sys.executable, "-W", "error", "-m", "unittest", module.stem], cwd=TESTS.parent, text=True, check=False,
                          stdout=subprocess.PIPE, stderr=subprocess.STDOUT, env={**os.environ, "PYTHONPATH": PYTHONPATH})
    passed = done.returncode == 0 and re.search(r"^Ran [1-9]", done.stdout, re.M) is not None
    output = f"== {module.name}: {'passed' if passed else 'FAILED'}\n{done.stdout}"

    if passed:
        print(output, flush=True)

    return passed, output


def main() -> int:
    modules = sorted(TESTS.glob("test*.py"), key=lambda module: -module.stat().st_size)  # the largest start first

    if not modules or any(TESTS.glob("*/**/test*.py")):
        print("no test modules, or one in a subdirectory, which this does not run")

        return 1

    mocked = [module for module in modules if "CONTRACT_BASE_URL" in module.read_text(encoding="utf-8")]

    with ThreadPoolExecutor(os.cpu_count()) as pool:
        in_turn = pool.submit(lambda: [run(module) for module in mocked])
        results = list(pool.map(run, [module for module in modules if module not in mocked])) + in_turn.result()

    failures = [output for passed, output in results if not passed]
    print("\n".join(failures), flush=True)

    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
