import sys
from pathlib import Path

# Ensure project root is on sys.path so imports like `dags.common.config` work
ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
DAGS = ROOT / "dags"
if str(DAGS) not in sys.path:
    sys.path.insert(0, str(DAGS))
SPARK = ROOT / "spark"
if str(SPARK) not in sys.path:
    sys.path.insert(0, str(SPARK))
