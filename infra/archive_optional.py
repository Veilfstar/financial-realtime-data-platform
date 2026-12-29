"""Archive the optional development stacks from a committed Git tree, without moving files."""
import hashlib
import subprocess
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def git(*args):
    return subprocess.check_output(["git", *args], cwd=ROOT)


def archive():
    revision = git("rev-parse", "HEAD").decode().strip()
    names = git("ls-tree", "-r", "--name-only", "-z", revision).decode().split("\0")
    paths = [n for n in names if n.startswith(("agents/", "infra/k8s/", "infra/terraform/"))
             or Path(n).name.startswith("Jenkinsfile") or n in {"UPSTREAM.md", "LICENSE", "NOTICE"}]
    if not paths or not any(n.startswith("agents/") for n in paths):
        raise RuntimeError("No optional sources in this Git tree")
    out = ROOT / "data/archive" / f"optional-{revision}.zip"
    out.parent.mkdir(exist_ok=True, parents=True)
    blob = git("archive", "--format=zip", revision, "--", *paths)
    if out.exists() and out.read_bytes() != blob:
        raise RuntimeError("Refusing to overwrite an unrelated archive")
    out.write_bytes(blob)
    with zipfile.ZipFile(out) as bundle:
        if bundle.testzip() or set(paths).difference(bundle.namelist()):
            raise RuntimeError("Incomplete optional source archive")
    digest = hashlib.sha256(blob).hexdigest()
    out.with_suffix(".sha256").write_text(f"{digest}  {out.name}\n", encoding="ascii")
    print(out, len(paths), digest)


if __name__ == "__main__":
    archive()
