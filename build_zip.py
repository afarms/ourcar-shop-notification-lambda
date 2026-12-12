from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

ROOT = Path(__file__).resolve().parent
output = ROOT / "dist" / "notification-lambda.zip"
output.parent.mkdir(exist_ok=True)
entry = ZipInfo("handler.py")
entry.compress_type = ZIP_DEFLATED
entry.external_attr = 0o644 << 16
with ZipFile(output, "w") as artifact:
    artifact.writestr(entry, (ROOT / entry.filename).read_bytes())
with ZipFile(output) as artifact:
    assert artifact.namelist() == ["handler.py"] and artifact.testzip() is None
print(output)
