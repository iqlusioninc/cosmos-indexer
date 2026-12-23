"""Package a built MV3 extension without local sources, profiles or credentials."""
import hashlib
import json
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

from storage import require


def wallet_files(root, source=None):
    manifest = json.loads((root / "manifest.json").read_bytes())
    config = json.loads((root / "config.json").read_bytes())
    require(manifest["manifest_version"] == 3 and manifest["action"]["default_popup"] == "popup.html",
            "expected the built MV3 extension")
    require(manifest["side_panel"]["default_path"] == "sidepanel.html" and "sidePanel" in manifest["permissions"],
            "expected the built MV3 side panel")
    require(("nativeMessaging" in manifest["permissions"]) == bool(config.get("relayHost")),
            "local relay permission and configuration disagree")
    allowed = {"config.json", "key.wasm", "manifest.json", "popup.html", "sidepanel.html", "popup.css","secp256k1.js"}
    allowed.update(("LICENSE", "LICENSE-APACHE", "LICENSE-MIT"))
    source = source or root.parent/"src"
    allowed.update(p.stem + ".js" for p in source.glob("*.ts") if not p.name.endswith(".d.ts"))
    if config["proofs"]:
        allowed.update(("wasm_exec.js","proof.wasm"))
    files = list(root.iterdir())
    require(allowed == {p.name for p in files} and all(p.is_file() and not p.is_symlink() for p in files),
            "unexpected or missing files in dist")
    return sorted(allowed)


def package(root, output):
    allowed = wallet_files(root)
    output.parent.mkdir(parents=True, exist_ok=True)
    with ZipFile(output, "w", compression=ZIP_DEFLATED) as archive:
        for name in allowed:
            info = ZipInfo(name, date_time=(1980, 1, 1, 0, 0, 0))
            info.compress_type = ZIP_DEFLATED
            info.external_attr = 0o100644 << 16
            archive.writestr(info, (root/name).read_bytes())
    with ZipFile(output) as archive:
        require(archive.testzip() is None, "corrupt package")
    return hashlib.sha256(output.read_bytes()).hexdigest()


if __name__ == "__main__":
    target = Path("target/cosmos-indexer-mv3.zip")
    print(package(Path("extension/dist"), target),target)
