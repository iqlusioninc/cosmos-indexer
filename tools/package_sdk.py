"""Produce an offline-installable, dependency-free ESM and TypeScript SDK."""
from gzip import GzipFile
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path
from tarfile import TarInfo, open as taropen

from storage import require


ROOT=Path(__file__).resolve().parents[1]
MODULES=("adr36","authority","cache","client","key","portfolio","readers","relay","schema","sdk","views","wire")


def package(root,output):
    base=root/"extension"
    meta=json.loads((base/"package.json").read_bytes())
    manifest={k:meta[k] for k in ("name","version","license","type","private","engines")}
    manifest.update({
        "exports":{
            ".":{"types":"./src/sdk.ts","import":"./dist/sdk.js"},
            "./key.wasm":"./dist/key.wasm"
        },
        "types":"./src/sdk.ts",
    })
    files={
        "README.md":root/"docs/sdk.md",
        "LICENSE":root/"LICENSE",
        "LICENSE-APACHE":root/"LICENSE-APACHE",
        "LICENSE-MIT":root/"LICENSE-MIT",
        "examples/portfolio.mjs":base/"examples/portfolio.mjs",
        "dist/key.wasm":base/"dist/key.wasm",
        "dist/secp256k1.js":base/"dist/secp256k1.js",
        "src/secp256k1.d.ts":base/"src/secp256k1.d.ts",
    }
    for item in MODULES:
        for folder,ext in (("src","ts"),("dist","js")):
            name=f"{folder}/{item}.{ext}"
            files[name]=base/name
    for file in files.values():
        require(file.is_file() and file.resolve()==file.absolute(),"missing or linked SDK file")
    contents={key:path.read_bytes() for key,path in files.items()}
    require(contents["dist/key.wasm"].startswith(b"\x00asm"),"build the SDK before packaging")
    contents["package.json"]=(json.dumps(manifest,indent=2)+"\n").encode()
    output.parent.mkdir(parents=True,exist_ok=True)
    with output.open("wb") as file,GzipFile(filename="",mode="wb",fileobj=file,mtime=0) as gz:
        with taropen(fileobj=gz,mode="w") as tar:
            for name,data in sorted(contents.items()):
                entry=TarInfo("package/"+name)
                entry.size=len(data)
                entry.mode=0o644
                tar.addfile(entry,BytesIO(data))
    return sha256(output.read_bytes()).hexdigest()


if __name__=="__main__":
    out=ROOT/"target/cosmos-indexer-sdk.tgz"
    result=package(ROOT,out)+"  "+out.name
    out.with_suffix(".tgz.sha256").write_text(result+"\n")
    print(result)
