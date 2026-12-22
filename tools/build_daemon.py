"""Build a pinned, non-signing Cosmos node with the SDK ABCI listener enabled.

The Go overlay is private to this build. It doesn't edit the upstream checkout,
change transaction processing, or include an indexer dependency in the daemon.
"""
import argparse
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

from storage import require


@dataclass(frozen=True)
class Profile:
    revision: str
    source_digest: str
    directory: str
    binary: str
    version: str
    stores: str


PROFILES = {
    "osmosis": Profile("da679e44f2442a5e34a07687f96c4e3369fb2347",
                       "080bff86f10f8c013558bfc20f0d3cc803398a8412358d41a84441553c804d16",
                       ".", "osmosisd", "33.0.0", "app.GetKVStoreKey()"),
    "dydx": Profile("7497f56326d809d89e03de3489859dd6e74bfc23",
                    "737d624c41d9f49915f04ba59f00e74d3653470d261980b91faf0e1b6d3ad7f5",
                    "protocol", "dydxprotocold", "9.11.1", "keys"),
}


def instrument(source, profile):
    # The SDK replaces the listener list when registering an ABCI plugin.
    # Never silently drop versiondb, SQS, or the Osmosis native indexer.
    mount = f"\tapp.MountKVStores({profile.stores})\n"
    require(source.count(mount) == 1 and "RegisterStreamingServices(" not in source,
            "review the new application startup path")
    guard = ""
    if profile.binary == "osmosisd":
        require(source.index("app.SetStreamingManager(") < source.index(mount), "unexpected manager order")
        guard = '''\t\tif len(streamingServices) != 0 {
\t\t\tpanic("use a dedicated indexer node with other streaming services disabled")
\t\t}
'''
    register = f'''\tif appOpts != nil && appOpts.Get("streaming.abci.plugin") == "abci" {{
{guard}\t\tif err := app.RegisterStreamingServices(appOpts, {profile.stores}); err != nil {{
\t\t\tpanic(err)
\t\t}}
\t}}
'''
    return source.replace(mount, register + mount)


def dump_command(source):
    hook = "\tserver.AddCommands(\n"
    require(source.count(hook) == 1 and "indexerDumpCommand" not in source,
            "review the node CLI registration")
    return source.replace(hook, "\trootCmd.AddCommand(indexerDumpCommand())\n" + hook)


def build(profile, root, target):
    root = root.resolve(strict=True)
    target = target.absolute()
    require(not target.exists() and not target.is_symlink(), "choose a new output file")
    require(not target.is_relative_to(root), "write the binary outside the upstream tree")

    def git(*args):
        return subprocess.check_output(["git", "-C", root, *args], text=True).strip()
    require(git("rev-parse", "HEAD") == profile.revision and
            not git("status", "--porcelain", "--untracked-files=normal", "--ignored"),
            "prepare a fresh upstream checkout at " + profile.revision)
    module = root / profile.directory
    file = module / "app/app.go"
    original = file.read_bytes()
    require(hashlib.sha256(original).hexdigest() == profile.source_digest, "unexpected application source")
    target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with TemporaryDirectory(dir=target.parent) as d:
        stage = Path(d)
        app = stage / "app.go"
        app.write_text(instrument(original.decode(), profile))
        replacements = {str(file): str(app)}
        if profile.binary == "dydxprotocold":
            cli = module / "cmd/dydxprotocold/cmd"
            original = (cli/"root.go").read_bytes()
            require(hashlib.sha256(original).hexdigest() ==
                    "dfa47dbe4107ef6b261999a1a2dbfc6b659fcbad8c81e88a826ce9048aa5fdec" and
                    not (cli/"indexer_dump.go").exists(), "unexpected node CLI source")
            (stage/"root.go").write_text(dump_command(original.decode()))
            replacements[str(cli/"root.go")] = str(stage/"root.go")
            replacements[str(cli/"indexer_dump.go")] = str(Path(__file__).resolve().with_name("dydx_dump.go"))
        overlay = stage / "overlay.json"
        overlay.write_text(json.dumps({"Replace": replacements}))
        flags = "-s -w " + " ".join(
            f"-X github.com/cosmos/cosmos-sdk/version.{key}={value}" for key, value in {
                "Name": profile.binary[:-1], "AppName": profile.binary, "Version": profile.version,
                "Commit": profile.revision, "BuildTags": "netgo,indexer-overlay",
            }.items())
        output = stage / "daemon"
        env = dict(os.environ, GOWORK="off")
        subprocess.run(["go", "build", "-mod=readonly", "-trimpath", "-tags=netgo",
                        "-overlay", overlay, "-ldflags", flags, "-o", output, "./cmd/" + profile.binary],
                       cwd=module, env=env, check=True)
        subprocess.run(["go", "mod", "verify"], cwd=module, env=env, check=True)
        require(not git("status", "--porcelain"), "upstream checkout modified")
        os.link(output, target)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("profile", choices=PROFILES)
    parser.add_argument("checkout", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    build(PROFILES[args.profile], args.checkout, args.output)
    with args.output.open("rb") as binary:
        print(hashlib.file_digest(binary, "sha256").hexdigest(), args.output.name)
