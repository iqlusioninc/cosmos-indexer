"""Check an Injective mint and replay its bank observations through the wallet.
Use a disposable directory and a fresh three-node TLS cluster. Read-only RPCs
are used only by the capture process. No signed transaction is submitted.
"""
import argparse
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

from broker_smoke import binary
from ibc_sample import pipeline
from route import CONFIG
from storage import require


def wallet(root):
    capture = root/"sample"
    sample = json.loads((capture/"expected.json").read_bytes())
    require(sample["frames"] == 4 and sample["height"] > 1 and
            sample["domain"] in (0, 3, 5, 6) and int(sample["amount"]) > 0 and
            int(sample["before"]) + int(sample["amount"]) == int(sample["after"]) and
            int(sample["amount"]) + int(sample["fee"]) == int(sample["burned"]) and
            all((capture/f"{i:020}.json").is_file() for i in range(1, 5)),
            "incomplete mint sample")
    pipeline(root, "cctp-sample")


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("receipt", nargs="?", default="watch",
                     help="Injective EVM transaction hash, recent, or watch")
    cli.add_argument("--config", type=Path, default=CONFIG)
    cli.add_argument("--synthetic", action="store_true",
                     help="source checkout only, generate deterministic local observations without RPC")
    args = cli.parse_args()
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        capture = root/"sample"
        if args.synthetic:
            subprocess.run(["cargo","test","--locked","--lib",
                            "source::external::audit::tests::cross_checks_issuer_receipt_iris_and_burn",
                            "--","--exact"], env=dict(os.environ,CCTP_TEST_OUTPUT=str(capture)),
                           check=True,timeout=300)
        else:
            result = subprocess.run([binary("source"),"audit-cctp",args.receipt,
                                     "--bank",args.config/"chains.json","--record",capture],
                                    check=True,stdout=subprocess.PIPE,timeout=2570)
            report = json.loads(result.stdout)
            require(report["verified_bank_heights"] == 2 and report["wallet_replays_checked"] == 6
                    and report["source_receipt_checked"] is True and report["destination_domain"] == 29
                    and report["matching_withdrawal"] is True and report["iris_message_matches"] is True,
                    "incomplete live mint audit")
            print(json.dumps(report,sort_keys=True),flush=True)
        wallet(root)


if __name__ == "__main__":
    main()
