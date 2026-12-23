import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from cctp_sample import wallet


class MintReplay(unittest.TestCase):
    @patch("cctp_sample.pipeline")
    def test_broker_requires_complete_net_credit(self, pipeline):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            folder = root/"sample"
            folder.mkdir()
            sample = dict(frames=4, height=10, domain=6, before="17", after="116",
                          amount="99", fee="1", burned="100")
            for i in range(1, 4):
                (folder/f"{i:020}.json").write_text("{}")
            def check(**override):
                (folder/"expected.json").write_text(json.dumps(dict(sample, **override)))
                wallet(root)
            with self.assertRaisesRegex(ValueError,"incomplete mint"):
                check()
            (folder/f"{4:020}.json").write_text("{}")
            for changes in (dict(frames=3),dict(height=1),dict(domain=29),dict(after="117"),
                            dict(amount="0"),dict(fee="5"),dict(burned="101")):
                with self.assertRaisesRegex(ValueError,"incomplete mint"):
                    check(**changes)
            self.assertFalse(pipeline.called)
            check()
            pipeline.assert_called_once_with(root,"cctp-sample")
