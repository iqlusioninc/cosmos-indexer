import base64
import hashlib
import json
import unittest
from unittest.mock import patch

import ibc_lab


class CommitRace(unittest.TestCase):
    def test_receipt_can_follow_block(self):
        node=ibc_lab.Local.__new__(ibc_lab.Local)
        node.rpc_port=26657
        block=(200,json.dumps(dict(result=dict(block=dict(data=dict(txs=[base64.b64encode(b"lab").decode()]))))))
        receipt=(200,json.dumps(dict(result=dict(height="52",txs_results=[dict(code=0)]))))
        with patch.object(node,"height",return_value=52), patch("ibc_lab.call",side_effect=[
                block,(500,b""),block,receipt]) as calls:
            self.assertEqual(node.included(hashlib.sha256(b"lab").hexdigest(),52),52)
            self.assertEqual(calls.call_count,4)
        with patch.object(node,"height",return_value=53), patch("ibc_lab.call",side_effect=[block,(500,b"")]):
            with self.assertRaisesRegex(ValueError,"missing receipt"):
                node.included(hashlib.sha256(b"lab").hexdigest(),52)
