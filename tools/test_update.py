import json
from unittest import TestCase, mock

from update_client import prepare_update
from proofs import b64


class ClientUpdate(TestCase):
    def setUp(self):
        self.target = mock.Mock(network="cosmoshub-4", config={"id": 1, "hrp": "cosmos"})
        self.proving = mock.Mock(network="osmosis-1",config={"rpc":"https://rpc.test"})
        self.state = dict(chain_id="osmosis-1", latest_height={"revision_number":"1","revision_height":"99"},
                          trusting_period="600000s", max_clock_drift="10s",
                          trust_level={"numerator":"1","denominator":"3"})
        self.results = [{"status":"Active"}, {"client_state":self.state},
                        {"consensus_state":{"next_validators_hash":"ab"*32,"timestamp":"2026-01-01T00:00:00Z"}}]
        self.target.get.side_effect=self.results
        self.args=(self.target,self.proving,"07-tendermint-2",111,
                   "cosmos1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqnrql8a","https://witness.test")

    @mock.patch("update_client.subprocess.check_output")
    def test_active(self,command):
        command.return_value=json.dumps({"@type":"/ibc.lightclients.tendermint.v1.Header",
            "trusted_height":self.state["latest_height"],
            "signed_header":{"header":{"chain_id":"osmosis-1","height":"111"}}})
        plan=prepare_update(*self.args)
        self.assertEqual(plan["network"],"cosmoshub-4")
        self.assertEqual(plan["message"]["client_id"],"07-tendermint-2")
        req=json.loads(command.call_args.kwargs["input"])
        self.assertEqual(req["next_validators_hash"], b64(bytes.fromhex("ab"*32)))
        self.assertEqual(req["trusted_height"],99)

    @mock.patch("update_client.subprocess.check_output")
    def test_frozen(self,command):
        self.results[0]["status"]="Frozen"
        with self.assertRaisesRegex(ValueError,"expired or frozen"):
            prepare_update(*self.args)
        command.assert_not_called()
