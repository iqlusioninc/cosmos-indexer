import unittest

from route import read_config, select


class Routes(unittest.TestCase):
    def test_all_profiles_have_paired_channels(self):
        chains, routes = read_config()
        self.assertGreaterEqual(len(chains), 25)
        self.assertEqual(set(chains)-{8,23}, {chain for chain, _ in routes})
        self.assertNotIn(21,chains)
        for historical in (8,23):
            self.assertFalse(chains[historical]["enabled"])
            self.assertEqual(chains[historical]["channels"],{})
        for route in [(1,"channel-584"),(2,"channel-782"),(1,"channel-391"),(2,"channel-326")]:
            with self.assertRaises(ValueError):
                select(chains,routes,*route)
        for chain in chains.values():
            for port in chain["channels"]:
                self.assertIn((chain["id"], port.split("/")[1]), routes)
        for key, (local, remote) in routes.items():
            self.assertEqual((remote, local), routes[remote["id"], remote["channel"]])
            result = select(chains, routes, *key)
            self.assertEqual(local["id"], result["source"]["id"])
            self.assertEqual(remote["id"], result["destination"]["id"])

    def test_example_both_directions_and_unknown_routes(self):
        chains, routes = read_config()
        sample = select(chains, routes, 1, "channel-141")
        self.assertEqual(sample["source"]["network"], "cosmoshub-4")
        self.assertEqual(sample["destination"]["network"], "osmosis-1")
        self.assertEqual(sample["destination"]["channel"], "channel-0")
        self.assertEqual(select(chains, routes, 2, "channel-0")["destination"]["channel"], "channel-141")
        for channel in ["channel-0", "http://irrelevant.invalid", "channel-141?key=x"]:
            with self.assertRaises(ValueError):
                select(chains, routes, 1, channel)
        with self.assertRaises(ValueError):
            select(chains, routes, 1, "channel-141", {})
