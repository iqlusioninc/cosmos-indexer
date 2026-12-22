from pathlib import Path
import json
import subprocess
import unittest

from build_daemon import PROFILES, dump_command, instrument


class ListenerBuild(unittest.TestCase):
    def test_dump_does_not_replace_native_export(self):
        original = "\tserver.AddCommands(\n\t\trootCmd, appExport,\n\t)"
        hooked = dump_command(original)
        self.assertIn(original, hooked)
        self.assertIn("rootCmd.AddCommand(indexerDumpCommand())", hooked)
        for bad in ("", hooked, original + original):
            with self.assertRaises(ValueError):
                dump_command(bad)

    def test_insert_before_store_mount_and_only_once(self):
        for name, profile in PROFILES.items():
            source = ("func boot() {\n\tapp.SetStreamingManager(m)\n"
                      f"\tapp.MountKVStores({profile.stores})\n}}\n")
            result = instrument(source, profile)
            self.assertIn('appOpts.Get("streaming.abci.plugin") == "abci"', result)
            self.assertLess(result.index("RegisterStreamingServices"), result.index("MountKVStores"))
            self.assertIn("RegisterStreamingServices(appOpts, " + profile.stores + ")", result)
            self.assertEqual("len(streamingServices)" in result, name == "osmosis")
            with self.assertRaises(ValueError):
                instrument(result, profile)
            with self.assertRaises(ValueError):
                instrument("invalid", profile)

    def test_initial_registry_passes_same_checks_as_seed(self):
        cmd = ["target/debug/cosmos-origin", "check-registry", Path("config/chains.json")]
        value = json.loads(subprocess.check_output(cmd))
        self.assertGreaterEqual(value["chains"], 25)
        self.assertEqual(value["enabled"], [])
