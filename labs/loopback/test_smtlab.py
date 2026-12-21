"""Offline sweep tests. No fixture load, database or model is allowed here."""

import json
import os
from pathlib import Path
import re
import socket
import subprocess
import tempfile
import unittest
from unittest import mock

import smtlab


class AdmissionTests(unittest.TestCase):
    """Keep the nine native CRM runs separate from reductions and live calls."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name)
        self.enterContext(mock.patch.object(smtlab, "HOME", self.home))
        self.enterContext(mock.patch.object(smtlab, "check_mysql_identity_audit"))
        self.engines = ("mssql", "postgres", "mysql")
        self.names = {f"crm-{a}-{b}" for a in self.engines for b in self.engines}
        for name in self.names | {"crm-reduced-postgres-mssql", "crm-postgres-mssql-old", "sakila-mysql-mssql"}:
            smtlab.write_private(self.home / "runs" / name / "migration.yaml",
                                 "translator: {provider: openai-migration}\n")
            smtlab.write_private(self.home / "runs" / name / "lab-trust.json", "{}\n")
        self.providers = self.home / "smt-secrets.yaml"
        smtlab.write_private(self.providers, "leave unchanged\n")

    def test_closed_full_crm(self):
        called = []

        def invoke(cmd, *, env, **_):
            called.append(Path(cmd[cmd.index("-c") + 1]).parent.name)
            self.assertNotIn("--allow-cloud", cmd)
            self.assertNotIn("OPENAI_API_KEY", env)
            self.assertNotIn("ANTHROPIC_API_KEY", env)
            providers = Path(env["SMT_SECRETS_FILE"]).read_text()
            for alias in ("openai-migration", "local-migration", "claude-migration"):
                self.assertIn(f"    {alias}:", providers)
            self.assertEqual(providers.count("provider: lmstudio"), 3)
            ports = re.findall(r"base_url: http://127\.0\.0\.1:(\d+)/v1", providers)
            self.assertEqual(len(ports), 3)
            self.assertEqual(len(set(ports)), 1)
            with socket.socket() as probe:
                with self.assertRaises(OSError):
                    probe.bind(("127.0.0.1", int(ports[0])))
            if len(called) == 1:
                report = Path(cmd[cmd.index("--data-dir") + 1]) / "runs/id/ai/report.json"
                report.parent.mkdir(parents=True)
                report.write_text(json.dumps({"Tables": list(range(15)), "TestCalls": 0, "DDLCalls": 0}))
            return subprocess.CompletedProcess(cmd, 1, 'Stopped with "catalog_outside_hybrid_scope".\n', "")

        with mock.patch.dict(os.environ, {"OPENAI_API_KEY": "unused", "ANTHROPIC_API_KEY": "unused"}), \
                mock.patch.object(subprocess, "run", side_effect=invoke):
            self.assertEqual(smtlab.main(["sweep", "--full-crm", "--admission-only", "--label", "offline"]), 0)
        self.assertEqual(called, sorted(self.names))
        self.assertEqual(self.providers.read_text(), "leave unchanged\n")
        summary = json.loads((self.home / "evidence/offline/summary.json").read_text())
        self.assertEqual(len(summary), 9)
        self.assertTrue(all(row["admission_only"] for row in summary))
        self.assertEqual([summary[0][k] for k in ("tables", "test_calls", "ddl_calls")], [15, 0, 0])
        self.assertNotIn("test_calls", summary[1])

    def test_repairs_are_configured_up_front_and_only_for_the_sweep(self):
        original = "ai_migration:\n  translator: {provider: openai-migration}\n"
        for name in self.names:
            smtlab.write_private(self.home / "runs" / name / "migration.yaml", original)
        configs = []

        def invoke(cmd, **_):
            config = Path(cmd[cmd.index("-c") + 1])
            configs.append(config)
            self.assertEqual(config.read_text(), original.replace("ai_migration:\n",
                                                                  "ai_migration:\n  max_test_repairs: 2\n"))
            self.assertEqual(Path(cmd[cmd.index("--lab-trust") + 1]).parent,
                             self.home / "runs" / config.parent.name)
            return subprocess.CompletedProcess(cmd, 1, "", "")

        with mock.patch.object(subprocess, "run", side_effect=invoke):
            self.assertEqual(smtlab.main(["sweep", "--full-crm", "--admission-only", "--label", "repair",
                                          "--max-test-repairs", "2"]), 0)
        self.assertEqual([p.parent.name for p in configs], sorted(self.names))
        for path in configs:
            self.assertFalse(path.exists())
            self.assertEqual((self.home / "runs" / path.parent.name / path.name).read_text(), original)
        summary = json.loads((self.home / "evidence/repair/summary.json").read_text())
        self.assertEqual([row["max_test_repairs"] for row in summary], [2] * 9)

    def test_all_writes_scope_is_temporary_and_coverage_comes_from_smt(self):
        original = "ai_migration:\n  required_operations: [insert]\n"
        for name in self.names:
            smtlab.write_private(self.home / "runs" / name / "migration.yaml", original)
        configs = []
        ops = ["insert", "update", "delete"]

        def invoke(cmd, **_):
            config = Path(cmd[cmd.index("-c") + 1])
            configs.append(config)
            self.assertEqual(config.read_text(), "ai_migration:\n  max_test_repairs: 2\n"
                                                 "  required_operations: [insert, update, delete]\n")
            report = Path(cmd[cmd.index("--data-dir") + 1]) / "runs/id/ai/report.json"
            report.parent.mkdir(parents=True)
            report.write_text(json.dumps({"Required": ops, "Untested": [],
                                          "SourceCoverage": [{"Table": "t", "SuccessfulOperations": ops[:2]}]}))
            return subprocess.CompletedProcess(cmd, 1, "", "")

        with mock.patch.object(subprocess, "run", side_effect=invoke):
            self.assertEqual(smtlab.main(["sweep", "--full-crm", "--all-writes", "--admission-only",
                                          "--label", "writes", "--max-test-repairs", "2"]), 0)
        self.assertEqual([p.parent.name for p in configs], sorted(self.names))
        for path in configs:
            self.assertFalse(path.exists())
            self.assertEqual((self.home / "runs" / path.parent.name / path.name).read_text(), original)
        summary = json.loads((self.home / "evidence/writes/summary.json").read_text())
        for row in summary:
            self.assertEqual(row["required"], ops)
            self.assertEqual(row["untested"], [])
            self.assertEqual(row["source_coverage"], {"t": ops[:2]})

    def test_all_writes_refuses_ambiguous_scope_before_invoking_smt(self):
        original = "ai_migration:\n  required_operations: [insert]\n"
        for name in self.names:
            smtlab.write_private(self.home / "runs" / name / "migration.yaml", original)
        with mock.patch.object(subprocess, "run") as run:
            self.assertNotEqual(smtlab.main(["sweep", "--all-writes", "--admission-only"]), 0)
            for i, invalid in enumerate(("ai_migration:\n", original + "  required_operations: [delete]\n",
                                         original.replace("[insert]", "[update]"))):
                smtlab.write_private(self.home / "runs" / max(self.names) / "migration.yaml", invalid)
                self.assertNotEqual(smtlab.main(["sweep", "--full-crm", "--all-writes", "--admission-only",
                                                 "--label", f"invalid{i}"]), 0)
            run.assert_not_called()

    def test_incomplete_or_remote_sweep_refused_before_command(self):
        with mock.patch.object(subprocess, "run") as run:
            self.assertNotEqual(smtlab.main(["sweep", "--full-crm"]), 0)
            for flags in (["--repeat", "0"], ["--label", "../outside"]):
                self.assertNotEqual(smtlab.main(["sweep", "--full-crm", "--admission-only", *flags]), 0)
            trust = self.home / "runs/crm-postgres-mysql/lab-trust.json"
            trust.unlink()
            self.assertNotEqual(smtlab.main(["sweep", "--full-crm", "--admission-only"]), 0)
            smtlab.write_private(trust, "{}\n")
            (self.home / "runs/crm-mssql-mysql/migration.yaml").unlink()
            self.assertNotEqual(smtlab.main(["sweep", "--full-crm", "--admission-only"]), 0)
            run.assert_not_called()

    def test_conflicting_selectors_are_refused(self):
        for flags in (["--admission-only", "--allow-remote"], ["--only", "crm-", "--full-crm"]):
            with self.assertRaises(SystemExit) as stop:
                smtlab.main(["sweep", *flags])
            self.assertEqual(stop.exception.code, 2)
