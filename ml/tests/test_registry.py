import unittest
from types import SimpleNamespace
from unittest.mock import Mock

from ml.evaluate import gate
from ml.registry import point_candidate, release_allowed


class PolicyTests(unittest.TestCase):
    def test_reject_dirty_or_missing_evidence(self):
        clean = dict(experiment="E5", quality_passed=True, verified=True)
        both = dict(batch_parity=True, api_parity=True)
        self.assertTrue(release_allowed(clean, **both))
        self.assertFalse(release_allowed(clean))
        self.assertFalse(release_allowed(clean, batch_parity=True))
        for change in (
            dict(experiment="E3"),
            dict(experiment="E4"),
            dict(quality_passed=False),
            dict(verified=False),
        ):
            self.assertFalse(release_allowed({**clean, **change}, **both))
        baseline = dict(brier=0.12)
        report = dict(roc_auc=0.75, brier=0.1, ranking=dict(lift=1.5))
        self.assertTrue(gate(report, baseline))
        for change in (dict(roc_auc=0.71), dict(brier=0.12), dict(ranking=dict(lift=None))):
            self.assertFalse(gate({**report, **change}, baseline))

    def test_failed_readback_restores_previous_alias(self):
        for previous in ("1", None):
            client = Mock()
            client.get_registered_model.side_effect = [
                SimpleNamespace(aliases={"candidate": previous}),
                SimpleNamespace(aliases={"candidate": "2"}),
            ]
            with self.assertRaises(ValueError):
                point_candidate(
                    client, "demo", "2", Mock(side_effect=ValueError("failed readback"))
                )
            if previous:
                client.set_registered_model_alias.assert_called_with("demo", "candidate", previous)
            else:
                client.delete_registered_model_alias.assert_called_once_with("demo", "candidate")

    def test_champion_cannot_be_changed(self):
        client = Mock()
        with self.assertRaises(ValueError):
            point_candidate(client, "demo", "2", Mock(), alias="champion")
        client.set_registered_model_alias.assert_not_called()
