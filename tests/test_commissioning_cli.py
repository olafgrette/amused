import io
import json
import unittest
from unittest.mock import patch

from amused import cli


class TargetProtocolTests(unittest.TestCase):
    def invoke(self, source):
        stdin = io.TextIOWrapper(io.BytesIO(source))
        with stdin, patch("sys.stdin", stdin), patch("sys.stdout", new_callable=io.StringIO) as out:
            with patch("sys.stderr", new_callable=io.StringIO) as err:
                code = cli.main(["pair-target"])
        return code, out.getvalue(), err.getvalue()

    def test_committed_status_survives_unavailable_or_invalid_broker_status(self):
        receipt = {"state": "committed", "attempt_id": "a" * 32, "node_id": "gadget-123abc"}
        for reply, expected in (
            (dict(node_id=receipt["node_id"], registered=True), True),
            (dict(node_id=receipt["node_id"], registered=False), False),
            (dict(node_id="gadget-000000", registered=True), False),
            (ConnectionRefusedError(), None),
            ([], None),
        ):
            with self.subTest(reply=reply), patch.object(cli.host, "prepare_state"), \
                    patch("amused.commissioning.handle_request", return_value=receipt.copy()), \
                    patch.object(cli, "read_status", side_effect=[reply]):
                code, out, err = self.invoke(b'{"op":"attempt-status"}')
                self.assertEqual((code, err), (0, ""))
                self.assertEqual(json.loads(out), {**receipt, "registered": expected})

    def test_invalid_request_never_reaches_state_or_echoes_data(self):
        for data in (b'{"op":"reserve","op":"private-marker"}', b'[]', b'x' * (1024 * 1024 + 1)):
            with self.subTest(size=len(data)), patch.object(cli.host, "prepare_state") as prepare:
                code, out, err = self.invoke(data)
                self.assertEqual((code, out), (1, ""))
                self.assertNotIn("private-marker", err)
                prepare.assert_not_called()
