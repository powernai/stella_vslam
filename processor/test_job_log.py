"""job_log: what the T60 job logs about itself, and its exit code. Mostly the same as fargate-handlers' test.

Run from the processor directory: python3 -m unittest test_job_log
"""
import contextlib
import io
import json
import os
import sys
import types
import unittest
from unittest import mock

sys.path.insert(0, os.path.abspath(os.path.dirname(__file__)))

import job_log  # noqa: E402


def _events(output):
    return [json.loads(line) for line in output.splitlines() if line.startswith('{"event"')]


class JobLogTestCase(unittest.TestCase):
    def setUp(self):
        job_log._results.clear()

    def run_job(self, handle, environ=None):
        """run_job with this environment; returns its exit code and the events it logged"""
        output = io.StringIO()
        environ = {"MSG_ID": "42", "REQUEST_ID": "req-12345678", **(environ or {})}
        with mock.patch.dict(os.environ, environ, clear=True), contextlib.redirect_stdout(output), \
                self.assertRaises(SystemExit) as exited:
            job_log.run_job("cloud_converter", handle)
        return exited.exception.code, _events(output.getvalue())


class InputsTests(JobLogTestCase):
    def test_secrets_and_system_settings_are_left_out(self):
        inputs = job_log.job_inputs({
            "AWS_SECRET_ACCESS_KEY": "x", "AMQP_PASS": "x", "ACCESS_TOKEN": "x", "apiPassword": "x", "PATH": "/bin",
            "ECS_CONTAINER_METADATA_URI_V4": "x", "messageId": "42", "sourceKey": "p/BIM/a.ifc", "s3Bucket": "b"})

        self.assertEqual(inputs, {"messageId": "42", "s3Bucket": "b", "sourceKey": "p/BIM/a.ifc"})

    def test_presigned_links_lose_their_signature(self):
        inputs = job_log.job_inputs({"file": "https://b.s3.amazonaws.com/a.las?X-Amz-Signature=abc&X-Amz-Expires=60"})

        self.assertEqual(inputs["file"], "https://b.s3.amazonaws.com/a.las?<signed query removed>")

    def test_more_secret_names_are_left_out_and_hash_key_is_kept(self):
        inputs = job_log.job_inputs({"apiKey": "x", "accessKeyId": "x", "dbPass": "x", "Authorization": "x",
                                     "SENTRY_DSN": "x", "hash_key": "abc", "monkeyCount": "2"})

        self.assertEqual(inputs, {"hash_key": "abc", "monkeyCount": "2"})

    def test_links_lose_passwords_and_other_kinds_of_signature(self):
        inputs = job_log.job_inputs({
            "A_URL": "https://user:p@ss@host/x", "B_URL": "redis://:pw@host:6379",
            "c": "https://cdn.example.com/f?Policy=p&Signature=s&Key-Pair-Id=k",
            "d": "https://b.s3.amazonaws.com/f?x-amz-signature=s"})

        self.assertEqual(inputs, {"A_URL": "https://<credentials removed>@host/x",
                                  "B_URL": "redis://<credentials removed>@host:6379",
                                  "c": "https://cdn.example.com/f?<signed query removed>",
                                  "d": "https://b.s3.amazonaws.com/f?<signed query removed>"})

    def test_program_paths_say_whether_the_program_is_there(self):
        paths = job_log.program_paths({"POTREE_BUILD_PATH": "/no/such/PotreeConverter", "PY": sys.executable,
                                       "SH_PATH": "/bin/sh", "OTHER_PATH": "relative/path"})

        self.assertEqual(paths, {
            "POTREE_BUILD_PATH": {"path": "/no/such/PotreeConverter", "found": False, "executable": False},
            "SH_PATH": {"path": "/bin/sh", "found": True, "executable": True}})


class RunJobTests(JobLogTestCase):
    def test_reported_success_exits_0(self):
        code, events = self.run_job(lambda: job_log.record_result({"type": "cloud_convert"}, sent=True))

        self.assertEqual(code, 0)
        started, finished = events
        self.assertEqual((started["event"], started["msg_id"], started["request_id"]), ("job_started", "42", "req-12345678"))
        self.assertEqual(started["inputs"], {"MSG_ID": "42", "REQUEST_ID": "req-12345678"})
        self.assertEqual((finished["event"], finished["status"], finished["results_sent"]), ("job_finished", "passed", 1))
        self.assertNotIn("error", finished)

    def test_reported_failure_exits_1_with_its_error(self):
        code, events = self.run_job(
            lambda: job_log.record_result({"type": "failed", "error": "PotreeConverter exited with code 1"}, sent=True))

        self.assertEqual(code, 1)
        self.assertEqual(events[-1]["status"], "failed")
        self.assertEqual(events[-1]["error"], "PotreeConverter exited with code 1")

    def test_a_result_that_could_not_be_sent_fails_the_job(self):
        code, events = self.run_job(lambda: job_log.record_result({"type": "cloud_convert"}, sent=False))

        self.assertEqual(code, 1)
        self.assertEqual(events[-1]["error"], "the result could not be sent to the API")

    def _publisher(self):
        """A stand-in rabbitMq.publisher whose Publisher records what it sends"""
        publisher = types.ModuleType("rabbitMq.publisher")
        sent = []

        def publish_message(body):
            sent.append(body)
            job_log.record_result(body, sent=True)

        publisher.Publisher = mock.Mock(return_value=mock.Mock(publish_message=publish_message))
        return publisher, sent

    def test_a_crash_is_reported_to_the_api(self):
        publisher, sent = self._publisher()

        def crash():
            raise ValueError("Inputs don't match: 2 videos (ALL_VIDEO_PATH), 1 camera files")

        with mock.patch.dict(sys.modules, {"rabbitMq.publisher": publisher}):
            code, events = self.run_job(crash, {"NOTIFICATION_ID": "n-1", "PROJECT_ID": "p-1"})

        self.assertEqual(code, 1)
        self.assertEqual([(m["type"], m["msg_id"], m["notification_id"], m["project_id"]) for m in sent],
                         [("failed", "42", "n-1", "p-1")])
        # The API shows this to the user: the exception, not the traceback
        self.assertEqual(sent[0]["error"], "ValueError: Inputs don't match: 2 videos (ALL_VIDEO_PATH), 1 camera files")
        self.assertIn("Traceback", events[-1]["error"])
        self.assertEqual(events[0]["msg_id"], "42")

    def test_a_crash_s_error_loses_link_credentials_before_it_is_logged_or_sent(self):
        publisher, sent = self._publisher()

        def crash():
            raise ConnectionError("could not connect to amqps://cpms:s3cret@broker:5671/")

        with mock.patch.dict(sys.modules, {"rabbitMq.publisher": publisher}):
            code, events = self.run_job(crash)

        self.assertNotIn("s3cret", sent[0]["error"])
        self.assertNotIn("s3cret", events[-1]["error"])

    def test_a_crash_after_earlier_videos_passed_is_still_reported(self):
        publisher, sent = self._publisher()

        def second_video_fails():
            job_log.record_result({"type": "t60", "status": "passed"}, sent=True)
            raise RuntimeError("Video 2 of 2 (s3://v2.mp4) failed after 1 processed: run_video_slam exited with code 1")

        with mock.patch.dict(sys.modules, {"rabbitMq.publisher": publisher}):
            code, events = self.run_job(second_video_fails)

        self.assertEqual(code, 1)
        self.assertEqual([m["type"] for m in sent], ["failed"])
        self.assertIn("Video 2 of 2", sent[0]["error"])
        self.assertEqual((events[-1]["status"], events[-1]["results_sent"]), ("failed", 2))

    def test_a_failure_already_reported_is_not_reported_twice(self):
        publisher, sent = self._publisher()

        def reported_then_raised():
            job_log.record_result({"type": "failed", "error": "x"}, sent=True)
            raise RuntimeError("x")

        with mock.patch.dict(sys.modules, {"rabbitMq.publisher": publisher}):
            code, _ = self.run_job(reported_then_raised)

        self.assertEqual((code, sent), (1, []))

    def test_no_result_exits_0(self):
        code, events = self.run_job(lambda: None)

        self.assertEqual((code, events[-1]["status"]), (0, "no_result"))


class RunProgramTests(JobLogTestCase):
    def run_program(self, args, name=None):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            try:
                return job_log.run_program(args, name=name), output.getvalue()
            except job_log.ProgramError as error:
                return error, output.getvalue()

    def test_output_is_streamed_and_the_exit_code_logged(self):
        result, output = self.run_program(["/bin/sh", "-c", "echo converting; echo done"], name="Potree")

        self.assertEqual(result, 0)
        self.assertIn("converting\ndone\n", output)
        finished = _events(output)[-1]
        self.assertEqual((finished["event"], finished["program"], finished["exit_code"]), ("program_finished", "Potree", 0))
        self.assertNotIn("output_tail", finished)

    def test_a_failure_raises_with_the_end_of_the_output(self):
        error, output = self.run_program(["/bin/sh", "-c", "echo reading a.las; echo 'bad header' >&2; exit 3"],
                                         name="PotreeConverter")

        self.assertIsInstance(error, job_log.ProgramError)
        # Sent on to the API, which shows it to the user: the output is only logged
        self.assertEqual(str(error), "PotreeConverter exited with code 3")
        self.assertEqual(_events(output)[-1]["output_tail"], "reading a.las\nbad header")

    def test_progress_bar_redraws_do_not_push_the_error_out_of_the_tail(self):
        script = ("import sys\n"
                  "for i in range(100): sys.stdout.write('\\r[' + '#' * (i % 40) + ']')\n"
                  "print()\nprint('real error: tracking lost')\nsys.exit(2)")
        result, output = self.run_program([sys.executable, "-c", script], name="run_video_slam")

        self.assertIsInstance(result, job_log.ProgramError)
        tail = _events(output)[-1]["output_tail"].splitlines()
        self.assertEqual(tail[-1], "real error: tracking lost")
        self.assertLess(len(tail), 4)

    def test_a_missing_program_raises_and_names_its_path(self):
        error, output = self.run_program(["/opt/missing/PotreeConverter", "-i", "a.las"])

        self.assertIn("PotreeConverter not found at '/opt/missing/PotreeConverter'", str(error))
        self.assertEqual(_events(output)[-1]["event"], "program_missing")


if __name__ == "__main__":
    unittest.main()
