"""
What a Fargate job logs about itself, so it can be followed in CloudWatch without the database. Each line is one
JSON object with an "event":

- job_started: the process type, the job's msg_id and request_id, its inputs (the task's environment without
  secrets or system settings), and each *_PATH setting with whether that program exists.
- job_finished: status (passed, failed or no_result), duration, and the error. The task exits with code 1 when
  the job failed, so /aws/events/<env>-fargate-tasks shows it.
- program_started / program_finished / program_missing: each external program (run_video_slam) with its exit
  code and, when it failed, the end of its output.

In Logs Insights, e.g.:  fields @timestamp, event, status, error | filter msg_id = "<id>"

The same as fargate-handlers' and open3d-handlers' job_log.py, except:
- the job id is MSG_ID, as the T60 task is given it;
- a crash is reported through rabbitMq.publisher.Publisher;
- a job reports one result per video, so a crash is reported unless a "failed" result was already sent (the
  others report one only when nothing was sent).
"""
import json
import os
import re
import shutil
import subprocess
import sys
import time
import traceback
from collections import deque

# The end of an error or of a failed program's output, as logged
ERROR_LOG_CHARS = 4000
# A crash's error as sent to the API, which shows it to the user: the exception, not its traceback
API_ERROR_CHARS = 500
PROGRAM_OUTPUT_TAIL_LINES = 40
INPUT_VALUE_CHARS = 500

# Not inputs: the image's and AWS's own settings, and the broker connection
SYSTEM_SETTINGS = {"PATH", "HOME", "HOSTNAME", "LANG", "PWD", "OLDPWD", "SHLVL", "TERM", "GPG_KEY", "_", "SHELL",
                   "USER", "LD_LIBRARY_PATH", "DISPLAY", "QUEUE_NAME", "EXCHANGE_NAME", "processing_count",
                   "TOTAL_COUNT"}
SYSTEM_PREFIXES = ("AWS_", "ECS_", "AMQP_", "PYTHON", "CONDA", "LC_", "XDG_")
# Never logged: e.g. AWS_SECRET_ACCESS_KEY, AMQP_PASS, ACCESS_TOKEN, apiPassword, apiKey, accessKeyId, dbPass,
# SENTRY_DSN, Authorization
SECRET_NAME = re.compile(r"(^|_)(KEY|SECRET|TOKEN|PASS|PASSWD|PASSWORD|CREDENTIALS?|AUTH|DSN)(_|$)|secret|token|passw"
                         r"|apikey|accesskey|authoriz|(?-i:[a-z](Key|Pass|Auth)$)", re.IGNORECASE)
# S3 object keys, and a hash_key: inputs, not secrets
SECRET_EXCEPTIONS = re.compile(r"^(source|object|s3|target|hash)_?key$", re.IGNORECASE)
# A presigned S3 link's query string is a credential for as long as it is valid
# (SigV4 X-Amz-Signature, SigV2 and CloudFront Signature=)
SIGNED_QUERY = re.compile(r"\?[^\s\"']*(X-Amz-|Signature=)[^\s\"']*", re.IGNORECASE)
# A user name and password in a link, e.g. amqps://user:pass@host or redis://:pass@host; up to the last @ before
# the path, so a password containing @ goes whole
URL_CREDENTIALS = re.compile(r"(\w+://)[^/\s]*@")

# What send_message reported for this job: {"type", "error", "sent"}
_results = []


class ProgramError(RuntimeError):
    """An external program was missing or exited with a non-zero code"""


def log(event, **fields):
    print(json.dumps({"event": event, **{key: value for key, value in fields.items() if value is not None}},
                     default=str), flush=True)


def _redact(value):
    value = SIGNED_QUERY.sub("?<signed query removed>", str(value))
    return URL_CREDENTIALS.sub(r"\1<credentials removed>@", value)


def _is_secret(name):
    return bool(SECRET_NAME.search(name)) and not SECRET_EXCEPTIONS.match(name)


def job_ids(environ=os.environ):
    return {"msg_id": environ.get("MSG_ID") or environ.get("messageId") or environ.get("async_msg_id")
            or environ.get("msg_id"),
            "request_id": environ.get("REQUEST_ID")}


def job_inputs(environ=os.environ):
    """The task's environment as set for this job, without system settings and secrets"""
    return {name: _redact(value)[:INPUT_VALUE_CHARS] for name, value in sorted(environ.items())
            if name not in SYSTEM_SETTINGS and not name.startswith(SYSTEM_PREFIXES) and not _is_secret(name)}


def program_paths(environ=os.environ):
    """Each *_PATH setting that names a file, and whether the program is there"""
    return {name: {"path": value, "found": os.path.isfile(value), "executable": os.access(value, os.X_OK)}
            for name, value in sorted(environ.items()) if name.endswith("_PATH") and value.startswith("/")}


def record_result(message, sent):
    """Called by send_message for every result it reports"""
    message = message if isinstance(message, dict) else {}
    _results.append({"type": message.get("type"), "error": message.get("error"), "sent": sent})


def _notify_failure(error):
    """The job crashed: tell the API, or the job and its notification stay "processing" for good"""
    from rabbitMq.publisher import Publisher  # late: the publisher imports this module
    environ = os.environ
    Publisher().publish_message({"type": "failed", "msg_id": job_ids(environ)["msg_id"], "error": error,
                                 "notification_id": environ.get("NOTIFICATION_ID") or None,
                                 "project_id": environ.get("PROJECT_ID") or None})


def run_job(process_type, handle):
    """Runs handle() between job_started and job_finished lines; exits with code 1 when the job failed"""
    ids = job_ids()
    started = time.monotonic()
    log("job_started", process_type=process_type, **ids, inputs=job_inputs(), programs=program_paths() or None)

    error = None
    try:
        handle()
    except Exception as exception:
        error = _redact(traceback.format_exc())[-ERROR_LOG_CHARS:]
        print(error, flush=True)
        # Earlier videos may have reported "passed": the job as a whole still failed
        if not any(result["type"] == "failed" for result in _results):
            try:
                _notify_failure(_redact(f"{type(exception).__name__}: {exception}")[:API_ERROR_CHARS])
            except Exception:
                print(f"Could not report the failure: {traceback.format_exc()}", flush=True)

    failed = [result for result in _results if result["type"] == "failed"]
    unsent = [result for result in _results if not result["sent"]]
    if error or failed or unsent:
        status = "failed"
    else:
        status = "passed" if _results else "no_result"
    reported_error = _redact(failed[0].get("error") or "the handler reported the job failed")[-ERROR_LOG_CHARS:] \
        if failed else None
    if not error and failed:
        # The job reported the failure and then ended normally
        error, reported_error = reported_error, None
    elif not error and unsent:
        error = "the result could not be sent to the API"

    log("job_finished", process_type=process_type, **ids, status=status,
        duration_seconds=round(time.monotonic() - started, 1), results_sent=len(_results) - len(unsent), error=error,
        reported_error=reported_error)
    sys.exit(1 if status == "failed" else 0)


def run_program(args, name=None, **popen_kwargs):
    """
    Runs an external program, streaming its output to the log as before. Logs its exit code and, when it failed,
    the end of its output; raises ProgramError when it is missing or exits with a non-zero code.
    """
    args = [str(arg) for arg in args]
    program = args[0]
    name = name or os.path.basename(program)
    if not (os.path.isfile(program) or shutil.which(program)):
        log("program_missing", program=name, path=program)
        raise ProgramError(f"{name} not found at {program!r}")

    log("program_started", program=name, args=[_redact(arg) for arg in args[1:]])
    started = time.monotonic()
    tail = deque(maxlen=PROGRAM_OUTPUT_TAIL_LINES)
    # Read as bytes and split on newlines only: a progress bar redraws its line with \r, and each redraw would
    # otherwise be its own log line, pushing the real error out of the tail
    with subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, **popen_kwargs) as process:
        for raw_line in process.stdout:
            line = raw_line.decode("utf-8", errors="replace")
            print(line, end="", flush=True)
            last_redraw = line.rstrip("\r\n").rsplit("\r", 1)[-1].rstrip()
            if last_redraw:
                tail.append(last_redraw)
        exit_code = process.wait()

    output_tail = "\n".join(tail)[-ERROR_LOG_CHARS:]
    log("program_finished", program=name, exit_code=exit_code, duration_seconds=round(time.monotonic() - started, 1),
        output_tail=output_tail if exit_code else None)
    if exit_code:
        # Sent on to the API, which shows it to the user: the output stays in program_finished
        raise ProgramError(f"{name} exited with code {exit_code}")
    return exit_code
