import json
import logging
import os
from urllib.request import Request, urlopen

log = logging.getLogger(__name__)


def alert_failure(context):
    """Post to Slack when a task has failed all its retries."""
    url = os.environ.get("SLACK_WEBHOOK_URL")
    if not url:
        log.info("SLACK_WEBHOOK_URL is not set, so no alert was sent")
        return
    ti = context["task_instance"]
    text = (f":scream: {ti.dag_id}.{ti.task_id} failed, run {context['run_id']}\n"
            f"Error: {context.get('exception')}\nLog: {ti.log_url}")
    request = Request(url, data=json.dumps({"text": text}).encode(),
                      headers={"Content-Type": "application/json"})
    urlopen(request, timeout=10).close()
