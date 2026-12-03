import hmac
import os
from flask import Flask, jsonify, request
import worker

app = Flask(__name__)


@app.after_request
def no_cache(response):
    response.headers['Cache-Control'] = 'no-store'
    return response


@app.before_request
def authenticate():
    secret = os.environ.get('CRON_SECRET', '')
    if not secret or not hmac.compare_digest(request.headers.get('Authorization', ''), 'Bearer ' + secret):
        return jsonify(error='unauthorized'), 401


@app.get('/api/health')
def health():
    report = worker.Store().health()
    return jsonify(report), 200 if report['healthy'] else 503


@app.get('/api/jobs/<job>')
def job(job):
    if job != 'muse' and job not in worker.collector_jobs():
        return jsonify(error='unknown_job'), 404
    if job == 'muse' and not os.environ.get('FALCO_GMAIL_APP_PASSWORD', '').strip():
        return jsonify(job=job, status='awaiting_authorization'), 200
    report = worker.run(job)
    return jsonify(report), 503 if report['status'] in ('failed', 'partial') else 200
