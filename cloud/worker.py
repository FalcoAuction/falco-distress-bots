"""Cloud adapters for the existing collector/parser and protected import RPC."""
import email
import csv
import hashlib
import imaplib
import json
import os
import re
import tempfile
from datetime import datetime, timezone
from contextlib import closing
from email import policy
from email.utils import parseaddr
from pathlib import Path

import requests
import asset_discovery as discovery
import muse_import
import liquidation_discovery as liquidation

MAILBOX = 'patarmour2003@gmail.com'
CSV_NAME = re.compile(r'falco-assets-\d{4}-\d{2}-\d{2}\.csv', re.I)
MAX_ATTACHMENT = 4 * 1024 * 1024
LIQUIDATION_REVISION = 2


def collector_jobs():
    return {s['id'] for s in json.loads(discovery.CONFIG.read_text())['sources'] if s['status'] == 'enabled'} | {'liquidations'}


class WorkerError(RuntimeError):
    """Only fixed, non-sensitive error codes cross the HTTP/log boundary."""


class Store:
    def __init__(self):
        self.url = os.environ['SUPABASE_URL'].rstrip('/') + '/rest/v1/'
        key = os.environ['SUPABASE_SERVICE_ROLE_KEY']
        self.headers = {'apikey': key, 'Authorization': 'Bearer ' + key}

    def request(self, method, path, **kwargs):
        response = requests.request(method, self.url + path, headers=self.headers, timeout=90, **kwargs)
        if not response.ok:
            raise WorkerError('database_request_failed')
        return response.json()

    def claim(self, job):
        return self.request('POST', 'rpc/asset_worker_claim', json={'p_job': job})

    def warn_rows(self):
        rows = []
        while True:
            page = self.request('GET', 'homeowner_requests_staging', params={
                'select': 'id,full_name,raw_payload', 'bot_source': 'eq.warn_notices',
                'order': 'id', 'limit': 500, 'offset': len(rows)})
            rows.extend(page)
            if len(page) < 500:
                return rows
            if len(rows) >= 10000:
                raise WorkerError('warn_candidate_limit_requires_review')

    def checkpoint(self, job, token, state, files=None, snapshots=None, report=None, status='running'):
        return self.request('POST', 'rpc/asset_worker_checkpoint', json={
            'p_job': job, 'p_token': token, 'p_state': state, 'p_files': files or [],
            'p_snapshots': snapshots or [], 'p_report': report or {}, 'p_status': status})

    def health(self):
        rows = self.request('GET', 'asset_worker_jobs?select=job,status,started_at,last_success,report')
        now = datetime.now(timezone.utc)
        for row in rows:
            last = row['last_success']
            row['stale'] = not last or (now - datetime.fromisoformat(last)).total_seconds() > (86400 if row['job'] == 'muse' else 172800)
        expected = collector_jobs()
        collectors = [r for r in rows if r['job'] in expected]
        collectors_healthy = {r['job'] for r in collectors} == expected and all(not r['stale'] and r['status'] not in ('failed','partial') for r in collectors)
        gmail_configured = bool(os.environ.get('FALCO_GMAIL_APP_PASSWORD', '').strip())
        return {'jobs': rows, 'collectors_healthy': collectors_healthy, 'gmail_configured': gmail_configured,
                'healthy': gmail_configured and any(r['job'] == 'muse' for r in rows) and collectors_healthy and all(not r['stale'] and r['status'] not in ('failed','partial') for r in rows)}

    def fail(self, job, token, code):
        self.request('POST', 'rpc/asset_worker_fail', json={'p_job': job, 'p_token': token, 'p_code': code})


def source_run(job, store, claim):
    source = next(s for s in json.loads(discovery.CONFIG.read_text())['sources'] if s['id'] == job)
    source['run_budget_seconds'] = 200
    today = datetime.now(timezone.utc).date().isoformat()
    state = claim['state']
    # Only one successful collection per UTC day, even when retry schedules fire.
    if state.get('completed_on') == today:
        report = {'job': job, 'status': 'ok', 'already_completed': True}
        store.checkpoint(job, claim['token'], state, report=report, status='ok')
        return report
    with tempfile.TemporaryDirectory(prefix='falco-') as folder:
        root = Path(folder)
        with closing(discovery.database(root / 'history.sqlite3')) as db:
            db.executemany('INSERT INTO listing_state VALUES(?,?,?,?,?)', state.get('listings', []))
            db.commit()
        result = discovery.collect(source, root, today, 100000)
        # The collector may expose URLs/errors locally. Cloud reports contain only counts/codes.
        report = {k: result[k] for k in ('source','status','discovered','read','exported','held')}
        report['errors'] = len(result['errors'])
        report['detail_limit_reached'] = result.get('detail_limit_reached', False)
        report['index_limit_reached'] = result.get('index_limit_reached', False)
        report['remaining_for_today'] = result.get('remaining_for_today', 0)
        if source.get('adapter') == 'closure':
            report.update({k: result.get(k, 0) for k in ('source_records', 'unmapped_candidates')})
        files = muse_import.prepare_files([Path(result['csv'])]) if result.get('csv') else []
        with closing(discovery.database(root / 'history.sqlite3')) as db:
            new_state = {'listings': list(db.execute('SELECT * FROM listing_state'))}
            snapshots = list(db.execute('SELECT * FROM listing_snapshots'))
        status = 'ok' if result['status'] == 'ok' else 'partial' if result['read'] else 'failed'
        report['status'] = status
        if status == 'ok' and not report['remaining_for_today']:
            new_state['completed_on'] = today
        imported = store.checkpoint(job, claim['token'], new_state, files, snapshots, report, status)
        report['import'] = imported
        return report


def liquidation_run(store, claim):
    today = datetime.now(timezone.utc).date().isoformat()
    if claim['state'].get('completed_on') == today and claim['state'].get('revision') == LIQUIDATION_REVISION:
        report = dict(claim['state'].get('last_report', {}), job='liquidations', status='ok', already_completed=True)
        store.checkpoint('liquidations', claim['token'], claim['state'], report=report, status='ok')
        return report
    source = next(s for s in json.loads(discovery.CONFIG.read_text())['sources'] if s['id'] == 'closures')
    state, rows, report = liquidation.collect(claim['state'], store.warn_rows(), today, source)
    with tempfile.TemporaryDirectory(prefix='falco-liquidation-') as folder:
        files = []
        if rows:
            path = Path(folder) / ('falco-liquidations-' + today + '.csv')
            with path.open('w', encoding='utf-8', newline='') as stream:
                writer = csv.DictWriter(stream, fieldnames=discovery.HEADERS)
                writer.writeheader(); writer.writerows(rows)
            files = muse_import.prepare_files([path])
        if report['status'] == 'ok':
            state['completed_on'] = today
            state['revision'] = LIQUIDATION_REVISION
        state['last_report'] = dict(report)
        # Candidate evidence and the protected import commit together. A lost response
        # replays the same file safely; no separate contact-writing code exists here.
        report['import'] = store.checkpoint('liquidations', claim['token'], state, files,
                                            report=report, status=report['status'])
    return report


def attachments(raw):
    message = email.message_from_bytes(raw, policy=policy.default)
    if parseaddr(message.get('From', ''))[1].lower() != MAILBOX or 'FALCO-ASSETS' not in str(message.get('Subject', '')).upper():
        raise WorkerError('unexpected_message')
    found = []
    names = set()
    for part in message.walk():
        name = part.get_filename() or ''
        if not CSV_NAME.fullmatch(name):
            continue
        data = part.get_payload(decode=True)
        if not data or len(data) > MAX_ATTACHMENT or name.lower() in names:
            raise WorkerError('invalid_attachment')
        names.add(name.lower()); found.append((name, data))
    if not found or len(found) > 50:
        raise WorkerError('missing_or_excess_attachments')
    return found


class Gmail:
    def __enter__(self):
        password = os.environ.get('FALCO_GMAIL_APP_PASSWORD', '').replace(' ', '').strip()
        if not password:
            raise WorkerError('gmail_authorization_required')
        self.client = imaplib.IMAP4_SSL('imap.gmail.com', timeout=45)
        try:
            self.client.login(MAILBOX, password)
            status, folders = self.client.list()
            if status != 'OK':
                raise WorkerError('gmail_folders_failed')
            sent = next((re.search(rb'"([^"\r\n]+)"$', f).group(1).decode() for f in folders
                         if b'\\Sent' in f and re.search(rb'"([^"\r\n]+)"$', f)), None)
            if not sent:
                raise WorkerError('gmail_sent_folder_missing')
            status, _ = self.client.select('"' + sent + '"', readonly=True)
            if status != 'OK':
                raise WorkerError('gmail_readonly_select_failed')
            self.validity = self.client.response('UIDVALIDITY')[1][0].decode()
            return self
        except Exception:
            self.client.logout()
            raise

    def __exit__(self, *args):
        self.client.logout()

    def candidates(self):
        query = 'from:' + MAILBOX + ' subject:FALCO-ASSETS has:attachment after:2026/12/02 -in:spam -in:trash -in:drafts'
        status, values = self.client.uid('search', None, 'X-GM-RAW', '"' + query + '"')
        if status != 'OK':
            raise WorkerError('gmail_search_failed')
        return sorted(values[0].decode().split(), key=int, reverse=True)

    def read(self, uid):
        status, values = self.client.uid('fetch', uid, '(RFC822.SIZE)')
        size = re.search(rb'RFC822.SIZE (\d+)', b' '.join(v for v in values if isinstance(v, bytes)))
        if status != 'OK' or not size or int(size[1]) > 24 * 1024 * 1024:
            raise WorkerError('gmail_message_size_invalid')
        status, values = self.client.uid('fetch', uid, '(BODY.PEEK[])')
        payloads = [v[1] for v in values if isinstance(v, tuple)]
        if status != 'OK' or len(payloads) != 1:
            raise WorkerError('gmail_download_failed')
        return payloads[0]


def mail_run(store, claim, gmail_factory=Gmail):
    state = claim['state']
    receipts = state.setdefault('messages', {})
    report = {'job': 'muse', 'status': 'ok', 'messages': 0, 'files': 0, 'errors': 0, 'backlog': 0}
    with gmail_factory() as mail:
        pending = [uid for uid in mail.candidates() if not receipts.get(mail.validity + ':' + uid, {}).get('complete')]
        report['backlog'] = max(0, len(pending) - 20)
        for uid in pending[:20]:
            key = mail.validity + ':' + uid
            try:
                with tempfile.TemporaryDirectory(prefix='falco-mail-') as folder:
                    paths = []
                    for name, data in attachments(mail.read(uid)):
                        path = Path(folder) / name; path.write_bytes(data); paths.append(path)
                    # Validate the entire message before committing any of its files.
                    files = muse_import.prepare_files(paths)
                    receipt = receipts.setdefault(key, {'files': {}})
                    for file in files:
                        if receipt['files'].get(file['filename']) == file['hash']:
                            continue
                        receipt['files'][file['filename']] = file['hash']
                        # Original bytes hash and acknowledgement commit together. A crash replays safely.
                        store.checkpoint('muse', claim['token'], state, [file], report=report)
                        report['files'] += 1
                    receipt['complete'] = True
                    store.checkpoint('muse', claim['token'], state, report=report)
                    report['messages'] += 1
            except (ValueError, email.errors.MessageError):
                report['errors'] += 1
    if report['errors'] or report['backlog']:
        report['status'] = 'partial'
    store.checkpoint('muse', claim['token'], state, report=report, status=report['status'])
    return report


def run(job, store=None):
    store = store or Store()
    claim = store.claim(job)
    if claim.get('busy'):
        return {'job': job, 'status': 'busy'}
    try:
        if job == 'muse':
            return mail_run(store, claim)
        if job == 'liquidations':
            return liquidation_run(store, claim)
        return source_run(job, store, claim)
    except Exception as exc:
        code = str(exc) if isinstance(exc, WorkerError) else type(exc).__name__
        # Never checkpoint possibly mutated in-memory receipts after a failed transaction.
        try:
            store.fail(job, claim['token'], code)
        except Exception:
            pass  # The lease expires if the database is unavailable.
        return {'job': job, 'status': 'failed', 'error': code}
