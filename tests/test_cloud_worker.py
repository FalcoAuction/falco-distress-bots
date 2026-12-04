import copy
import importlib.util
import json
import os
import sys
import tempfile
import unittest
from email.message import EmailMessage
from contextlib import closing
from pathlib import Path
from unittest.mock import patch, MagicMock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'cloud'))
sys.path.insert(0, str(ROOT / 'src/automation'))
spec = importlib.util.spec_from_file_location('muse_import', os.environ.get('MUSE_IMPORTER', str(ROOT.parent / 'falco-site-muse-import/scripts/import-muse.py')))
parser = importlib.util.module_from_spec(spec); spec.loader.exec_module(parser)
sys.modules['muse_import'] = parser
import worker
from app import app


class FakeStore:
    def __init__(self):
        self.state = {}; self.calls = []; self.fail_after = None

    def checkpoint(self, job, token, state, files=None, snapshots=None, report=None, status='running'):
        if self.fail_after == len(self.calls):
            raise worker.WorkerError('database_request_failed')
        self.calls.append(copy.deepcopy(files or [])); self.state = copy.deepcopy(state)
        return {'files': len(files or [])}


class Mail:
    validity = '7'
    data = b''
    def __enter__(self): return self
    def __exit__(self, *args): pass
    def candidates(self): return ['9']
    def read(self, uid): return self.data


def message(*attachments):
    msg = EmailMessage(); msg['From'] = worker.MAILBOX; msg['Subject'] = 'FALCO-ASSETS'
    msg.set_content('Export')
    for name, data in attachments:
        msg.add_attachment(data, maintype='text', subtype='csv', filename=name)
    return msg.as_bytes()


class CloudTests(unittest.TestCase):
    def test_new_liquidation_revision_runs_even_after_today_completed(self):
        store = FakeStore(); store.warn_rows = lambda: []
        today = worker.datetime.now(worker.timezone.utc).date().isoformat()
        with patch.object(worker.liquidation, 'collect', return_value=({}, [], {'status': 'ok'})) as collect:
            worker.liquidation_run(store, {'token': 't', 'state': {'completed_on': today, 'revision': worker.LIQUIDATION_REVISION - 1}})
        collect.assert_called_once()
        self.assertEqual(store.state['revision'], worker.LIQUIDATION_REVISION)

    def test_liquidation_evidence_and_import_checkpoint_together_and_replay(self):
        store = FakeStore(); store.warn_rows = lambda: []
        row = dict.fromkeys(worker.discovery.HEADERS, '')
        row.update(date_seen='2026-12-04', asset_class='business_equipment', post_url='https://example.com/',
                   seller_company='Example', seller_name='Jane Smith', seller_email='jane@example.com')
        state = {'candidates': {'one': {'status': 'verified_contact_ready'}}}
        with patch.object(worker.liquidation, 'collect', return_value=(state, [row], {'status': 'ok', 'exported': 1})) as collect:
            worker.liquidation_run(store, {'token': 't', 'state': {}})
            self.assertEqual(len(store.calls[0]), 1)
            self.assertEqual(store.state['candidates'], state['candidates'])
            replay = worker.liquidation_run(store, {'token': 't2', 'state': copy.deepcopy(store.state)})
            self.assertTrue(replay['already_completed']); self.assertEqual(replay['exported'], 1)
            collect.assert_called_once(); self.assertEqual(store.calls[1], [])

    def test_partial_liquidation_queue_remains_due_and_failed_commit_has_no_receipt(self):
        store = FakeStore(); store.warn_rows = lambda: []
        with patch.object(worker.liquidation, 'collect', return_value=({'candidates': {'one': {}}}, [], {'status': 'partial'})):
            worker.liquidation_run(store, {'token': 't', 'state': {}})
        self.assertNotIn('completed_on', store.state)
        failed = FakeStore(); failed.warn_rows = lambda: []; failed.fail_after = 0
        with patch.object(worker.liquidation, 'collect', return_value=({'candidates': {'one': {}}}, [], {'status': 'ok'})):
            with self.assertRaises(worker.WorkerError):
                worker.liquidation_run(failed, {'token': 't', 'state': {}})
        self.assertEqual(failed.state, {})

    def test_owner_jobs_are_scheduled_and_blocked_sources_not_exposed(self):
        scheduled = {r['path'].rsplit('/', 1)[-1] for r in json.loads((ROOT / 'cloud/vercel.json').read_text())['crons']}
        self.assertEqual(scheduled, worker.collector_jobs() | {'muse'})
        with patch.dict(os.environ, {'CRON_SECRET':'secret'}), patch.object(worker, 'run', return_value={'status':'ok'}) as run:
            self.assertEqual(app.test_client().get('/api/jobs/loch', headers={'Authorization':'Bearer secret'}).status_code, 200)
            run.assert_called_once_with('loch')
            self.assertEqual(app.test_client().get('/api/jobs/wsr', headers={'Authorization':'Bearer secret'}).status_code, 404)

    def test_capped_owner_run_remains_due_until_all_listings_observed(self):
        result = {'source':'tworld','status':'ok','discovered':39,'read':12,'exported':0,'held':{},'errors':[], 'remaining_for_today':27}
        store = FakeStore()
        with patch.object(worker.discovery, 'collect', return_value=result):
            worker.source_run('tworld', store, {'token':'t','state':{}})
        self.assertNotIn('completed_on', store.state)

    def test_original_attachment_bytes_and_sender(self):
        data = b'\xef\xbb\xbfheader\r\n"quoted"\r\n'
        self.assertEqual(worker.attachments(message(('falco-assets-2026-12-03.csv', data)))[0][1], data)
        with self.assertRaises(worker.WorkerError):
            worker.attachments(message(('falco-assets-2026-12-03.csv', data)).replace(worker.MAILBOX.encode(), b'attacker@example.com'))

    def test_duplicate_names_and_paths_rejected(self):
        with self.assertRaises(worker.WorkerError):
            worker.attachments(message(('falco-assets-2026-12-03.csv', b'x'), ('falco-assets-2026-12-03.csv', b'y')))
        with self.assertRaises(worker.WorkerError):
            worker.attachments(message(('../falco-assets-2026-12-03.csv', b'x')))

    def test_receipts_replay_and_failed_checkpoint(self):
        Mail.data = message(('falco-assets-2026-12-03.csv', b'csv'))
        files = [{'filename': 'falco-assets-2026-12-03.csv', 'hash': 'abc'}]
        store = FakeStore()
        with patch.object(worker.muse_import, 'prepare_files', return_value=files):
            worker.mail_run(store, {'token':'t','state':{}}, Mail)
            worker.mail_run(store, {'token':'t','state':copy.deepcopy(store.state)}, Mail)
            self.assertEqual(sum(len(x) for x in store.calls), 1)
            failed = FakeStore(); failed.fail_after = 0
            with self.assertRaises(worker.WorkerError):
                worker.mail_run(failed, {'token':'t','state':{}}, Mail)
            self.assertEqual(failed.state, {})

    def test_validation_precedes_any_import(self):
        Mail.data = message(('falco-assets-2026-12-03.csv', b'invalid'))
        store = FakeStore()
        report = worker.mail_run(store, {'token':'t','state':{}}, Mail)
        self.assertEqual(report['status'], 'partial')
        self.assertEqual(sum(len(x) for x in store.calls), 0)
        self.assertEqual(store.state['messages'], {})

    def test_http_auth_is_fail_closed(self):
        client = app.test_client()
        with patch.dict(os.environ, {'CRON_SECRET': 'secret'}), patch.object(worker, 'run') as run:
            self.assertEqual(client.get('/api/jobs/muse').status_code, 401)
            self.assertEqual(client.get('/api/jobs/muse', headers={'Authorization':'Bearer wrong'}).status_code, 401)
            self.assertEqual(client.get('/api/jobs/unknown', headers={'Authorization':'Bearer secret'}).status_code, 404)
            run.assert_not_called()
        with patch.dict(os.environ, {'CRON_SECRET': ''}):
            self.assertEqual(client.get('/api/health', headers={'Authorization':'Bearer '}).status_code, 401)

    def test_gmail_transport_never_marks_or_moves_mail(self):
        client = MagicMock()
        client.list.return_value = ('OK', [b'(\\HasNoChildren \\Sent) "/" "[Gmail]/Sent Mail"'])
        client.select.return_value = ('OK', [b'1'])
        client.response.return_value = ('UIDVALIDITY', [b'7'])
        client.uid.side_effect = [('OK',[b'9']), ('OK',[b'9 (RFC822.SIZE 20)']), ('OK',[(b'9 (BODY[] {20}', b'original bytes')])]
        with patch.dict(os.environ, {'FALCO_GMAIL_APP_PASSWORD':'app secret'}), patch.object(worker.imaplib, 'IMAP4_SSL', return_value=client):
            with worker.Gmail() as gmail:
                self.assertEqual(gmail.candidates(), ['9'])
                self.assertEqual(gmail.read('9'), b'original bytes')
        client.select.assert_called_once_with('"[Gmail]/Sent Mail"', readonly=True)
        self.assertEqual([c.args[0] for c in client.uid.call_args_list], ['search','fetch','fetch'])
        self.assertEqual(client.uid.call_args_list[-1].args[2], '(BODY.PEEK[])')
        client.store.assert_not_called(); client.expunge.assert_not_called()

    def test_pending_gmail_does_not_start_a_job(self):
        with patch.dict(os.environ, {'CRON_SECRET':'secret','FALCO_GMAIL_APP_PASSWORD':''}), patch.object(worker, 'run') as run:
            response = app.test_client().get('/api/jobs/muse', headers={'Authorization':'Bearer secret'})
            self.assertEqual(response.json['status'], 'awaiting_authorization')
            run.assert_not_called()

    def test_source_history_survives_new_worker(self):
        old = ['https://example.com/a','2026-11-01','2026-12-02','200000','{}']
        store = FakeStore()
        def collect(source, root, today, floor):
            with closing(worker.discovery.database(root / 'history.sqlite3')) as db:
                self.assertEqual(list(db.execute('select * from listing_state'))[0], tuple(old))
            return {'source':'tj','status':'ok','discovered':1,'read':1,'exported':0,'held':{},'errors':[]}
        with patch.object(worker.discovery, 'collect', side_effect=collect):
            worker.source_run('tj', store, {'token':'t','state':{'listings':[old]}})
        self.assertEqual(store.state['listings'][0], tuple(old))
        with patch.object(worker.discovery, 'collect') as collect:
            worker.source_run('tj', store, {'token':'t','state':store.state})
            collect.assert_not_called()

    def test_unavailable_source_returns_failure_and_retains_history(self):
        old = ['https://example.com/a','2026-11-01','2026-12-02','200000','{}']
        result = {'source':'tj','status':'unavailable','discovered':0,'read':0,'exported':0,'held':{},'errors':[{'reason':'HTTP 403'}]}
        store = FakeStore()
        with patch.object(worker.discovery, 'collect', return_value=result):
            report = worker.source_run('tj', store, {'token':'t','state':{'listings':[old]}})
        self.assertEqual(report['status'], 'failed')
        self.assertNotIn('completed_on', store.state)
        self.assertEqual(store.state['listings'][0], tuple(old))


if __name__ == '__main__': unittest.main()
