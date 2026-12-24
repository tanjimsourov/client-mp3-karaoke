import hashlib
import json
import os
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import tempfile
import subprocess
import sys
import ssl
from urllib3.exceptions import SSLError as Urllib3SSLError
import threading
import time
import unittest
from unittest import mock
import requests
from mutagen.id3 import ID3, TIT2, TPE1, TPE2, TXXX
from urllib.parse import unquote
import uuid

from client import BatchSettings, discover, run_batch, request_key, request_retry, download_verified, DOWNLOAD_MAX_ATTEMPTS, mp3_metadata_headers, main, DEFAULT_API, RETIRED_API

def digest(data):
    return hashlib.sha256(data).hexdigest()

class FakeAPI(ThreadingHTTPServer):
    request_queue_size = 128
    daemon_threads = True
    def __init__(self, output, required_uploads=1, overlap=1, download_overlap=1, rolling=False, hold_first_downloads_until=0, processing_workers=8, upload_workers=16):
        super().__init__(('127.0.0.1', 0), FakeHandler)
        self.output = output
        self.required_uploads = required_uploads
        self.overlap = overlap
        self.upload_gate = threading.Event()
        self.jobs = {}
        self.keys = {}
        self.active = 0
        self.peak = 0
        self.upload_count = 0
        self.download_overlap = download_overlap
        self.download_gate = threading.Event()
        self.active_downloads = 0
        self.rolling = rolling
        self.max_active_jobs = 3 * processing_workers
        self.server_active_jobs = 0
        self.peak_active_jobs = 0
        self.rejected_429 = 0
        self.missing_job_get_requests = 0
        self.hold_first_downloads_until = hold_first_downloads_until
        self.download_release = threading.Event()
        if not hold_first_downloads_until:
            self.download_release.set()
        self.uploads_before_first_download = None
        self.peak_downloads = 0
        self.download_requests = 0
        self.upload_download_overlap = False
        self.acks = 0
        self.corrupt = False
        self.interrupt_downloads = 0
        self.range_support = False
        self.range_offsets = []
        self.ranges = []
        self.fail_after_interrupts = False
        self.bad_content_range = False
        self.transient_download_statuses = []
        self.permanent_download_code = None
        self.transient_status_failures = 0
        self.transient_ack_failures = 0
        self.force_job_status = None
        self.skipped_names = set()
        self.finish_expected_count = 10000
        self.finish_requests = []
        self.finish_unavailable = False
        self.finish_rejected = False
        self.reject_ack = False
        self.conversion_workers = processing_workers
        self.upload_workers = upload_workers
        self.accepting_uploads = True
        self.lock = threading.Lock()
        self.thread = threading.Thread(target=self.serve_forever, daemon=True)
    def __enter__(self):
        self.thread.start()
        return self
    def __exit__(self,*args):
        self.shutdown()
        self.thread.join(5)
        self.server_close()

class FakeHandler(BaseHTTPRequestHandler):
    def log_message(self,*args): pass
    def json(self, code, payload):
        data=json.dumps(payload).encode()
        self.send_response(code); self.send_header('Content-Length',str(len(data)))
        self.end_headers(); self.wfile.write(data)
    def do_POST(self):
        s=self.server
        if self.headers.get('Authorization')!='Bearer test':
            return self.json(401,{})
        size=int(self.headers.get('Content-Length',0))
        body=self.rfile.read(size)
        if self.path=='/v1/batches/finish':
            ids=json.loads(body)['job_ids']
            with s.lock:
                s.finish_requests.append(ids)
                if s.finish_rejected:
                    return self.json(409,{'detail':'fixture outstanding work'})
                if s.finish_unavailable:
                    return self.json(503,{'detail':'fixture stop response temporarily unavailable'})
                if len(ids)!=s.finish_expected_count or len(set(ids))!=len(ids):
                    return self.json(409,{'detail':'fixture wrong batch size or duplicate IDs'})
                states=[s.jobs.get(i,{}).get('status') for i in ids]
                if any(x not in {'delivered','skipped'} for x in states):
                    return self.json(409,{'detail':'fixture job still outstanding'})
                return self.json(202,{'status':'stopping','finish_accepted':True,'job_count':len(ids),
                    'delivered':states.count('delivered'),'skipped':states.count('skipped')})
        if self.path=='/v1/jobs/upload':
            self.assert_header('X-Source-Type','mp3')
            self.assert_header('X-Input-SHA256',digest(body))
            key=self.headers['Idempotency-Key']
            with s.lock:
                if s.rolling and key not in s.keys:
                    if s.server_active_jobs >= s.max_active_jobs:
                        s.rejected_429 += 1
                        return self.json(429,{'error':'server active window full'})
                    s.server_active_jobs += 1
                    s.peak_active_jobs = max(s.peak_active_jobs, s.server_active_jobs)
                s.active+=1
                if s.active_downloads:
                    s.upload_download_overlap = True
                s.peak=max(s.peak,s.active)
                if s.peak>=s.overlap:
                    s.upload_gate.set()
            try:
                if not s.upload_gate.wait(8):
                    return self.json(400,{'error':'insufficient concurrent uploads'})
                time.sleep(.02)
                with s.lock:
                    if key not in s.keys:
                        job=str(uuid.uuid4())
                        name=unquote(self.headers['X-Filename'])
                        s.keys[key]=job
                        s.jobs[job]={'input_sha256':digest(body),'filename':name,'data':b'fixture-mp4:'+body,'status':'queued' if s.rolling else 'completed', 'metadata_headers': {k: self.headers.get(k) for k in ('X-Karaoke-Title','X-Karaoke-Artist') if self.headers.get(k) is not None}}
                        s.upload_count+=1
                        if s.upload_count >= s.hold_first_downloads_until:
                            s.download_release.set()
                    job=s.keys[key]
                return self.json(202,{'job_id':job,'status':'queued'})
            finally:
                with s.lock:s.active-=1
        if self.path.endswith('/ack'):
            job=s.jobs.get(self.path.split('/')[-2])
            if not job:return self.json(404,{})
            receipt=json.loads(body)
            if s.reject_ack:
                return self.json(500,{})
            with s.lock:
                if s.transient_ack_failures:
                    s.transient_ack_failures -= 1
                    return self.json(503,{'error':'fixture restart'})
            output=list(s.output.rglob(Path(job['filename']).stem+'_Karaoke.mp4'))
            if not any(p.read_bytes()==job['data'] for p in output):
                return self.json(409,{'error':'output not on client at acknowledgment time'})
            if receipt!={'output_sha256':digest(job['data']),'output_size':len(job['data'])}:
                return self.json(409,{'error':'receipt mismatch'})
            with s.lock:
                if job['status']!='delivered':s.acks+=1
                job['status']='delivered'
            return self.json(200,{'status':'delivered','cleanup_complete':True})
        return self.json(404,{})
    def assert_header(self,name,value):
        if self.headers.get(name)!=value:raise AssertionError((name,self.headers.get(name),value))
    def do_GET(self):
        s=self.server
        if self.path=='/health':
            data={'status':'ok','max_active_jobs':s.max_active_jobs,'conversion_workers':s.conversion_workers,
                  'upload_workers':s.upload_workers,'accepting_uploads':s.accepting_uploads}
            if s.rolling:
                with s.lock:
                    data.update(uploading=0,queued=s.server_active_jobs,processing=0)
            return self.json(200,data)
        if self.headers.get('Authorization')!='Bearer test':
            return self.json(401,{})
        job=s.jobs.get(self.path.split('/')[3])
        if not job:
            with s.lock:s.missing_job_get_requests+=1
            return self.json(404,{})
        if self.path.endswith('/output'):
            with s.lock:
                s.active_downloads += 1
                s.download_requests += 1
                number = s.download_requests
                s.peak_downloads = max(s.peak_downloads, s.active_downloads)
                if s.active:
                    s.upload_download_overlap = True
                if s.peak_downloads >= s.download_overlap:
                    s.download_gate.set()
            try:
                if not s.download_gate.wait(8):
                    return self.json(400,{'error':'insufficient overlapping downloads'})
                if not s.download_release.wait(8):
                    return self.json(400,{'error':'no replacement uploads while downloads pending'})
                with s.lock:
                    if s.uploads_before_first_download is None:
                        s.uploads_before_first_download = s.upload_count
                if s.download_overlap > 1:
                    time.sleep(.8 if number == 1 else .25)
                data=job['data'] if not s.corrupt else b'bad'
                with s.lock:
                    code = s.transient_download_statuses.pop(0) if s.transient_download_statuses else s.permanent_download_code
                    if s.fail_after_interrupts and not s.interrupt_downloads:
                        code = 503
                    interrupt = not code and s.interrupt_downloads > 0
                    if interrupt:
                        s.interrupt_downloads -= 1
                if code:
                    return self.json(code,{'error':'fixture output service response'})
                if s.range_support:
                    start,end=map(int,self.headers['Range'].split('=')[1].split('-'))
                    s.range_offsets.append(start)
                    s.ranges.append((start,end))
                    if start >= len(data):
                        return self.json(416,{'error':'range out of bounds'})
                    if end < start or end >= len(data):
                        return self.json(416,{'error':'invalid end'})
                    self.send_response(206)
                    range_start=start+1 if s.bad_content_range else start
                    self.send_header('Content-Range',f'bytes {range_start}-{end}/{len(data)}')
                    self.send_header('X-Output-SHA256',digest(data))
                    data=data[start:end+1]
                else:
                    self.send_response(200)
                self.send_header('Content-Length',str(len(data)))
                self.end_headers()
                if interrupt:
                    self.wfile.write(data[:max(1,len(data)//2)])
                    self.wfile.flush()
                    self.close_connection=True
                    return
                self.wfile.write(data);return
            finally:
                with s.lock:
                    s.active_downloads -= 1
        with s.lock:
            if s.rolling and job['status']=='queued' and s.upload_count>=s.required_uploads:
                s.server_active_jobs-=1
                job['status']='completed'
            if s.transient_status_failures:
                s.transient_status_failures -= 1
                return self.json(503,{'error':'fixture restarting'})
            status='skipped' if job['filename'] in s.skipped_names else (
                s.force_job_status or (job['status'] if s.upload_count>=s.required_uploads else 'queued'))
        if status=='skipped':
            job['status']='skipped'
            return self.json(200,{'status':status,'input_sha256':job['input_sha256'],
                'source_type':'mp3','language':'auto','reason':'fixture has no usable lyric alignment'})
        return self.json(200,{'status':status,'input_sha256':job['input_sha256'],
            'source_type':'mp3','language':'auto','output_sha256':digest(job['data']),
            'output_size':len(job['data']),'review_required':False})

class TestClient(unittest.TestCase):
    def setup_files(self,root,n=1):
        source=root/'input';out=root/'output';state=root/'state'
        (source/'a').mkdir(parents=True);(source/'b').mkdir()
        for i in range(n):
            (source/('a' if i%2==0 else 'b')/f'song-{i:02}.MP3').write_bytes(f'fixture-{i}'.encode())
        (source/'not-mp3.wav').write_bytes(b'fixture')
        return source,out,state
    def cfg(self,server,source,out,state,limit=10000):
        return BatchSettings(source=source,output=out,state=state,api=f'http://127.0.0.1:{server.server_port}',
              token='test',limit=limit,upload_workers=16,max_inflight=40,poll_seconds=.02,job_timeout=15)
    def test_upload_uses_exact_id3_unicode_metadata_without_modifying_mp3(self):
        with tempfile.TemporaryDirectory() as tmp:
            source,out,state=self.setup_files(Path(tmp))
            path=source/'a'/'song-00.MP3'
            tags=ID3()
            tags.add(TIT2(encoding=3,text=['Sommer æøå']))
            tags.add(TPE1(encoding=3,text=['Tobias', 'Birthe']))
            tags.add(TXXX(encoding=3,desc='TITLE',text=['not preferred']))
            tags.add(TPE2(encoding=3,text=['not preferred']))
            tags.save(path)
            original=path.read_bytes()
            with FakeAPI(out) as server:
                self.assertEqual(run_batch(self.cfg(server,source,out,state)),0)
                headers=next(iter(server.jobs.values()))['metadata_headers']
                self.assertEqual(unquote(headers['X-Karaoke-Title']),'Sommer æøå')
                self.assertEqual(unquote(headers['X-Karaoke-Artist']),'Tobias; Birthe')
                self.assertNotIn('æ',headers['X-Karaoke-Title'])
                self.assertEqual(path.read_bytes(),original)

    def test_metadata_fallback_exact_custom_id3v1_and_no_tags(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            path=root/'untagged.mp3'; path.write_bytes(b'fixture')
            self.assertEqual(mp3_metadata_headers(path),{})
            tags=ID3()
            tags.add(TXXX(encoding=3,desc='TITLE',text=['Actual Title']))
            tags.add(TXXX(encoding=3,desc='ARTIST',text=['Actual Artist']))
            tags.add(TPE2(encoding=3,text=['Album Artist']))
            tags.save(path)
            headers=mp3_metadata_headers(path)
            self.assertEqual(unquote(headers['X-Karaoke-Title']),'Actual Title')
            self.assertEqual(unquote(headers['X-Karaoke-Artist']),'Actual Artist')
            path2=root/'album.mp3';path2.write_bytes(b'fixture')
            tags=ID3();tags.add(TPE2(encoding=3,text=['Album Artist']));tags.save(path2)
            self.assertEqual(mp3_metadata_headers(path2),{'X-Karaoke-Artist':'Album%20Artist'})
            path3=root/'v1.mp3'
            tag=(b'TAG'+b'V1 Title'.ljust(30,bytes([0]))+b'V1 Artist'.ljust(30,bytes([0]))
                 +b'Album'.ljust(30,bytes([0]))+b'1999'+b'Comment'.ljust(30,bytes([0]))+bytes([255]))
            path3.write_bytes(b'fixture'+tag)
            self.assertEqual(mp3_metadata_headers(path3),{'X-Karaoke-Title':'V1%20Title','X-Karaoke-Artist':'V1%20Artist'})
            source,out,state=self.setup_files(root/'no-tags')
            with FakeAPI(out) as server:
                self.assertEqual(run_batch(self.cfg(server,source,out,state)),0)
                self.assertEqual(next(iter(server.jobs.values()))['metadata_headers'],{})

    def test_cli_remaps_only_retired_endpoint_and_preserves_current_and_custom_urls(self):
        cases=((RETIRED_API,DEFAULT_API), (RETIRED_API+'/',DEFAULT_API),
               (DEFAULT_API,DEFAULT_API), ('https://custom.invalid:12345','https://custom.invalid:12345'))
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp); token=root/'token.txt'; token.write_text('test')
            ca=root/'ca.pem'; ca.write_text('fixture')
            common=['--token-file',str(token),'--ca-bundle',str(ca)]
            for old,new in cases:
                with self.subTest(api=old), mock.patch.dict(os.environ,{'API_URL':old,'KARAOKE_BATCH_TOKEN':''}), mock.patch('client.run_batch',return_value=0) as run:
                    self.assertEqual(main(common),0)
                    self.assertEqual(run.call_args.args[0].api,new)
                    self.assertEqual(run.call_args.args[0].ca_bundle,ca)
            with mock.patch.dict(os.environ,{'API_URL':RETIRED_API,'KARAOKE_BATCH_TOKEN':''}), mock.patch('client.run_batch',return_value=0) as run:
                self.assertEqual(main(common+['--api','http://localhost:8000']),0)
                self.assertEqual(run.call_args.args[0].api,'http://localhost:8000')
            with mock.patch.dict(os.environ,{'KARAOKE_BATCH_TOKEN':''},clear=True), mock.patch('client.run_batch',return_value=0) as run:
                self.assertEqual(main(common),0)
                self.assertEqual(run.call_args.args[0].api,DEFAULT_API)

    def test_discovery_only_mp3_and_limit(self):
        with tempfile.TemporaryDirectory() as tmp:
            source,out,state=self.setup_files(Path(tmp),5)
            paths=discover(source,limit=3)
            self.assertEqual([p.relative_to(source).as_posix() for p in paths],
                ['a/song-00.MP3','a/song-02.MP3','a/song-04.MP3'])
    def test_uploads_are_independent_of_polling_and_ack(self):
        with tempfile.TemporaryDirectory() as tmp:
            source,out,state=self.setup_files(Path(tmp),24)
            with FakeAPI(out,required_uploads=20,overlap=16) as server:
                self.assertEqual(run_batch(self.cfg(server,source,out,state)),0)
                self.assertEqual(server.peak,16)
                self.assertEqual(server.upload_count,24)
                self.assertEqual(server.acks,24)
                self.assertEqual(len(list(out.rglob('*.mp4'))),24)
                # Verified rerun does not submit or re-ack.
                self.assertEqual(run_batch(self.cfg(server,source,out,state)),0)
                self.assertEqual(server.upload_count,24)
                self.assertEqual(server.acks,24)
    def test_interrupted_stream_retries_in_same_run_and_acks_once(self):
        with tempfile.TemporaryDirectory() as tmp:
            source,out,state=self.setup_files(Path(tmp))
            with FakeAPI(out) as server:
                server.interrupt_downloads=1
                self.assertEqual(run_batch(self.cfg(server,source,out,state)),0)
                self.assertEqual(server.download_requests,2)
                self.assertEqual(server.upload_count,1)
                self.assertEqual(server.acks,1)
                self.assertEqual((out/'a'/'song-00_Karaoke.mp4').read_bytes(),b'fixture-mp4:fixture-0')
                self.assertEqual(list(out.rglob('*.part')),[])

    def test_range_partial_across_client_restart_and_malformed_range_no_ack(self):
        with tempfile.TemporaryDirectory() as tmp:
            source,out,state=self.setup_files(Path(tmp))
            payload=b'fixture-' * 65536
            (source/'a'/'song-00.MP3').write_bytes(payload)
            with FakeAPI(out) as server:
                server.range_support=True
                server.interrupt_downloads=2
                server.fail_after_interrupts=True
                cfg=self.cfg(server,source,out,state)
                with mock.patch('client.DOWNLOAD_MAX_ATTEMPTS',2), mock.patch('client.DOWNLOAD_RETRY_INITIAL_SECONDS',.01):
                    self.assertEqual(run_batch(cfg),1)
                self.assertEqual(server.acks,0)
                self.assertEqual(server.range_offsets[0],0)
                self.assertGreater(server.range_offsets[1],0)
                part=next(out.rglob('*.part'))
                retained=part.read_bytes()
                self.assertGreater(len(retained),server.range_offsets[1])
                self.assertEqual(retained,(b'fixture-mp4:'+payload)[:len(retained)])
                server.fail_after_interrupts=False
                server.bad_content_range=True
                self.assertEqual(run_batch(cfg),1)
                self.assertEqual(server.acks,0)
                self.assertEqual(part.read_bytes(),retained)
                self.assertEqual(server.range_offsets[-1],len(retained))
                server.bad_content_range=False
                self.assertEqual(run_batch(cfg),0)
                self.assertEqual(server.range_offsets[-1],len(retained))
                self.assertEqual(server.upload_count,1)
                self.assertEqual(server.acks,1)
                self.assertEqual((out/'a'/'song-00_Karaoke.mp4').read_bytes(),b'fixture-mp4:'+payload)
                self.assertEqual(list(out.rglob('*.part')),[])

    def test_bounded_ranges_succeed_after_more_than_eight_progressive_interruptions(self):
        with tempfile.TemporaryDirectory() as tmp:
            source,out,state=self.setup_files(Path(tmp))
            payload=b'fixture-' * (512 * 1024)
            (source/'a'/'song-00.MP3').write_bytes(payload)
            with FakeAPI(out) as server:
                server.range_support=True
                server.interrupt_downloads=12
                with mock.patch('client.DOWNLOAD_RETRY_INITIAL_SECONDS',.001):
                    self.assertEqual(run_batch(self.cfg(server,source,out,state)),0)
                self.assertEqual(server.interrupt_downloads,0)
                self.assertGreater(server.download_requests,12)
                self.assertTrue(all(b>a for a,b in zip(server.range_offsets,server.range_offsets[1:])))
                self.assertEqual(server.ranges[0],(0,512*1024-1))
                self.assertTrue(all(end-start+1<=256*1024 for start,end in server.ranges[1:]))
                self.assertEqual(server.acks,1)
                self.assertEqual(server.upload_count,1)
                self.assertEqual((out/'a'/'song-00_Karaoke.mp4').read_bytes(),b'fixture-mp4:'+payload)
                self.assertEqual(list(out.rglob('*.part')),[])

    def test_temporary_http_status_and_interrupted_download_recover_without_reupload(self):
        with tempfile.TemporaryDirectory() as tmp:
            source,out,state=self.setup_files(Path(tmp))
            with FakeAPI(out) as server:
                server.transient_status_failures=1
                server.transient_download_statuses=[503,502]
                server.interrupt_downloads=1
                server.transient_ack_failures=1
                with mock.patch('client.DOWNLOAD_RETRY_INITIAL_SECONDS',0.01):
                    self.assertEqual(run_batch(self.cfg(server,source,out,state)),0)
                self.assertEqual(server.download_requests,4)
                self.assertEqual(server.upload_count,1)
                self.assertEqual(server.acks,1)
                self.assertEqual(list(out.rglob('*.part')),[])

    def test_bounded_connection_abort_preserves_pending_receipt(self):
        with tempfile.TemporaryDirectory() as tmp:
            source,out,state=self.setup_files(Path(tmp))
            with FakeAPI(out) as server:
                server.interrupt_downloads=20
                with mock.patch('client.DOWNLOAD_RETRY_INITIAL_SECONDS',0.01):
                    self.assertEqual(run_batch(self.cfg(server,source,out,state)),1)
                self.assertEqual(server.download_requests,DOWNLOAD_MAX_ATTEMPTS)
                self.assertEqual(server.upload_count,1)
                self.assertEqual(server.acks,0)
                self.assertEqual(list(out.rglob('*.mp4')),[])
                self.assertEqual(list(out.rglob('*.part')),[])
                path=next((state/'receipts').glob('*.json'))
                receipt=json.loads(path.read_text())
                self.assertEqual(receipt['status'],'downloading')
                self.assertEqual(receipt['output_sha256'],digest(b'fixture-mp4:fixture-0'))
                server.interrupt_downloads=0
                self.assertEqual(run_batch(self.cfg(server,source,out,state)),0)
                self.assertEqual(server.upload_count,1);self.assertEqual(server.acks,1)

    def test_permanent_download_error_and_needs_review_are_not_retried(self):
        with tempfile.TemporaryDirectory() as tmp:
            source,out,state=self.setup_files(Path(tmp))
            with FakeAPI(out) as server:
                server.permanent_download_code=403
                self.assertEqual(run_batch(self.cfg(server,source,out,state)),1)
                self.assertEqual(server.download_requests,1)
                self.assertEqual(server.acks,0)
        with tempfile.TemporaryDirectory() as tmp:
            source,out,state=self.setup_files(Path(tmp))
            with FakeAPI(out) as server:
                server.force_job_status='needs_review'
                self.assertEqual(run_batch(self.cfg(server,source,out,state)),1)
                self.assertEqual(server.download_requests,0)
                self.assertEqual(server.upload_count,1)
                self.assertEqual(server.acks,0)
                self.assertEqual(json.loads(next((state/'receipts').glob('*.json')).read_text())['status'],'needs_review')

    def tls_eof(self):
        return requests.exceptions.SSLError(Urllib3SSLError(ssl.SSLEOFError(
            8,'[SSL: UNEXPECTED_EOF_WHILE_READING] EOF occurred in violation of protocol (_ssl.c:1016)')))

    def test_tls_eof_and_reset_retried_for_idempotent_status_upload_ack(self):
        calls=[]
        response=requests.Response();response.status_code=200
        def call():
            calls.append(True)
            if len(calls)==1:
                raise self.tls_eof()
            if len(calls)==2:
                raise requests.exceptions.SSLError(ConnectionResetError(10054,'connection reset by peer'))
            return response
        with mock.patch('client.delay_until') as backoff:
            self.assertIs(request_retry(call,time.monotonic()+3),response)
        self.assertEqual(len(calls),3)
        self.assertEqual(backoff.call_count,2)

    def test_tls_eof_download_headers_and_body_retry_to_verified_video(self):
        class Stream:
            status_code=200
            headers={}
            def __init__(self,data,error=None):
                self.data=data
                self.error=error
            def __enter__(self):return self
            def __exit__(self,*args):pass
            def raise_for_status(self):pass
            def iter_content(self,*args):
                if self.error:
                    yield self.data[:5]
                    raise self.error
                yield self.data
        with tempfile.TemporaryDirectory() as tmp:
            target=Path(tmp)/'fixture.mp4'
            data=b'fixture-video-bytes-verified'
            sess=mock.Mock()
            sess.get.side_effect=[self.tls_eof(),Stream(data,self.tls_eof()),Stream(data)]
            with mock.patch('client.DOWNLOAD_RETRY_INITIAL_SECONDS',0.01):
                download_verified(sess,'https://fixture.invalid/output',target,digest(data),len(data),time.monotonic()+5)
            self.assertEqual(sess.get.call_count,3)
            self.assertEqual(target.read_bytes(),data)
            self.assertEqual(list(Path(tmp).glob('*.part')),[])

    def test_certificate_and_hostname_mismatch_not_retried_in_status_or_download(self):
        errors=[
            requests.exceptions.SSLError(Urllib3SSLError(ssl.SSLCertVerificationError(
                1,'[SSL: CERTIFICATE_VERIFY_FAILED] certificate verify failed: self-signed certificate'))),
            requests.exceptions.SSLError('hostname mismatch; certificate not valid for current host'),
            requests.exceptions.SSLError('TLSV1_ALERT_PROTOCOL_VERSION'),
        ]
        for error in errors:
            with self.subTest(error=type(error)):
                call=mock.Mock(side_effect=error)
                with self.assertRaises(requests.exceptions.SSLError):
                    request_retry(call,time.monotonic()+1)
                self.assertEqual(call.call_count,1)
                with tempfile.TemporaryDirectory() as tmp:
                    sess=mock.Mock()
                    sess.get.side_effect=error
                    target=Path(tmp)/'fixture.mp4'
                    with self.assertRaises(requests.exceptions.SSLError):
                        download_verified(sess,'https://fixture.invalid/output',target,digest(b'fixture'),7,time.monotonic()+1)
                    self.assertEqual(sess.get.call_count,1)
                    self.assertFalse(target.exists())

    def test_tls_error_is_permanent_not_retried(self):
        calls=[]
        def fail():
            calls.append(True)
            raise requests.exceptions.SSLError('fixture certificate validation failed')
        with self.assertRaises(requests.exceptions.SSLError):
            request_retry(fail,time.monotonic()+0.05)
        self.assertEqual(len(calls),1)

    def test_skipped_song_is_nonfatal_persisted_and_not_reuploaded(self):
        with tempfile.TemporaryDirectory() as tmp:
            source,out,state=self.setup_files(Path(tmp),2)
            with FakeAPI(out) as server:
                server.skipped_names.add('song-00.MP3')
                c=self.cfg(server,source,out,state)
                self.assertEqual(run_batch(c),0)
                self.assertEqual(server.upload_count,2)
                self.assertEqual(server.download_requests,1)
                self.assertEqual(server.acks,1)
                self.assertFalse((out/'a'/'song-00_Karaoke.mp4').exists())
                self.assertTrue((out/'b'/'song-01_Karaoke.mp4').is_file())
                receipts=[json.loads(p.read_text()) for p in (state/'receipts').glob('*.json')]
                skipped=next(r for r in receipts if r['identity']['relative_source']=='a/song-00.MP3')
                self.assertEqual(skipped['status'],'skipped')
                self.assertEqual(skipped['skip_reason'],'fixture has no usable lyric alignment')
                summary=json.loads((state/'last-summary.json').read_text())
                self.assertEqual(summary['skipped'],1)
                self.assertEqual(summary['completed_locally'],1)
                self.assertEqual(summary['failed'],0)
                self.assertEqual(run_batch(c),0)
                self.assertEqual(server.upload_count,2)
                self.assertEqual(server.acks,1)
                self.assertEqual(json.loads((state/'last-summary.json').read_text())['skipped'],1)

    def test_finish_only_after_exact_batch_all_verified_and_explicit_skip(self):
        with tempfile.TemporaryDirectory() as tmp:
            source,out,state=self.setup_files(Path(tmp),3)
            with FakeAPI(out) as server, mock.patch('client.FINAL_BATCH_SIZE',3):
                server.finish_expected_count=3
                server.skipped_names.add('song-00.MP3')
                c=self.cfg(server,source,out,state)
                self.assertEqual(run_batch(c),0)
                self.assertEqual(server.acks,2)
                self.assertEqual(len(server.finish_requests),1)
                self.assertEqual(len(set(server.finish_requests[0])),3)
                journal=json.loads((state/'batch-finish.json').read_text())
                self.assertEqual(journal['status'],'accepted')
                self.assertEqual(journal['job_ids'],server.finish_requests[0])
                summary=json.loads((state/'last-summary.json').read_text())
                self.assertEqual(summary['batch_finish']['status'],'accepted')
                server.accepting_uploads=False  # already stopped/preparing: don't contact health or upload
                self.assertEqual(run_batch(c),0)
                self.assertEqual(server.upload_count,3)
                self.assertEqual(server.acks,2)
                self.assertEqual(len(server.finish_requests),1)

    def test_finish_short_batch_or_failed_video_never_requests_stop(self):
        with tempfile.TemporaryDirectory() as tmp:
            source,out,state=self.setup_files(Path(tmp),2)
            with FakeAPI(out) as server, mock.patch('client.FINAL_BATCH_SIZE',3):
                self.assertEqual(run_batch(self.cfg(server,source,out,state)),0)
                self.assertEqual(server.finish_requests,[])
        with tempfile.TemporaryDirectory() as tmp:
            source,out,state=self.setup_files(Path(tmp),2)
            with FakeAPI(out) as server, mock.patch('client.FINAL_BATCH_SIZE',2):
                server.corrupt=True
                self.assertEqual(run_batch(self.cfg(server,source,out,state)),1)
                self.assertEqual(server.finish_requests,[])
                self.assertEqual(server.acks,0)

    def test_finish_duplicate_receipt_ids_never_requests_stop(self):
        with tempfile.TemporaryDirectory() as tmp:
            source,out,state=self.setup_files(Path(tmp),2)
            with FakeAPI(out) as server:
                c=self.cfg(server,source,out,state)
                self.assertEqual(run_batch(c),0)
                paths=list((state/'receipts').glob('*.json'))
                first=json.loads(paths[0].read_text())
                second=json.loads(paths[1].read_text())
                second['job_id']=first['job_id']
                paths[1].write_text(json.dumps(second),encoding='utf-8')
                with mock.patch('client.FINAL_BATCH_SIZE',2):
                    self.assertEqual(run_batch(c),2)
                self.assertEqual(server.finish_requests,[])
                self.assertEqual(server.upload_count,2)

    def test_finish_pending_retries_exact_ids_without_upload_or_health(self):
        with tempfile.TemporaryDirectory() as tmp:
            source,out,state=self.setup_files(Path(tmp),2)
            with FakeAPI(out) as server, mock.patch('client.FINAL_BATCH_SIZE',2), mock.patch('client.FINISH_TIMEOUT_SECONDS',0.15):
                server.finish_expected_count=2
                server.finish_unavailable=True
                c=self.cfg(server,source,out,state)
                self.assertEqual(run_batch(c),2)
                journal=json.loads((state/'batch-finish.json').read_text())
                self.assertEqual(journal['status'],'pending')
                ids=journal['job_ids']
                self.assertEqual(server.acks,2)
                self.assertEqual(json.loads((state/'last-summary.json').read_text())['failed'],0)
                server.finish_unavailable=False
                server.accepting_uploads=False
                self.assertEqual(run_batch(c),0)
                self.assertTrue(all(x==ids for x in server.finish_requests))
                self.assertEqual(server.upload_count,2)
                self.assertEqual(server.acks,2)
                self.assertEqual(json.loads((state/'batch-finish.json').read_text())['status'],'accepted')

    def test_finish_skip_without_reason_or_prior_unconfirmed_cleanup_is_blocked(self):
        with tempfile.TemporaryDirectory() as tmp:
            source,out,state=self.setup_files(Path(tmp))
            with FakeAPI(out) as server:
                c=self.cfg(server,source,out,state)
                server.skipped_names.add('song-00.MP3')
                self.assertEqual(run_batch(c),0)
                path=next((state/'receipts').glob('*.json'))
                receipt=json.loads(path.read_text())
                receipt['skip_reason']=''
                path.write_text(json.dumps(receipt),encoding='utf-8')
                with mock.patch('client.FINAL_BATCH_SIZE',1):
                    self.assertEqual(run_batch(c),2)
                self.assertEqual(server.finish_requests,[])
        with tempfile.TemporaryDirectory() as tmp:
            source,out,state=self.setup_files(Path(tmp))
            with FakeAPI(out) as server, mock.patch('client.FINAL_BATCH_SIZE',1):
                c=self.cfg(server,source,out,state)
                self.seed_receipt(source,discover(source)[0],state,'https://old.invalid:40516',False,
                    out/'a'/'song-00_Karaoke.mp4')
                self.assertEqual(run_batch(c),2)
                self.assertEqual(server.finish_requests,[])
                self.assertEqual(server.upload_count,0)

    def test_finish_rejection_keeps_files_and_retries_only_on_rerun(self):
        with tempfile.TemporaryDirectory() as tmp:
            source,out,state=self.setup_files(Path(tmp))
            with FakeAPI(out) as server, mock.patch('client.FINAL_BATCH_SIZE',1):
                server.finish_expected_count=1
                server.finish_rejected=True
                c=self.cfg(server,source,out,state)
                self.assertEqual(run_batch(c),2)
                self.assertEqual(len(server.finish_requests),1)
                self.assertEqual(json.loads((state/'batch-finish.json').read_text())['status'],'rejected')
                self.assertTrue((out/'a'/'song-00_Karaoke.mp4').is_file())
                server.finish_rejected=False
                self.assertEqual(run_batch(c),0)
                self.assertEqual(server.upload_count,1)
                self.assertEqual(server.acks,1)

    def test_finish_tampered_local_file_after_accepted_receipt_does_not_resubmit(self):
        with tempfile.TemporaryDirectory() as tmp:
            source,out,state=self.setup_files(Path(tmp))
            with FakeAPI(out) as server, mock.patch('client.FINAL_BATCH_SIZE',1):
                server.finish_expected_count=1
                c=self.cfg(server,source,out,state)
                self.assertEqual(run_batch(c),0)
                (out/'a'/'song-00_Karaoke.mp4').write_bytes(b'tampered')
                server.accepting_uploads=False
                self.assertEqual(run_batch(c),2)
                self.assertEqual(len(server.finish_requests),1)
                self.assertEqual(server.upload_count,1)

    def test_corrupt_download_never_acknowledges_and_recovers(self):
        with tempfile.TemporaryDirectory() as tmp:
            source,out,state=self.setup_files(Path(tmp))
            with FakeAPI(out) as server:
                c=self.cfg(server,source,out,state)
                server.corrupt=True
                self.assertEqual(run_batch(c),1)
                self.assertEqual(server.acks,0);self.assertEqual(list(out.rglob('*.mp4')),[])
                server.corrupt=False
                self.assertEqual(run_batch(c),0)
                self.assertEqual(server.acks,1);self.assertEqual(server.upload_count,1)
    def test_saved_output_resumes_lost_ack_without_new_upload(self):
        with tempfile.TemporaryDirectory() as tmp:
            source,out,state=self.setup_files(Path(tmp))
            with FakeAPI(out) as server:
                c=self.cfg(server,source,out,state)
                server.reject_ack=True
                self.assertEqual(run_batch(c),1)
                self.assertEqual(len(list(out.rglob('*.mp4'))),1);self.assertEqual(server.acks,0)
                server.reject_ack=False
                self.assertEqual(run_batch(c),0)
                self.assertEqual(server.acks,1);self.assertEqual(server.upload_count,1)
    def test_unknown_existing_output_is_never_overwritten(self):
        with tempfile.TemporaryDirectory() as tmp:
            source,out,state=self.setup_files(Path(tmp))
            target=out/'a'/'song-00_Karaoke.mp4';target.parent.mkdir(parents=True);target.write_bytes(b'original')
            with FakeAPI(out) as server:
                self.assertEqual(run_batch(self.cfg(server,source,out,state)),1)
                self.assertEqual(target.read_bytes(),b'original')
                self.assertEqual(server.upload_count,0)

    def test_exactly_16_overlapping_downloads_and_uploads_continue(self):
        with tempfile.TemporaryDirectory() as tmp:
            source,out,state=self.setup_files(Path(tmp),64)
            with FakeAPI(out,required_uploads=20,overlap=16,download_overlap=16) as server:
                self.assertEqual(run_batch(self.cfg(server,source,out,state)),0)
                self.assertEqual(server.peak,16)
                self.assertEqual(server.peak_downloads,16)
                self.assertTrue(server.upload_download_overlap)
                self.assertEqual(server.download_requests,64)
                self.assertEqual(server.acks,64)

    def test_rolling_24_active_refills_before_any_download_or_ack(self):
        with tempfile.TemporaryDirectory() as tmp:
            source,out,state=self.setup_files(Path(tmp),64)
            with FakeAPI(out,required_uploads=24,overlap=16,download_overlap=16,
                         rolling=True,hold_first_downloads_until=40) as server:
                self.assertEqual(run_batch(self.cfg(server,source,out,state)),0)
                self.assertEqual(server.peak_active_jobs,24)
                self.assertEqual(server.rejected_429,0)
                self.assertGreaterEqual(server.uploads_before_first_download,40)
                self.assertEqual(server.peak,16)
                self.assertEqual(server.peak_downloads,16)
                self.assertEqual(server.acks,64)

    def test_16_processing_32_upload_download_derives_48_and_80(self):
        with tempfile.TemporaryDirectory() as tmp:
            source,out,state=self.setup_files(Path(tmp),96)
            with FakeAPI(out,required_uploads=48,overlap=32,download_overlap=32,
                         rolling=True,hold_first_downloads_until=80,
                         processing_workers=16,upload_workers=32) as server:
                c=BatchSettings(source=source,output=out,state=state,
                    api=f'http://127.0.0.1:{server.server_port}',token='test',
                    processing_workers=16,upload_workers=32,download_workers=32,
                    poll_seconds=.02,job_timeout=30)
                self.assertEqual(c.active_capacity,48)
                self.assertEqual(c.tracked_limit,80)
                self.assertEqual(run_batch(c),0)
                self.assertEqual(server.peak_active_jobs,48)
                self.assertEqual(server.rejected_429,0)
                self.assertGreaterEqual(server.uploads_before_first_download,80)
                self.assertEqual(server.peak,32)
                self.assertEqual(server.peak_downloads,32)
                self.assertTrue(server.upload_download_overlap)
                self.assertEqual(server.acks,96)

    def test_16_processing_32_upload_16_download_keeps_48_active(self):
        with tempfile.TemporaryDirectory() as tmp:
            source,out,state=self.setup_files(Path(tmp),96)
            with FakeAPI(out,required_uploads=48,overlap=32,download_overlap=16,
                         rolling=True,hold_first_downloads_until=64,
                         processing_workers=16,upload_workers=32) as server:
                c=BatchSettings(source=source,output=out,state=state,
                    api=f'http://127.0.0.1:{server.server_port}',token='test',
                    processing_workers=16,upload_workers=32,download_workers=16,
                    poll_seconds=.02,job_timeout=30)
                self.assertEqual(c.active_capacity,48)
                self.assertEqual(run_batch(c),0)
                self.assertEqual(server.peak_active_jobs,48)
                self.assertEqual(server.rejected_429,0)
                self.assertEqual(server.peak,32)
                self.assertEqual(server.peak_downloads,16)
                self.assertEqual(server.acks,96)

    def test_16_processing_cli_only_worker_env_changes_derive_80(self):
        with tempfile.TemporaryDirectory() as tmp:
            base=Path(tmp);source,out,state=self.setup_files(base)
            token=base/'token.txt';token.write_text('test')
            with FakeAPI(out,processing_workers=16,upload_workers=32) as server:
                env=os.environ.copy()
                env.update(KARAOKE_PROCESSING_WORKERS='16',KARAOKE_UPLOAD_WORKERS='32',
                           KARAOKE_DOWNLOAD_WORKERS='16',KARAOKE_MAX_INFLIGHT='auto')
                command=[sys.executable,'-B',str(Path(__file__).with_name('client.py')),
                    '--source',str(source),'--output',str(out),'--state',str(state),
                    '--api',f'http://127.0.0.1:{server.server_port}','--token-file',str(token),
                    '--poll-seconds','.02','--job-timeout','15']
                result=subprocess.run(command,env=env,capture_output=True,text=True,timeout=30)
                self.assertEqual(result.returncode,0,result.stdout+result.stderr)
                self.assertIn('32 upload slots; 16 download slots; 80 total tracked; rolling 48 active',result.stdout)
                self.assertEqual(server.acks,1)

    def test_grandfathered_48_active_receipts_drain_without_reupload(self):
        with tempfile.TemporaryDirectory() as tmp:
            source,out,state=self.setup_files(Path(tmp),52)
            with FakeAPI(out,required_uploads=1,rolling=True) as server:
                c=self.cfg(server,source,out,state)
                receipts=state/'receipts';receipts.mkdir(parents=True)
                for path in discover(source,limit=48):
                    rel=path.relative_to(source).as_posix()
                    data=path.read_bytes()
                    job_id=str(uuid.uuid4())
                    server.jobs[job_id]={'input_sha256':digest(data),'filename':path.name,
                                         'data':b'fixture-mp4:'+data,'status':'queued'}
                    identity={'relative_source':rel,'input_sha256':digest(data),'size':len(data),
                              'api':c.api,'source_type':'mp3','language':'auto'}
                    key=hashlib.sha256(rel.casefold().encode()).hexdigest()
                    (receipts/(key+'.json')).write_text(json.dumps({'identity':identity,'attempt':0,
                        'status':'submitted','job_id':job_id}),encoding='utf-8')
                server.upload_count=48
                server.server_active_jobs=48
                server.peak_active_jobs=48
                self.assertEqual(run_batch(c),0)
                self.assertEqual(server.upload_count,52)  # 48 old jobs never re-uploaded
                self.assertEqual(server.rejected_429,0)
                self.assertEqual(server.server_active_jobs,0)
                self.assertEqual(server.acks,52)

    def seed_receipt(self, root, source_path, state_dir, api, cleanup=False, output=None, job_id=None):
        rel=source_path.relative_to(root).as_posix()
        input_data=source_path.read_bytes()
        receipt={'identity':{'relative_source':rel,'input_sha256':digest(input_data),
                   'size':len(input_data),'api':api,'source_type':'mp3','language':'auto'},
                 'attempt':0,'status':'submitted','job_id':job_id or str(uuid.uuid4())}
        receipt['request_key']=request_key(receipt)
        if output is not None:
            output.parent.mkdir(parents=True,exist_ok=True)
            data=b'fixture-mp4:'+input_data
            output.write_bytes(data)
            receipt.update(status='saved',output_sha256=digest(data),output_size=len(data),cleanup_complete=cleanup)
        path=state_dir/'receipts'/(hashlib.sha256(rel.casefold().encode()).hexdigest()+'.json')
        path.parent.mkdir(parents=True,exist_ok=True)
        path.write_text(json.dumps(receipt),encoding='utf-8')
        return path,receipt

    def test_migration_verified_local_outputs_keep_original_ack_receipts(self):
        with tempfile.TemporaryDirectory() as tmp:
            source,out,state=self.setup_files(Path(tmp),2)
            with FakeAPI(out) as server:
                cfg=self.cfg(server,source,out,state)
                first,second=discover(source)
                p1,r1=self.seed_receipt(source,first,state,'https://old.invalid:40516',True,
                   out/'a'/'song-00_Karaoke.mp4')
                p2,r2=self.seed_receipt(source,second,state,'https://old.invalid:40516',False,
                   out/'b'/'song-01_Karaoke.mp4')
                self.assertEqual(run_batch(cfg),0)
                self.assertEqual(server.upload_count,0)
                self.assertEqual(server.acks,0)
                self.assertEqual(server.missing_job_get_requests,0)
                self.assertEqual(json.loads(p1.read_text()),r1)
                self.assertEqual(json.loads(p2.read_text()),r2)
                summary=json.loads((state/'last-summary.json').read_text())
                self.assertEqual(summary['delivered_and_cleaned'],1)
                self.assertEqual(summary['verified_local_cleanup_unconfirmed'],1)
                self.assertEqual(summary['completed_locally'],2)

    def test_migration_pending_old_job_archives_receipt_and_reuploads_new_endpoint(self):
        with tempfile.TemporaryDirectory() as tmp:
            source,out,state=self.setup_files(Path(tmp))
            with FakeAPI(out) as server:
                cfg=self.cfg(server,source,out,state)
                path,old=self.seed_receipt(source,discover(source)[0],state,'https://old.invalid:40516')
                self.assertEqual(run_batch(cfg),0)
                self.assertEqual(server.upload_count,1)
                self.assertEqual(server.missing_job_get_requests,0)
                current=json.loads(path.read_text())
                self.assertEqual(current['identity']['api'],cfg.api)
                self.assertNotEqual(current['job_id'],old['job_id'])
                self.assertNotEqual(current['request_key'],old['request_key'])
                self.assertTrue(current['cleanup_complete'])
                archive=list((path.parent/'history'/path.stem).glob('*.json'))
                self.assertEqual(len(archive),1)
                self.assertEqual(json.loads(archive[0].read_text())['receipt'],old)

    def test_same_endpoint_missing_job_archives_receipt_and_idempotently_resubmits(self):
        with tempfile.TemporaryDirectory() as tmp:
            source,out,state=self.setup_files(Path(tmp))
            with FakeAPI(out) as server:
                cfg=self.cfg(server,source,out,state)
                path,old=self.seed_receipt(source,discover(source)[0],state,cfg.api)
                self.assertEqual(run_batch(cfg),0)
                self.assertEqual(server.missing_job_get_requests,1)
                self.assertEqual(server.upload_count,1)
                current=json.loads(path.read_text())
                self.assertNotEqual(current['job_id'],old['job_id'])
                self.assertEqual(current['request_key'],old['request_key'])
                archive=list((path.parent/'history'/path.stem).glob('*.json'))
                self.assertEqual(len(archive),1)
                self.assertEqual(json.loads(archive[0].read_text())['receipt'],old)

    def test_same_endpoint_local_verified_missing_ack_id_never_reuploads(self):
        with tempfile.TemporaryDirectory() as tmp:
            source,out,state=self.setup_files(Path(tmp))
            with FakeAPI(out) as server:
                cfg=self.cfg(server,source,out,state)
                path,old=self.seed_receipt(source,discover(source)[0],state,cfg.api,False,
                    out/'a'/'song-00_Karaoke.mp4')
                self.assertEqual(run_batch(cfg),0)
                self.assertEqual(server.upload_count,0)
                self.assertEqual(server.acks,0)
                self.assertEqual(json.loads(path.read_text()),old)
                summary=json.loads((state/'last-summary.json').read_text())
                self.assertEqual(summary['verified_local_cleanup_unconfirmed'],1)

    def test_health_requires_exact_24_active_jobs(self):
        with tempfile.TemporaryDirectory() as tmp:
            source,out,state=self.setup_files(Path(tmp))
            with FakeAPI(out) as server:
                server.max_active_jobs=48
                with self.assertRaisesRegex(RuntimeError,'24 active'):
                    run_batch(self.cfg(server,source,out,state))
                self.assertEqual(server.upload_count,0)

    def test_health_preparation_hold_blocks_uploads(self):
        with tempfile.TemporaryDirectory() as tmp:
            source,out,state=self.setup_files(Path(tmp))
            with FakeAPI(out) as server:
                server.accepting_uploads=False
                with self.assertRaisesRegex(RuntimeError,'not accepting uploads'):
                    run_batch(self.cfg(server,source,out,state))
                self.assertEqual(server.upload_count,0)

    def test_health_wrong_worker_count_blocks_uploads(self):
        with tempfile.TemporaryDirectory() as tmp:
            source,out,state=self.setup_files(Path(tmp))
            with FakeAPI(out) as server:
                server.conversion_workers=4
                with self.assertRaisesRegex(RuntimeError,'8 conversion workers'):
                    run_batch(self.cfg(server,source,out,state))
                self.assertEqual(server.upload_count,0)

    def test_entrypoint_cli_and_stable_manifest(self):
        with tempfile.TemporaryDirectory() as tmp:
            base=Path(tmp);source,out,state=self.setup_files(base,2)
            token=base/'token.txt';token.write_text('test')
            with FakeAPI(out) as server:
                command=[sys.executable,'-B',str(Path(__file__).with_name('client.py')),
                    '--source',str(source),'--output',str(out),'--state',str(state),
                    '--api',f'http://127.0.0.1:{server.server_port}','--token-file',str(token),
                    '--limit','1','--poll-seconds','.02','--job-timeout','15']
                result=subprocess.run(command,capture_output=True,text=True,timeout=30)
                self.assertEqual(result.returncode,0,result.stdout+result.stderr)
                self.assertEqual(server.acks,1)
                self.assertTrue((out/'a'/'song-00_Karaoke.mp4').is_file())
                (source/'000-priority.MP3').write_bytes(b'new fixture after manifest')
                result=subprocess.run(command,capture_output=True,text=True,timeout=30)
                self.assertEqual(result.returncode,0,result.stdout+result.stderr)
                self.assertEqual(server.upload_count,1)
                self.assertFalse((out/'000-priority_Karaoke.mp4').exists())

if __name__=='__main__':
    unittest.main()
