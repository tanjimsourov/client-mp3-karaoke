import hashlib
import json
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import tempfile
import subprocess
import sys
import threading
import time
import unittest
from urllib.parse import unquote
import uuid

from client import BatchSettings, discover, run_batch

def digest(data):
    return hashlib.sha256(data).hexdigest()

class FakeAPI(ThreadingHTTPServer):
    request_queue_size = 128
    daemon_threads = True
    def __init__(self, output, required_uploads=1, overlap=1, download_overlap=1):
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
        self.peak_downloads = 0
        self.download_requests = 0
        self.upload_download_overlap = False
        self.acks = 0
        self.corrupt = False
        self.reject_ack = False
        self.conversion_workers = 8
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
        if self.path=='/v1/jobs/upload':
            self.assert_header('X-Source-Type','mp3')
            self.assert_header('X-Input-SHA256',digest(body))
            key=self.headers['Idempotency-Key']
            with s.lock:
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
                        s.jobs[job]={'input_sha256':digest(body),'filename':name,'data':b'fixture-mp4:'+body,'status':'completed'}
                        s.upload_count+=1
                    job=s.keys[key]
                return self.json(202,{'job_id':job,'status':'queued'})
            finally:
                with s.lock:s.active-=1
        if self.path.endswith('/ack'):
            job=s.jobs[self.path.split('/')[-2]]
            receipt=json.loads(body)
            if s.reject_ack:
                return self.json(500,{})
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
            return self.json(200,{'status':'ok','max_active_jobs':40,'conversion_workers':s.conversion_workers,'accepting_uploads':s.accepting_uploads})
        if self.headers.get('Authorization')!='Bearer test':
            return self.json(401,{})
        job=s.jobs.get(self.path.split('/')[3])
        if not job:return self.json(404,{})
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
                if s.download_overlap > 1:
                    time.sleep(.8 if number == 1 else .25)
                data=job['data'] if not s.corrupt else b'bad'
                self.send_response(200);self.send_header('Content-Length',str(len(data)))
                self.end_headers();self.wfile.write(data);return
            finally:
                with s.lock:
                    s.active_downloads -= 1
        with s.lock:
            status=job['status'] if s.upload_count>=s.required_uploads else 'queued'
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
