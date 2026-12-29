import contextlib
import http.cookiejar
import http.server
import json
from pathlib import Path
import secrets
import sqlite3
import tempfile
import threading
import unittest
from unittest.mock import patch
import urllib.parse
import urllib.request

import catalog_controls
import catalog_maintenance
import resource_state
import sys
sys.path.insert(0,str(Path(__file__).resolve().parent))
import webapp
import catalog_v2
import catalog_control_tower


class CatalogRoundTrip(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.enterContext(patch.object(catalog_controls,'STORE',Path(directory.name)/'controls.db'))

    def test_lifecycle(self):
        ledger = catalog_controls.STORE.with_name('events.db')
        self.enterContext(patch.object(catalog_v2,'LEDGER',ledger))
        entries = [dict(run_id='first')]
        self.assertFalse(catalog_v2.job_stages(entries))
        with contextlib.closing(sqlite3.connect(ledger)) as connection:
            connection.executescript('''create table events(run_id,stage,ts,payload);
                insert into events values('second','verified',1,'{"size":100}'),('first','registered',4,'{"size":200}'),
                ('first','claimed',1,'{"size":50}'),('first','other',2,'{}'),('first','source_download_failed',3,'{"reason":"网络超时"}'),('first','cancelled',4,'{"reason":"network error"}');''')
        self.assertEqual(catalog_v2.job_stages(entries),{
            'first':[
                dict(label='已领取',ts=1),
                dict(label='来源下载失败',ts=3,detail='网络超时'),
                dict(label='已登记',ts=4),
                dict(label='已取消',ts=4,detail='network error')]})

    def test_control_tower_contract_and_deterministic_blockers(self):
        snapshots = {
            'overview': {'timestamp': 990},
            'tasks': {'timestamp': 990, 'jobs': [
                {'taskId': 'run-1', 'title': '测试', 'worker': 'slot1',
                 'episode': 'S01E01', 'tmdb': 1, 'kind': 'tv',
                 'updated': 600, 'stages': [{'ts': 599, 'label': '上传中'}]}
            ], 'channels': [{'name': 'slot1', 'paused': True}]},
            'infra': {'ts': 990, 'mounted': False,
                      'services': [{'name': 'embytg-web.service', 'state': 'active'}]},
            'review': {'timestamp': 990, 'movies': 0, 'episodes': 1},
            'health': {'generated_at': 990, 'busy': False},
            'queue': {'generated': 990},
        }
        result = catalog_control_tower.aggregate(snapshots, now=1000)
        self.assertEqual(result['generated_at'], 1000)
        self.assertEqual(result['stale_after'], 300)
        self.assertEqual({source['key'] for source in result['sources']},
                         {'overview','tasks','infra','review','health','queue'})
        self.assertTrue(all(isinstance(source['stale'], bool) for source in result['sources']))
        self.assertEqual(result['active_jobs'][0]['taskId'], 'run-1')
        ids = {item['id'] for item in result['blockers']}
        self.assertIn('stale-task-progress', ids)
        self.assertIn('media-mount-unavailable', ids)
        self.assertIn('paused-slot1', ids)
        self.assertTrue(all(item['href'].startswith('#') for item in result['actions'] if item['href']))

    def test_control_tower_marks_missing_source_stale(self):
        result = catalog_control_tower.aggregate({}, now=1000)
        self.assertEqual(set(result['sections']),
                         {'overview','tasks','infra','review','health','queue'})
        self.assertTrue(all(item['stale'] for item in result['sources']))
        self.assertTrue(all(item['generated_at'] is None for item in result['sources']))

    def test_upgrade_rule(self):
        items = [dict(tmdb=100,season=1,ep=2),dict(tmdb=100,season=2,ep=2)]
        self.enterContext(patch.object(catalog_v2,'queue_data',return_value=dict(items=items,generated_at=1)))
        change = dict(lane='upgrade',target='100:2:2',action='priority',revision=0)
        with self.assertRaises(LookupError):
            catalog_v2.control_action(None,dict(change,target='100:1:3'))
        saved = catalog_v2.control_action(None,change)
        rules = catalog_controls.snapshot('upgrade')[0]
        self.assertEqual(catalog_controls.prioritize(items,rules,lambda item:True),items[::-1])
        self.assertEqual(catalog_controls.prioritize(items,rules,lambda item:False),items)
        page = catalog_v2.queue_page({'lane':['upgrade']})
        self.assertEqual(page['items'][1]['upgrade']['action'],'priority')
        self.assertIsNone(page['items'][0]['upgrade'])
        items.clear()
        catalog_v2.control_action(None,dict(change,action='reset',revision=saved['revision']))
        self.assertEqual(catalog_v2.queue_page({'lane':['upgrade']})['active'],[])

    def test_worker_pause(self):
        database = catalog_controls.STORE.with_name('workers.db')
        with contextlib.closing(sqlite3.connect(database)) as connection:
            connection.executescript('''create table worker_stat(worker);
                create table job_claim(worker,ts,ttl);
                insert into job_claim values('pc:slot5',unixepoch(),600);''')
            change = dict(lane='worker',target='pc:slot5',action='pause',revision=0)
            result = catalog_v2.control_action(database,change)
            self.assertTrue(catalog_controls.worker_paused('pc:slot5'))
            self.assertFalse(catalog_controls.worker_paused('slot5'))
            self.assertEqual(connection.execute('select count(*) from job_claim').fetchone()[0],1)
            with patch.object(catalog_controls.time,'time',return_value=result['expires']):
                self.assertFalse(catalog_controls.worker_paused('pc:slot5'))
            with self.assertRaises(ValueError):
                catalog_v2.control_action(database,dict(change,target='not-a-worker'))
            with self.assertRaises(LookupError):
                catalog_v2.control_action(database,dict(change,action='reset'))
            catalog_v2.control_action(database,dict(change,action='reset',revision=result['revision']))
            self.assertFalse(catalog_controls.worker_paused('pc:slot5'))

    def test_failures(self):
        with contextlib.closing(sqlite3.connect(':memory:')) as database:
            database.row_factory = sqlite3.Row
            database.executescript('''create table catalog(kind,tmdb_id,title);
                create table source_stat(ts,tmdb,season,ep,lane,result,reason);
                insert into source_stat values(5,12,1,1,'new','ok',''),(4,12,1,1,'new2','fail',''),
                    (3,12,1,2,'new3','fail','画质不达标'),(2,12,1,2,'new','fail','其他');''')
            failures = catalog_v2.recent_failures(database,10)
            self.assertEqual(len(failures),1)
            self.assertEqual(failures[0]['category'],'画质检查')
            self.assertEqual(failures[0]['queue'],'new')
            self.assertNotIn('reason',failures[0])

    def test_failure_reopens(self):
        database = catalog_controls.STORE.with_name('failure.db')
        with contextlib.closing(sqlite3.connect(database)) as connection:
            connection.row_factory = sqlite3.Row
            connection.executescript('''create table catalog(kind,tmdb_id,title);
                create table source_stat(ts,tmdb,season,ep,lane,result,reason);
                create table resource_state(tmdb,kind,rel,emby_at);
                insert into resource_state values(12,'episode','a/S01E02.mkv',1),(12,'episode','a/S01E020.mkv',0);
                insert into source_stat values(unixepoch(),12,1,2,'fill','fail','超时');''')
            now = int(catalog_v2.time.time())
            item = catalog_v2.followup(connection,now)[0][0]
            self.assertEqual((item['copies'],item['synced']),(1,1))
            self.assertNotIn('fillKey',item)
            change = dict(action='checked',lane='failure',target=item['target'],revision=0)
            catalog_v2.control_action(database,change)
            self.assertEqual(catalog_v2.followup(connection,now)[0][0]['state']['action'],'checked')
            connection.executescript('insert into source_stat select * from source_stat;')
            self.assertIsNone(catalog_v2.followup(connection,now)[0][0]['state'])
            with self.assertRaises(LookupError):
                catalog_v2.control_action(database,dict(change,revision=1))

    def test_reports(self):
        folder = catalog_controls.STORE.parent
        self.enterContext(patch.object(catalog_v2,'REPORTS',folder))
        report = dict(generated=1,wrong=[dict(rel='movie/film.mp4',tmdb=1,local_min=60,tmdb_min=10)])
        (folder/'identity_audit.json').write_text(json.dumps(report))
        database = folder/'library.db'
        with contextlib.closing(sqlite3.connect(database)) as connection:
            connection.executescript('''create table resource_state(kind,tmdb,rel,dur_sec,size,landed_at,emby_at);
                insert into resource_state values('movie',1,'movie/film.mp4',3600,1,2,0);''')
            item = catalog_v2.runtime_report(connection)['items'][0]
            self.assertEqual(item['name'],'film.mp4')
            self.assertEqual(catalog_v2.sync_report(connection)['missing'],1)
            change = dict(action='checked',target=item['target'],lane='runtime',revision=0)
            catalog_v2.control_action(database,change)
            self.assertEqual(catalog_v2.runtime_report(connection)['items'][0]['state']['action'],'checked')
            connection.execute('update resource_state set dur_sec=600')
            connection.commit()
            self.assertEqual(catalog_v2.runtime_report(connection)['items'],[])
            with self.assertRaises(LookupError):
                catalog_v2.control_action(database,change)

    def test_maintenance(self):
        mock = self.enterContext(patch.object(catalog_maintenance,'systemctl'))
        output = 'Id=embytg-rsscan.service\nLoadState=loaded\nActiveState=inactive\nType=oneshot\nExecMainStartTimestampMonotonic=100\n\nId=embytg-rsscan.timer\nActiveState=active'
        change = dict(name='rsscan',revision=100)
        with self.assertRaises(ValueError):
            catalog_maintenance.launch(None,dict(change,name='other'))
        mock.assert_not_called()
        for unavailable in (output.replace('inactive','activating'),output.replace('State=active','State=inactive'),output.replace('100','200')):
            mock.return_value = unavailable
            with self.assertRaises(LookupError):
                catalog_maintenance.launch(None,change)
        mock.return_value = output
        self.assertTrue(catalog_maintenance.launch(None,change)['submitted'])
        mock.assert_called_with('start','--no-block','embytg-rsscan.service')
        with self.assertRaises(LookupError):
            catalog_maintenance.launch(None,change)
        self.assertEqual(len(catalog_maintenance.dashboard()['history']),1)

    def test_targeted_fill(self):
        database = catalog_controls.STORE.with_name('library.db')
        self.enterContext(patch.object(catalog_controls,'LIBRARY',database))
        with contextlib.closing(sqlite3.connect(database)) as connection:
            connection.executescript('''create table catalog_ep(tmdb_id,season,ep,air_date,name);
                create table catalog(tmdb_id,kind,todb_id);
                create table todb_episode(video_id,season_number,episode_number,date_air,title);
                create table resource_state(tmdb,kind,rel,lib,title);
                insert into resource_state values(100,'episode','TV/Season 01/S01E01.mp4','TV/国产剧','剧名');
                insert into catalog_ep values(100,1,1,'2001-01-01',null),(100,1,2,'2001-01-02',null),(100,1,3,'2099-01-01',null);''')
            for number in (1,3,4):
                self.assertIsNone(catalog_controls.fill_item(connection,f'100:1:{number}'))
            change = dict(lane='fill',action='fill',target='100:1:2',revision=0)
            response = catalog_v2.control_action(database,change)
            states = catalog_controls.snapshot('fill')[0]
            additions = catalog_controls.requested_fills(states)
            self.assertEqual(additions[0]['missing'],[2])
            self.assertEqual(catalog_controls.candidates(additions,{'100':{'action':'pause'}}),[])
            self.assertEqual(catalog_controls.prioritize([{},*additions],states,lambda item:True)[0],additions[0])
            connection.execute("insert into resource_state values(100,'episode','TV/Season 01/S01E02.mp4','TV/国产剧','剧名')")
            connection.commit()
            self.assertEqual(catalog_controls.requested_fills(states),[])
            catalog_v2.control_action(database,dict(change,action='reset',revision=response['revision']))
            self.assertEqual(catalog_controls.snapshot('fill')[0]['100:1:2']['action'],'reset')

    def test_controls(self):
        items = [dict(tmdb=number,series=str(number)) for number in [1,2,3,2]]
        self.enterContext(patch.object(catalog_v2,'queue_data',return_value=dict(items=items,generated_at=0)))
        change = dict(lane='fill',target='2',action='pause',revision=0)
        result = catalog_v2.control_action(None,change)
        with self.assertRaises(LookupError):
            catalog_v2.control_action(None,change)
        states, history = catalog_controls.snapshot('fill')
        self.assertEqual(len(history),1)
        self.assertEqual(catalog_controls.candidates(items,states),items[::2])
        self.assertEqual(catalog_controls.snapshot('new')[0],{})
        with patch('time.time',return_value=result['expires']):
            self.assertEqual(catalog_v2.queue_page({'lane':['fill']})['active'],[])
        result = catalog_v2.control_action(None,dict(change,revision=result['revision'],action='priority'))
        states = catalog_controls.snapshot('fill')[0]
        self.assertEqual(catalog_controls.prioritize(items,states,lambda item:True),items[1::2]+items[::2])
        self.assertEqual(catalog_controls.prioritize(items,states,lambda item:False),items)
        items.clear()
        catalog_v2.control_action(None,dict(change,revision=result['revision'],action='reset'))
        self.assertEqual(catalog_v2.queue_page({'lane':['fill']})['active'],[])

    def test_review(self):
        connection = sqlite3.connect(':memory:')
        connection.row_factory = sqlite3.Row
        connection.executescript('''
            create table catalog(kind,title,tmdb_id,date);
            insert into catalog values('tv','测试',123,'2026');
            create table resource_state(title,kind,lib,rel,landed_at,size,width,height,dur_sec,tmdb);
            insert into resource_state values('测试','episode','tv','folder/S01E01.mkv',2,1,0,0,0,null);
            insert into resource_state values('电影','movie','movie','movie.mkv',1,1,0,0,0,0);
            insert into resource_state values('正常','movie','movie','ok.mkv',3,1,0,0,0,1);
            alter table resource_state add column path;
            alter table resource_state add column note;
            alter table resource_state add column stage;
            alter table resource_state add column scraped_at;
            update resource_state set path=rel,note='identity_unknown';
        ''')
        summary = catalog_v2.review(connection,{'summary':['1']},0)
        self.assertEqual(summary,dict(timestamp=0,movies=1,episodes=1))
        result = catalog_v2.review(connection,{'tab':['episode'],'q':['s01']},0)
        self.assertEqual(result['total'],1)
        self.assertEqual(result['items'][0]['name'],'S01E01.mkv')
        self.assertNotIn('rel',result['items'][0])
        with tempfile.TemporaryDirectory() as directory:
            database = str(Path(directory)/'review.db')
            with contextlib.closing(sqlite3.connect(database)) as copy:
                connection.backup(copy)
            change = dict(lane='review',target=result['items'][0]['target'],action='ignore',revision=0)
            saved = catalog_v2.control_action(database,change)
            self.assertEqual(catalog_v2.review(connection,{},0)['items'][0]['state']['action'],'ignore')
            catalog_v2.control_action(database,dict(change,action='reset',revision=saved['revision']))
            self.assertEqual(catalog_v2.review(connection,{},0)['items'][0]['state']['action'],'reset')
            link = dict(action='link',target=change['target'],tmdb=123)
            with self.assertRaises(LookupError):
                catalog_v2.identity_action(database,dict(link,tmdb=999))
            catalog_v2.identity_action(database,link)
            with self.assertRaises(LookupError):
                catalog_v2.identity_action(database,link)
            with contextlib.closing(sqlite3.connect(database)) as copy:
                def rebuild(tmdb):
                    copy.execute('create table resource_state_new as select * from resource_state')
                    copy.execute('update resource_state_new set tmdb=? where kind="episode"',(tmdb,))
                    copy.commit()
                    resource_state._stage_swap(copy)
                    return copy.execute('select tmdb from resource_state where kind="episode"').fetchone()[0]
                self.assertEqual(rebuild(None),123)
                catalog_v2.identity_action(database,dict(action='undo',id=1))
                self.assertIsNone(rebuild(None))
                catalog_v2.identity_action(database,link)
                self.assertEqual(rebuild(456),456)
                with self.assertRaises(LookupError):
                    catalog_v2.identity_action(database,dict(action='undo',id=2))
        self.assertEqual(catalog_v2.review(connection,{'tab':['movie'],'q':['s01']},0)['total'],0)
        connection.close()

    def test_damaged_list(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(catalog_v2,'WATCH_FILE',Path(directory)/'watch.json'):
            catalog_v2.WATCH_FILE.write_text('[1,')
            with self.assertRaises(OSError):
                catalog_v2.watchlist(dict(kind='tv',action='add',tmdb=2))
            self.assertEqual(catalog_v2.WATCH_FILE.read_text(),'[1,')

    def test_login_and_lists(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(catalog_v2,'WATCH_FILE',Path(directory)/'watch.json'):
            database = str(Path(directory) / 'fixture.db')
            connection = sqlite3.connect(database)
            connection.executescript('''
                create table cat_fav(tmdb_id integer,kind text,ts real);
                create table catalog(tmdb_id integer,kind text,title text,poster text,date text,vote real);
                insert into catalog values(100,'tv','测试剧集','','',0);
                create table resource_state(tmdb integer,kind text);
                create table job_claim(key text,ts real,ttl integer,worker text);
                create table worker_stat(worker text);
                insert into worker_stat values('test-slot');
            ''')
            connection.close()
            password = secrets.token_hex(16)
            with patch.multiple(webapp, DB=database, SECRET_FILE=str(Path(directory)/'secret'),
                                PASS_CODE=password, TOKEN_FILE=str(Path(directory)/'test-token')):
                Path(webapp.TOKEN_FILE).write_text(secrets.token_hex(16))
                with http.server.ThreadingHTTPServer(('127.0.0.1',0),webapp.H) as server:
                    worker = threading.Thread(target=server.serve_forever,daemon=True)
                    worker.start()
                    try:
                        origin = 'http://127.0.0.1:%d' % server.server_port
                        devices=[]
                        # 单一入口合同：只有 "/" 出页面，旧路由全部 404
                        for _ in range(2):
                            browser = urllib.request.build_opener(urllib.request.ProxyHandler({}),
                                urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))
                            form = '/login?next=home'
                            self.assertIn('action="'+form+'"',browser.open(origin+'/').read().decode())
                            response = browser.open(origin+form, urllib.parse.urlencode({'p':password}).encode())
                            self.assertEqual(response.url,origin+'/')
                            devices.append(browser)
                            self.assertIn('EmbyTG',response.read().decode())
                        for action in ('fav',):
                            for state in (True,False):
                                value = json.loads(devices[0].open(origin+'/api/'+action,b'{"kind":"tv","tmdb":100}').read())
                                self.assertEqual(value['on'],state)
                                listing = json.loads(devices[0].open(origin+'/api/v2/personal?kind='+action).read())
                                self.assertEqual(listing['total'],int(state))
                        for legacy in ('/catalog','/idcheck','/coverage','/api/req','/api/requests',
                                       '/api/v2/req','/api/v2/requests','/api/v3/req'):
                            with self.assertRaises(urllib.error.HTTPError) as gone:
                                devices[0].open(origin+legacy)
                            self.assertEqual(gone.exception.code,404)
                        for legacy in ('/v2','/v2/'):
                            with self.assertRaises(urllib.error.HTTPError) as gone:
                                devices[0].open(origin+legacy)
                            self.assertEqual(gone.exception.code,404)
                        def channel_request(client, change, site='same-origin'):
                            request = urllib.request.Request(origin+'/api/v2/controls',json.dumps(change).encode(),
                                {'Content-Type':'application/json','Sec-Fetch-Site':site})
                            return json.load(client.open(request))
                        pause = dict(lane='worker',target='test-slot',action='pause',revision=0)
                        anonymous = urllib.request.build_opener(urllib.request.ProxyHandler({}))
                        for client,site in [(anonymous,'same-origin'),(devices[0],'cross-site'),(devices[0],'same-site')]:
                            with self.assertRaises(urllib.error.HTTPError) as denied:
                                channel_request(client,pause,site)
                            self.assertEqual(denied.exception.code,403)
                        result = channel_request(devices[0],pause)
                        self.assertTrue(catalog_controls.worker_paused('test-slot'))
                        with self.assertRaises(urllib.error.HTTPError) as stale:
                            channel_request(devices[1],pause)
                        self.assertEqual(stale.exception.code,409)
                        channel_request(devices[1],dict(pause,action='reset',revision=result['revision']))
                        self.assertFalse(catalog_controls.worker_paused('test-slot'))
                        endpoint=origin+'/api/v2/watchlist'
                        for device,change,expected in [(0,dict(action='add',tmdb=100),[100]),
                                (1,dict(action='merge',ids=[100,101,101]),[100,101]),
                                (0,dict(action='remove',tmdb=100),[101])]:
                            request=urllib.request.Request(endpoint,json.dumps(dict(change,kind='tv')).encode(),{'Content-Type':'application/json'})
                            self.assertEqual(json.load(devices[device].open(request))['ids'],expected)
                            self.assertEqual(json.load(devices[1-device].open(endpoint))['ids'],expected)
                    finally:
                        server.shutdown()
                        worker.join()


if __name__ == '__main__':
    unittest.main()
