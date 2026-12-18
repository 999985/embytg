#!/usr/bin/env python3
import json, os, sqlite3, time, urllib.error, urllib.parse, urllib.request
DB='/opt/embytg/pipeline/tg.db'; CFG='/opt/embytg/config.json'; STATE='/opt/embytg/pipeline/todb_external_sync_queue.json'; A='https://theotherdb.org/api'; B='https://api.theotherdb.org'
def load(p,d):
 try:
  with open(p,encoding='utf-8') as f:return json.load(f)
 except Exception:return d
def save(p,v):
 t=p+'.tmp'
 with open(t,'w',encoding='utf-8') as f:json.dump(v,f,ensure_ascii=False,indent=2)
 os.replace(t,p)
def request(url,key=None,method='GET',body=None):
 h={'Accept':'application/json','User-Agent':'EmbyTG-TODB-Sync/2.0'}
 if key:h['Authorization']='Bearer '+key
 if body is not None:h['Content-Type']='application/json'
 req=urllib.request.Request(url,data=(json.dumps(body).encode() if body is not None else None),method=method,headers=h)
 with urllib.request.urlopen(req,timeout=30) as r:return r.status,json.loads(r.read().decode() or 'null')
def reverse(tmdb,key):
 try:
  _,d=request(B+'/video/getVideoIdByExternalId?type=tmdb&value='+urllib.parse.quote(str(tmdb)),key)
  return d if isinstance(d,list) else []
 except Exception:return []
def submit(kind,tmdb,key):
 try:return request(A+'/video/sync/tmdb',key,'POST',{'type':'tv' if kind=='tv' else 'movie','value':str(tmdb)})[0],'submitted'
 except urllib.error.HTTPError as e:return (e.code,'already_submitted') if e.code==429 else (e.code,'error')
 except Exception:return 0,'error'
def import_todb(c,tmdb,kind,vid,key):
 try:
  _,d=request(A+f'/video/{vid}')
  row=(vid,d.get('video_type'),d.get('video_title'),d.get('origin_title'),d.get('date_air'),int(str(d.get('date_air') or '')[:4] or 0),json.dumps(d.get('origin_countrys') or [],ensure_ascii=False),json.dumps(d.get('original_languages') or [],ensure_ascii=False),int(time.time()))
  c.execute('''insert into todb_video(video_id,video_type,title,origin_title,date_air,year,countrys,languages,synced_at) values(?,?,?,?,?,?,?,?,?) on conflict(video_id) do update set video_type=excluded.video_type,title=excluded.title,origin_title=excluded.origin_title,date_air=excluded.date_air,year=excluded.year,countrys=excluded.countrys,languages=excluded.languages,synced_at=excluded.synced_at''',row)
  seasons=request(B+f'/video/{vid}/allSeason',key)[1]
  for s in seasons if isinstance(seasons,list) else []:
   sn=int(s.get('season_number') or 0); c.execute('insert or replace into todb_season(season_id,video_id,season_number,episode_count,date_air,synced_at) values(?,?,?,?,?,?)',(s.get('season_id'),vid,sn,s.get('episode_count'),s.get('date_air'),int(time.time())))
  episodes=request(B+f'/video/{vid}/allEpisode',key)[1]
  for e in episodes if isinstance(episodes,list) else []: c.execute('insert or replace into todb_episode(episode_id,video_id,season_number,episode_number,date_air,title,parts_count) values(?,?,?,?,?,?,?)',(e.get('episode_id'),vid,e.get('season_number'),e.get('episode_number'),e.get('date_air'),e.get('episode_title'),len(e.get('parts') or [])))
  c.execute('update todb_video set tmdb_id=? where video_id=? and (tmdb_id is null or cast(tmdb_id as integer)<=0)',(str(tmdb),vid)); c.execute('update catalog set todb_id=? where tmdb_id=? and kind=? and (todb_id is null or todb_id=0)',(vid,int(tmdb),kind)); c.commit(); return True
 except Exception:return False
def main():
 key=str(load(CFG,{}).get('todb_api_key') or '').strip()
 if not key:raise SystemExit('todb_api_key is not configured')
 state=load(STATE,{'items':{},'last_run':0}); items=state.setdefault('items',{}); now=int(time.time()); c=sqlite3.connect(DB,timeout=30)
 rows=c.execute('select tmdb_id,kind,title,orig_title,date from catalog where tmdb_id>0 and (todb_id is null or todb_id=0) order by tmdb_id').fetchall(); resolved=queued=errors=0
 current={f'{kind}:{int(tmdb)}':(int(tmdb),kind,title,orig,date) for tmdb,kind,title,orig,date in rows}
 for k in list(items):
  if k not in current:items[k]['status']='linked';items[k]['linked_at']=now
 for k,(tmdb,kind,title,orig,date) in current.items():
  old=items.get(k,{}); all_candidates=reverse(tmdb,key); candidates=[x for x in all_candidates if str(x.get('video_type') or '').lower()==str(kind).lower()]
  if len(candidates)==1 and import_todb(c,tmdb,kind,int(candidates[0]['video_id']),key): items[k]={'tmdb':tmdb,'kind':kind,'title':title,'status':'linked','todb_id':int(candidates[0]['video_id']),'updated_at':now};resolved+=1;continue
  if all_candidates and not candidates:
   items[k]={'tmdb':tmdb,'kind':kind,'title':title,'status':'blocked_kind','candidates':all_candidates,'updated_at':now}; continue
  if old.get('status') in ('submitted','already_submitted','blocked_kind') and now-int(old.get('updated_at',0))<86400:continue
  code,status=submit(kind,tmdb,key);items[k]={'tmdb':tmdb,'kind':kind,'title':title,'status':status,'http':code,'updated_at':now,'attempts':int(old.get('attempts',0))+1}
  if status in ('submitted','already_submitted'):queued+=1
  else:errors+=1
  time.sleep(.35)
 c.close();state['last_run']=now;state['last_counts']={'catalog_unlinked':len(rows),'resolved':resolved,'queued':queued,'errors':errors};save(STATE,state);print(json.dumps(state['last_counts'],ensure_ascii=False))
if __name__=='__main__':main()
