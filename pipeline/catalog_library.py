import sqlite3
import json
import urllib.request

def _kind(v): return 'tv' if str(v).lower() in ('tv','series') else 'movie'
def _join(): return "left join (select tmdb,case when kind='episode' then 'tv' else 'movie' end k,count(*) n,sum(coalesce(emby_at,0)>0) synced from resource_state where tmdb>0 group by tmdb,k) r on r.tmdb=coalesce(w.tmdb_id,0) and r.k=w.kind"
def query(database,params):
 page=max(0,int((params.get('page') or ['0'])[0])); size=max(1,min(60,int((params.get('size') or ['21'])[0]))); tab=(params.get('tab') or ['all'])[0]; state=(params.get('state') or ['all'])[0]; q=(params.get('q') or [''])[0].strip(); sort=(params.get('sort') or ['landed'])[0]
 where=['1=1'];args=[]
 if tab in ('movie','tv'):where.append('w.kind=?');args.append(tab)
 if q:where.append('(w.title like ? or w.orig_title like ? or cast(coalesce(w.tmdb_id,0) as text)=?)');args += [f'%{q}%',f'%{q}%',q]
 if state=='has_resource':where.append('coalesce(r.n,0)>0')
 elif state=='no_resource':where.append('coalesce(r.n,0)=0')
 order={'new':'w.date desc','old':'w.date asc','res':'coalesce(r.n,0) desc'}.get(sort,'w.date desc')
 c=sqlite3.connect(f'file:{database}?mode=ro',uri=True,timeout=10);c.row_factory=sqlite3.Row
 try:
  base=' from work_catalog w '+_join()+' where '+ ' and '.join(where)
  total=c.execute('select count(*)'+base,args).fetchone()[0]
  sums={'all':c.execute('select count(*) from work_catalog').fetchone()[0], 'has_resource':c.execute('select count(*) from work_catalog w '+_join()+' where coalesce(r.n,0)>0').fetchone()[0], 'no_resource':c.execute('select count(*) from work_catalog w '+_join()+' where coalesce(r.n,0)=0').fetchone()[0]}
  for k in ('missing','unsynced','low_quality','multi_version','mixed_quality','probe','complete'):sums[k]=0
  rows=c.execute('''select w.work_id,w.kind,w.title,w.orig_title,w.date,w.tmdb_id tmdb,w.poster,w.poster_key,w.overview,w.genres,w.vote,w.seasons,w.eps_total,coalesce(r.n,0) have,coalesce(r.synced,0) synced from work_catalog w '''+_join()+' where '+ ' and '.join(where)+f' order by {order},w.work_id desc limit ? offset ?',args+[size,page*size]).fetchall()
  items=[]
  for x in rows:
   d=dict(x);d.update(work_id=int(d['work_id']),todb_id=0,local=str(d.get('poster') or '').startswith('local:'),state='已入库' if d['have'] else '无资源',todb=False,external_url='');
   d['poster_url']=('https://image.theotherdb.org/w500/'+d['poster_key']) if d.get('poster_key') else ''
   if d['local']:d['poster']=''
   items.append(d)
  return {'items':items,'total':total,'page':page,'states':sums,'facets':{}}
 finally:c.close()
def detail(database,work_id):
 c=sqlite3.connect(f'file:{database}?mode=ro',uri=True);c.row_factory=sqlite3.Row
 try:
  w=c.execute('select * from work_catalog where work_id=?',(int(work_id),)).fetchone()
  if not w:return {'ok':False}
  d=dict(w);d['work_id']=int(work_id);d['tmdb']=int(d.get('tmdb_id') or 0);d['todb_id']=0;d['detailId']=int(work_id);d['files']=[];d['attempts']=[];d['fills']={};d['upgrades']={};d['new_rules']={};d['poster_url']=('https://image.theotherdb.org/w500/'+d['poster_key']) if d.get('poster_key') else ''
  d['season_stats']=[dict(x) for x in c.execute('select season_number season,episode_count episodes,date_air from work_season where work_id=? order by season_number',(int(work_id),))]
  d['episodes']=[dict(x) for x in c.execute('select season_number season,episode_number ep,title name,date_air air_date from work_episode where work_id=? order by season_number,episode_number',(int(work_id),))]
  d['seasons']=len(d['season_stats']);d['eps_total']=sum(x['episodes'] or 0 for x in d['season_stats']);d['have']=0
  if d['tmdb']:
   k='episode' if d['kind']=='tv' else 'movie';d['have']=c.execute('select count(*) from resource_state where tmdb=? and kind=?',(d['tmdb'],k)).fetchone()[0]
  return d
 finally:c.close()
