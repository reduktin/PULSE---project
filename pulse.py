"""PULSE 1.0 | Python 3.10+ | python pulse.py [--test]"""
import json
import sqlite3
import sys
import time
import webbrowser
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Lock
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, build_opener, HTTPRedirectHandler

HOST, PORT = '127.0.0.1', 8765
ADDRESS = f'{HOST}:{PORT}'
LOCK = Lock()
SOURCES = ('gh', 'hn', 'dev')
TTL = 300
DAY = 86400

def endpoints(now):
    since = datetime.fromtimestamp(now - 7*DAY, timezone.utc).date().isoformat()
    return {
        'gh': 'https://api.github.com/search/repositories?' + urlencode({
            'q': f'created:>={since} stars:>=5 fork:false archived:false',
            'sort': 'stars', 'order': 'desc', 'per_page': 50}),
        'hn': 'https://hn.algolia.com/api/v1/search?' + urlencode({
            'tags': 'story', 'numericFilters': f'created_at_i>{int(now-7*DAY)},points>9',
            'hitsPerPage': 70}),
        'dev': 'https://dev.to/api/articles?top=7&per_page=50'
    }

class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None

def safe_url(url):
    if not isinstance(url, str) or len(url)>1800 or '\\' in url or any(ord(c)<33 for c in url):
        return ''
    try:
        p = urlsplit(url)
        if p.scheme in ('http','https') and p.hostname and not p.username and not p.password:
            return url
    except ValueError:
        pass
    return ''

def normalize(source, payload, now):
    rows = []
    items = payload if source=='dev' else payload['items' if source=='gh' else 'hits']
    if not isinstance(items, list):
        raise ValueError('Bad list')
    for item in items[:80]:
        try:
            if source=='gh':
                name, link = item['full_name'], item['html_url']
                target, metric = link, item['stargazers_count']
                tags = [item.get('language') or ''] + (item.get('topics') or [])
                uid, stamp = item['id'], item['created_at']
            elif source=='hn':
                uid, stamp = item['objectID'], item['created_at']
                if not str(uid).isdigit():
                    continue
                link = 'https://news.ycombinator.com/item?id=' + str(uid)
                target = safe_url(item.get('url')) or link
                name, metric, tags = item['title'], item.get('points'), ['story']
            else:
                uid, stamp = item['id'], item['published_at']
                name, link = item['title'], item['url']
                target = safe_url(item.get('canonical_url')) or link
                metric = item.get('positive_reactions_count',item.get('public_reactions_count'))
                tags = item.get('tag_list') or []
            ts = int(datetime.fromisoformat(stamp.replace('Z','+00:00')).timestamp())
            if not (now-7*DAY <= ts <= now+60 and safe_url(link) and safe_url(target)):
                continue
            if not name or not str(name).strip():
                continue
            rows.append(dict(src=source, uid=source+':'+str(uid)[:64], ts=ts,
                title=str(name).strip()[:180], desc=str(item.get('description') or '')[:260],
                tags=' '.join(map(str,tags))[:160], value=max(0,int(metric or 0)),
                target=target, link=link))
        except (ValueError, KeyError, TypeError, AttributeError, OverflowError, OSError):
            continue
    if not rows:
        raise ValueError('Empty sample')
    return rows

def retrieve(source, now):
    headers = {'User-Agent':'PulseStudy/1.0', 'Accept':'application/json'}
    if source=='dev':
        headers['Accept'] = 'application/vnd.forem.api-v1+json'
    req = Request(endpoints(now)[source], headers=headers)
    with build_opener(NoRedirect()).open(req, timeout=7) as r:
        raw = r.read(6_000_001)
    if len(raw)>6_000_000:
        raise ValueError('Oversize')
    return normalize(source, json.loads(raw), now)

def collect(db, now, fetcher=retrieve):
    """Keep the last successful batch for each source and the prior counters."""
    db.execute('CREATE TABLE IF NOT EXISTS batches(src TEXT PRIMARY KEY, ts INTEGER, data TEXT)')
    old = {s:(t,json.loads(data)) for s,t,data in db.execute('SELECT * FROM batches')}
    todo = [s for s in SOURCES if s not in old or now - old[s][0] >= TTL]
    result = {'rows':[], 'status':{}, 'now':now}
    with ThreadPoolExecutor(max_workers=3) as pool:
        jobs = {s:pool.submit(fetcher,s,now) for s in todo}
        for s in SOURCES:
            ts, rows = old.get(s, (0,[]))
            state = 'cache'
            if s in jobs:
                try:
                    fresh = jobs[s].result()
                except Exception as error:
                    state = 'stale' if rows else 'error'
                    print(s, type(error).__name__)
                else:
                    previous = {r['uid']:r['value'] for r in rows}
                    for row in fresh:
                        if row['uid'] in previous:
                            row.update(delta=row['value']-previous[row['uid']], span=now-ts)
                    rows, ts, state = fresh, now, 'ok'
                    db.execute('INSERT OR REPLACE INTO batches VALUES(?,?,?)',
                               (s,ts,json.dumps(rows,ensure_ascii=False)))
            valid = [r for r in rows if now-7*DAY <= r['ts'] <= now+60]
            result['rows'].extend(valid)
            result['status'][s] = dict(state=state if valid else 'error', at=ts, count=len(valid))
    db.commit()
    return result

class Handler(BaseHTTPRequestHandler):
    def reply(self, body, mime, status=200):
        data = body.encode('utf-8')
        self.send_response(status)
        self.send_header('Content-Type', mime+'; charset=utf-8')
        self.send_header('Content-Length', str(len(data)))
        self.send_header('Cache-Control', 'no-store')
        self.send_header('X-Content-Type-Options', 'nosniff')
        self.send_header('Referrer-Policy', 'no-referrer')
        self.send_header('Content-Security-Policy', "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'")
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.headers.get('Host') != ADDRESS:
            return self.reply('Forbidden','text/plain',403)
        if self.path=='/':
            return self.reply(HTML,'text/html')
        if self.path=='/api/feed' and self.headers.get('X-Pulse')=='1':
            try:
                with LOCK:
                    db = sqlite3.connect(Path(__file__).with_name('pulse.sqlite3'))
                    try:
                        data = collect(db, int(time.time()))
                    finally:
                        db.close()
                return self.reply(json.dumps(data),'application/json')
            except sqlite3.Error:
                return self.reply('{"error":"SQLite"}','application/json',500)
        self.reply('Not found','text/plain',404)

def test():
    # Offline fixtures. No network or files.
    now = 1767225600
    stamp = '2025-12-31T23:00:00Z'
    url = 'https://github.com/test/pulse'
    gh = {'items':[{},dict(full_name='test/pulse',id=1,created_at=stamp,html_url=url,stargazers_count=10)]}
    hn = {'hits':[dict(title='Pulse',objectID='12',created_at=stamp,url=url,points=23)]}
    dev = [dict(title='Test',id=42,published_at=stamp,url='https://dev.to/test',positive_reactions_count=5)]
    def mock(s,t):
        return normalize(s,dict(gh=gh,hn=hn,dev=dev)[s],t)
    assert not safe_url('javascript:alert(1)') and not safe_url('https://user@example.com/')
    assert safe_url(url)==url and len(endpoints(now))==3
    db = sqlite3.connect(':memory:')
    a = collect(db,now,mock)
    assert [r['value'] for r in a['rows']]==[10,23,5]
    assert all('delta' not in r for r in a['rows'])
    assert a['rows'][1]['target']==url and 'item?id=12' in a['rows'][1]['link']
    b = collect(db,now+120,lambda *_:1/0)
    assert all(x['state']=='cache' for x in b['status'].values())
    gh['items'][1]['stargazers_count']=17
    def partial(s,t):
        if s=='hn':
            raise TimeoutError('simulated')
        return mock(s,t)
    c = collect(db,now+300,partial)
    assert c['status']['hn']['state']=='stale' and len(c['rows'])==3
    assert c['rows'][0]['delta']==7 and c['rows'][0]['span']==300
    assert collect(db, now+8*DAY, mock)['rows']==[]
    db.close()
    print('PULSE: 9 checks passed')

HTML = r'''<!doctype html>
<html lang="ru"><head><meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>PULSE — IT-тренды</title><style>body{margin:0;background:#0d0e14}#pulse{min-height:100vh}</style>
<style>
#pulse{--base:#0d0e14;--bg:#15161f;--hover:#1b1b29;--line:#2b2c39;--txt:#f0f0f7;--mute:#a9a9bc;--violet:#b8a5ff;--mint:#89f4cf;--tint:#2a2342;color-scheme:dark;font:15px/1.5 "Segoe UI",Arial,sans-serif;color:var(--txt);background:var(--base);container-type:inline-size;min-width:0;text-align:left}
#pulse.light{--base:#f3f4fa;--bg:white;--hover:#f1eeff;--line:#dedfec;--txt:#212036;--mute:#626076;--violet:#6741cf;--mint:#007759;--tint:#ede7ff;color-scheme:light}
#pulse *{box-sizing:border-box}
#pulse [hidden]{display:none!important}
#pulse button,#pulse select,#pulse input,#pulse a{font:inherit;line-height:1.35;color:inherit;max-width:100%;margin:0;border:0;border-radius:10px;display:inline-flex;align-items:center;justify-content:center;text-decoration:none;padding:10px 13px;background:transparent;transition:background .16s,color .16s}
#pulse button,#pulse a,#pulse select{cursor:pointer}
#pulse :is(button,a,select):hover{background:var(--hover);color:var(--violet)}
#pulse :focus-visible{outline:2px solid var(--violet);outline-offset:3px}
#pulse .wrap{max-width:1250px;margin:auto;padding:0 clamp(14px,3.8cqw,52px) 25px}
#pulse .flex{display:flex;align-items:center;flex-wrap:wrap;gap:8px}
#pulse .space{justify-content:space-between}
#pulse .bar{padding:18px 0;gap:12px}
#pulse .word{font:900 italic 26px/1 Arial,sans-serif;letter-spacing:-1.6px;display:flex;align-items:center;margin-right:10px;gap:9px}
#pulse .brand{display:flex;gap:3px;align-items:center;transform:skew(-16deg)}
#pulse .brand i{width:5px;border-radius:4px;background:var(--violet);height:15px}
#pulse .brand i:nth-child(2){height:27px;background:var(--mint)}
#pulse .brand i:nth-child(3){height:20px}
#pulse .nav{gap:4px}
#pulse .nav button,#pulse .meta,#pulse .aside,#pulse .filters,#pulse .topics{font-size:13px;font-weight:500;color:var(--mute)}
#pulse button[aria-pressed=true]{color:var(--violet);background:var(--tint)}
#pulse button.primary{background:#bca9ff;color:#19142e;font-weight:650;font-size:14px}
#pulse button.primary:hover{background:#d1c5ff}
#pulse .filters{gap:8px;padding:0 0 15px}
#pulse :is(input,select),#pulse .outlined{border:1px solid var(--line);background:var(--bg);color:var(--txt);min-height:40px}
#pulse input{min-width:135px;flex:1 1 200px;justify-content:start}
#pulse select{flex:auto}
#pulse .feature{position:relative;overflow:hidden;border-radius:21px;padding:clamp(20px,3.1cqw,38px);background:radial-gradient(ellipse at 86% 60%,#43316f 0,#211b44 45%,#18172d 90%);border:1px solid #494162;color:white}
#pulse .feature canvas{position:absolute;inset:0;width:100%;height:100%;pointer-events:none}
#pulse .kicker{color:#acf9e1;letter-spacing:1.7px;font:700 12px/1.5 Consolas,monospace;text-transform:uppercase}
#pulse .ftext{position:relative;width:65%;z-index:1}
#pulse .display{font-weight:730;font-size:clamp(26px,4.6cqw,52px);line-height:1.12;letter-spacing:-.04em;margin:12px 0;overflow-wrap:anywhere;display:-webkit-box;-webkit-line-clamp:2;-webkit-box-orient:vertical;overflow:hidden}
#pulse .long{font-size:clamp(22px,3cqw,32px)}
#pulse .feature p{font-size:15px;color:#dedbec;max-width:540px;display:-webkit-box;overflow:hidden;-webkit-line-clamp:2;-webkit-box-orient:vertical;margin:0 0 21px;overflow-wrap:anywhere}
#pulse .why{color:#211a38;background:#f4f2ff;font-size:14px;font-weight:650}
#pulse .why:hover{background:#d1c7ff;color:#211a38}
#pulse .numb{position:absolute;right:9%;top:50%;transform:translateY(-50%);font:600 clamp(56px,8cqw,97px)/1 Arial;letter-spacing:-.07em;text-align:center;text-shadow:0 3px 20px #211742}
#pulse .numb small{display:block;color:#b1ffe5;font:600 11px/1.6 Consolas,monospace;letter-spacing:2px}
#pulse .grid{display:grid;grid-template-columns:minmax(0,1fr) 248px;gap:22px;margin-top:22px}
#pulse .topics{display:flex;flex-wrap:wrap;gap:5px;margin:17px 0}
#pulse .topics button{border-radius:24px;padding:9px 13px}
#pulse .topics button:not([aria-pressed=true]){border:1px solid var(--line)}
#pulse .title{font-size:21px;font-weight:670;letter-spacing:-.5px}
#pulse .aside{background:var(--bg);border-radius:16px;padding:18px;align-self:start;border:1px solid var(--line);min-width:0}
#pulse .aside b{font-size:15px;color:var(--txt)}
#pulse .aside .stats{margin:18px 0 6px}
#pulse .aside .stats b{font-size:13px;font-variant-numeric:tabular-nums}
#pulse .track{height:5px;background:var(--line);border-radius:8px;overflow:hidden}
#pulse .track i{display:block;height:100%;border-radius:8px;background:var(--violet)}
#pulse .sep{margin:20px 0;height:1px;background:var(--line)}
#pulse .aside .meta{margin:10px 0 0}
#pulse .list{background:var(--bg);border:1px solid var(--line);border-radius:16px;overflow:hidden}
#pulse .item{border-bottom:1px solid var(--line)}
#pulse .item:last-child{border-bottom:none}
#pulse .intro{padding:16px 14px;display:flex;align-items:center;gap:10px}
#pulse .item:hover .intro{background:var(--hover)}
#pulse .info{display:block;flex:1;min-width:0;text-align:left;padding:2px 6px;color:var(--txt)}
#pulse .info:hover{background:transparent}
#pulse .info strong{display:block;font-size:17px;font-weight:650;letter-spacing:-.3px;overflow-wrap:anywhere}
#pulse .info .line{display:block;font-size:14px;color:var(--mute);margin:5px 0;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
#pulse .info .desc{font-size:12px;font-weight:500;color:var(--mute);gap:10px;margin-top:7px}
#pulse .score{font:600 18px/1.4 Consolas,monospace;color:var(--mint);min-width:36px;text-align:right}
#pulse .num{font:500 13px Consolas,monospace;color:var(--mute);min-width:23px}
#pulse .save{font-size:23px;line-height:1;width:40px;flex-shrink:0;padding:9px 4px;color:var(--mute)}
#pulse .save[aria-pressed=true]{color:var(--violet)}
#pulse .score i{display:block;height:3px;border-radius:3px;background:var(--mint);margin-top:5px}
#pulse .detail{padding:20px 23px;background:var(--hover);border-top:1px solid var(--line);overflow-wrap:anywhere}
#pulse .detail p{margin:9px 0 14px}
#pulse .detail .flex{margin-top:12px}
#pulse .detail a{color:var(--violet);padding:4px 0;font-weight:600}
#pulse .detail .part{font-size:14px;flex:1 1 120px;color:var(--mute)}
#pulse .part b{display:block;color:var(--txt);font-size:19px;margin-bottom:5px}
#pulse .value{color:var(--mint);font-size:13px}
#pulse .message{margin:12px 0;color:var(--mute);font-size:13px}
#pulse .empty{padding:32px;text-align:center}
#pulse .extra{margin:13px 0 0;font-size:14px;width:100%}
#pulse .foot{font-size:12px;padding-top:16px;color:var(--mute)}
#pulse .foot button{padding:7px}
@container(max-width:890px){#pulse .grid{grid-template-columns:minmax(0,1fr);gap:14px}#pulse .aside{display:grid;grid-template-columns:1fr 1fr;gap:24px}#pulse .sep{display:none}#pulse .bar{gap:8px}#pulse .bar button{padding:10px}}
@container(max-width:590px){#pulse .nav{order:3;flex:1 0 100%}#pulse .nav button{flex:1}#pulse .bar{padding:14px 0}#pulse .word{font-size:23px}#pulse .ftext{width:100%}#pulse .display{width:74%}#pulse .feature p{width:75%;font-size:13px}#pulse .numb{font-size:42px;right:5%;top:48%}#pulse .numb small{font-size:11px;letter-spacing:0}#pulse .filters input{flex-basis:100%}#pulse .filters select{max-width:100%;min-width:0}#pulse .num{display:none}#pulse .intro{gap:5px;padding:12px 6px}#pulse .topics button{padding:8px 10px}#pulse .aside{display:block}#pulse .sep{display:block}#pulse .detail{padding:14px}#pulse .info strong{font-size:16px}#pulse .kicker{font-size:11px;letter-spacing:1px}#pulse .feature{padding:18px 14px}#pulse .info .desc{gap:6px}#pulse input{font-size:16px}}
@media(pointer:coarse){#pulse :is(button,a,select){min-height:44px;min-width:44px}}
</style>
</head>
<body>
<div id="pulse" lang="ru"><div class="wrap">
<div class="flex space bar">
 <div class="word"><span class="brand" aria-hidden="true"><i></i><i></i><i></i></span>PULSE</div>
 <div class="nav flex"><button data-act="home">Лента</button><button data-act="saved">Закладки</button><button data-act="cross">2+ источника</button></div>
 <div class="flex"><button data-act="theme" class="outlined" aria-label="Сменить тему">◐</button><button class="outlined" data-act="demo">Демо</button><button class="primary" data-act="live">Обновить</button></div>
</div>
<div class="filters flex">
 <input type="search" id="query" placeholder="Поиск проектов и технологий" aria-label="Поиск">
 <select id="src" aria-label="Площадка"><option value="all">Все источники</option><option value="gh">GitHub</option><option value="hn">Hacker News</option><option value="dev">DEV</option></select>
 <select id="period" aria-label="Период"><option value="168">За неделю</option><option value="24">За сутки</option><option value="72">За 3 дня</option></select>
 <select id="sort" aria-label="Ранжирование"><option value="score">По рейтингу</option><option value="fast">Важнее свежесть</option><option value="new">Сначала новые</option></select>
</div>
<div class="message" id="notice" role="status"></div>
<div id="featured"></div>
<div class="grid">
 <div style="min-width:0"><div class="flex space"><div class="title" id="heading">Лента</div><div class="meta" aria-live="polite" id="total"></div></div>
 <div class="topics" id="topics"></div><div class="list" id="items"></div>
 <button data-act="more" class="outlined extra" hidden>Показать ещё</button></div>
 <div id="aside" class="aside"></div>
</div>
<div class="foot flex space"><span>PULSE 1.0</span><div class="flex"><button data-act="reset">Сбросить фильтры</button><button data-act="check">Самопроверка</button></div></div>
<div role="status" id="report" class="message"></div>
</div></div>
<script>
(()=>{
"use strict";
const names={gh:"GitHub",hn:"Hacker News",dev:"DEV"};
const unit={gh:"звёзд",hn:"баллов",dev:"реакций"};
const cap={gh:1000,hn:300,dev:80};
const cats=["Все темы","ИИ","Разработка","Данные","Инфраструктура","Приложения"];
const exemplars=[
 // Project, repository, topic, description, [source, age in hours, counter, change in 6 hours]
 ["Ollama","ollama/ollama",1,"Запускайте языковые модели на своём компьютере и подключайте их к приложениям.",["gh",30,875,147],["hn",8,260,52],["dev",2,54,null]],
 ["Zed","zed-industries/zed",2,"Редактор кода на Rust с совместной работой над одним проектом.",["gh",19,730,212],["hn",7,192,36]],
 ["uv","astral-sh/uv",2,"Управление зависимостями и окружениями Python из одной командной строки.",["gh",32,921,36],["dev",12,62,11]],
 ["LocalSend","localsend/localsend",5,"Обмен файлами между устройствами в одной локальной сети.",["hn",9,187,78],["dev",13,26,7]],
 ["Penpot","penpot/penpot",5,"Открытый редактор интерфейсов для командной работы в браузере.",["dev",26,43,13]],
 ["DuckDB","duckdb/duckdb",3,"Анализ файлов CSV и Parquet с помощью SQL без отдельного сервера.",["gh",48,820,18]],
 ["Caddy","caddyserver/caddy",4,"Веб-сервер с автоматической настройкой HTTPS.",["hn",6,80,23]],
 ["Transformers.js","huggingface/transformers.js",1,"Модели машинного обучения прямо в браузере.",["dev",1,35,null]],
 ["AppFlowy","AppFlowy-IO/AppFlowy",5,"Рабочее пространство для заметок, документов и проектов.",["gh",100,360,12]],
 ["Bun","oven-sh/bun",2,"Среда выполнения JavaScript со встроенной сборкой и тестами.",["gh",58,699,94],["hn",44,112,4]]
];
function demo(now){
 const rows=[];
 for(const [title,repo,topic,desc,...samples] of exemplars){
  const link="https://github.com/"+repo;
  for(const [src,age,value,delta] of samples)rows.push({
   title,desc,tags:repo,topic,src,link,uid:src+":"+repo,
   target:link+(src==="hn"?"/?utm_source=hn#readme":""),
   value,delta,span:21600,ts:now-age*3600
  });
 }
 return {rows,now,status:{},sample:true};
}
// Tracking parameters do not identify a different publication.
function safe(url){
 try{
  const u=new URL(url);
  if(["http:","https:"].includes(u.protocol)&&!u.username&&!u.password)return u.href;
 }catch{}
 return "";
}
function canonical(url){
 const address=safe(url);
 if(!address)return "";
 const u=new URL(address);
 u.hash="";
 for(const k of [...u.searchParams.keys()]){
  if(/^(utm_.*|fbclid|gclid)$/i.test(k))u.searchParams.delete(k);
 }
 u.searchParams.sort();
 u.pathname=u.pathname.replace(/\/+$/,"");
 if(u.hostname==="github.com" && /^\/[^/]+\/[^/]+$/.test(u.pathname)){
  u.pathname=u.pathname.replace(/\.git$/i,"").toLowerCase();
 }
 return u.href;
}
function topicOf(r){
 if(r.topic)return r.topic;
 const x=[r.title,r.tags,r.desc].join(" ").toLowerCase();
 if(/\b(ai|llms?|gpt\w*|ml|agents?|ollama|rag|inference|transformers?|embeddings?|openai|neural|machine learning)\b|нейросет/.test(x))return 1;
 if(/sql|database|data engineering|analytics|pandas|parquet|dataset/.test(x))return 3;
 if(/docker|deploy|server|kubernetes|cloud|linux|security|network|devops|infra|auth/.test(x))return 4;
 if(/python|programming|developer|code|github|\brust\b|framework|java|typescript|react|webdev|terminal|compiler|\bcli\b/.test(x)||r.src==="gh")return 2;
 return 5;
}
function rank(data,src="all",hours=168,fast=false){
 const groups=new Map(),seen=new Set();
 for(const r of data.rows){
  const key=canonical(r.target);
  if(!key||!safe(r.link)||!Object.hasOwn(cap,r.src)||seen.has(r.uid))continue;
  if((src!=="all"&&r.src!==src)||data.now-r.ts>hours*3600)continue;
  seen.add(r.uid);
  if(!groups.has(key))groups.set(key,[]);
  groups.get(key).push(r);
 }
 return [...groups].map(([key,rows])=>{
  const sources=[...new Set(rows.map(r=>r.src))];
  const lead=rows.find(r=>r.src==="gh")||rows[0];
  const age=Math.max(0,(data.now-Math.max(...rows.map(r=>r.ts)))/3600);
  const values=rows.map(r=>Math.min(1,Math.log1p(r.value)/Math.log1p(cap[r.src])));
  const interest=Math.round((fast?20:50)*Math.max(...values));
  const recent=Math.round((fast?60:30)*Math.pow(2,-age/48));
  const reach=10*(sources.length-1);
  return {key,rows,sources,title:lead.title,desc:lead.desc||rows.find(r=>r.desc)?.desc||"",
    topic:topicOf(lead),age,interest,recent,reach,score:interest+recent+reach,
    best:rows[values.indexOf(Math.max(...values))]};
 }).sort((a,b)=>b.score-a.score||a.age-b.age||a.key.localeCompare(b.key));
}
function contains(item,query){
 const txt=[cats[item.topic],item.key,...item.rows.flatMap(r=>[r.title,r.desc,r.tags,names[r.src]])].join(" ").toLowerCase();
 return query.trim().toLowerCase().split(/\s+/).every(word=>txt.includes(word));
}
function checks(){
 const testData=demo(1767225600), all=rank(testData), top=all[0];
 const ok=[
  testData.rows.length===16,all.length===10,top.title==="Ollama",top.reach===20,
  rank(testData,"gh").every(x=>x.reach===0),rank(testData,"all",24).length===6,
  rank(testData,"all",168,true)[0].recent>top.recent,
  canonical("https://github.com/Team/Repo.git/?utm_source=x#y")==="https://github.com/team/repo",
  canonical("https://a.org/x?id=1")!==canonical("https://a.org/x?id=2"),
  safe("javascript:alert(1)")==="",contains(top,"модели OLLAMA"),!contains(top,"penpot"),
  rank({...testData,rows:[...testData.rows,testData.rows[0]]})[0].rows.length===3,
  all.every(x=>x.score>=0&&x.score<=100)
 ];
 return ok;
}
const root=document.getElementById("pulse");
const $=sel=>root.querySelector(sel);
const escape=s=>String(s??"").replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const attr=a=>`[data-act="${a}"]`;
const stores={};
function read(key,def){
 if(Object.hasOwn(stores,key))return stores[key];
 try{return JSON.parse(localStorage.getItem("pulse1."+key)??"null")??stores[key]??def}
 catch{return stores[key]??def}
}
function save(key,value){
 stores[key]=value;
 try{localStorage.setItem("pulse1."+key,JSON.stringify(value))}
 catch{$("#report").textContent="Хранилище недоступно. Изменения действуют до закрытия страницы."}
}
let data=demo(Math.floor(Date.now()/1000)), tab="home", category=0, opened="",limit=6,items=[],leader;
let note="",busy=false;
const libraryKey=()=>data.sample?"examples":"favorites";
const saved=()=>read(libraryKey(),[]);
root.classList.toggle("light",read("light",false));
function reset(){
 $("#query").value="";$("#period").value="168";$("#src").value="all";$("#sort").value="score";
 category=0;opened="";limit=6;
}
function when(h){
 if(h<1)return Math.max(0,Math.floor(h*60))+" мин";
 return h<48?Math.floor(h)+" ч":Math.floor(h/24)+" дн";
}
function scoreDetail(x){
 const fast=$("#sort").value==="fast";
 const parts=[["Интерес",x.interest,fast?20:50],["Свежесть",x.recent,fast?60:30],["Охват",x.reach,20]];
 return `<div class="detail">
 <strong>${escape(x.title)}</strong><p>${escape(x.desc)}</p>
 <div class="flex space">${parts.map(([k,n,max])=>`<div class="part">${k}<b>${n} / ${max}</b><div class="track"><i style="width:${n*100/max}%"></i></div></div>`).join("")}</div>
 <p class="meta">Итого ${x.score} из 100. Сильнее всего интерес на ${names[x.best.src]}. Счётчик сравниваем с ориентиром ${cap[x.best.src]} по логарифмической шкале. Вес свежести уменьшается вдвое за 48 часов. За каждую дополнительную площадку добавляем 10 баллов.</p>
 ${x.rows.map(r=>`<div class="flex space"><b>${names[r.src]}</b><span>${({gh:"Звёзды",hn:"Баллы",dev:"Реакции"})[r.src]} · ${Number(r.value).toLocaleString("ru")}</span><span class="value">${r.delta==null?"первый замер":(r.delta>=0?"+":"")+Number(r.delta)+" за "+when(r.span/3600)}</span>
 ${data.sample?"":`<a href="${escape(safe(r.link))}" target="_blank" rel="noopener noreferrer">Публикация ↗</a>`}</div>`).join("")}
 <div class="flex space"><a href="${escape(safe(x.rows[0].target))}" target="_blank" rel="noopener noreferrer">${data.sample?"Репозиторий":"Оригинал"} ↗</a><button class="outlined" data-act="hide">Свернуть</button></div>
 </div>`;
}
function hero(x){
 const open=opened==="hero";
 return `<div class="feature"><canvas aria-hidden="true"></canvas>
 <div class="ftext"><div class="kicker">${$("#sort").value==="new"?"Свежая публикация":"Лидер подборки"}</div>
 <div class="display ${x.title.length>20?"long":""}">${escape(x.title)}</div>
 <p>${escape(x.desc||x.sources.map(s=>names[s]).join(" / "))}</p>
 <button class="why" data-act="hero" aria-expanded="${open}">${open?"Скрыть расчёт":"Расчёт рейтинга"}</button></div>
 <div class="numb">${x.score}<small>PULSE / 100</small></div></div>${open?scoreDetail(x):""}`;
}
// A decorative signal drawn at the actual width of the banner.
function paint(){
 const canvas=$("canvas");if(!canvas)return;
 const w=canvas.clientWidth,h=canvas.clientHeight,scale=Math.min(2,window.devicePixelRatio||1);
 if(!w||!h)return;
 canvas.width=w*scale;canvas.height=h*scale;
 const ctx=canvas.getContext("2d");if(!ctx)return;
 ctx.scale(scale,scale);
 const gradient=ctx.createLinearGradient(w*.38,0,w,0);
 gradient.addColorStop(0,"#895aff00");gradient.addColorStop(.4,"#9f74ffb0");
 gradient.addColorStop(.7,"#7254ff60");gradient.addColorStop(1,"#86fadaae");
 ctx.strokeStyle=gradient;ctx.lineWidth=.85;
 for(let j=0;j<52;j++){
  const t=j/51;
  ctx.beginPath();
  for(let px=w*.3;px<=w+3;px+=2){
   const u=px/w;
   const y=h*(.51+.16*(t-.5)+.22*Math.sin(10*u+3*t)+.18*Math.cos(17*u-3*t)+.15*Math.sin(5*u+t));
   ctx.lineTo(px,y);
  }
  ctx.stroke();
 }
}
function draw(){
 const src=$("#src").value,hours=+$("#period").value,mode=$("#sort").value,book=saved();
 const from=tab==="saved"?{...data,rows:book.flatMap(x=>x.rows)}:data;
 let full=rank(from,src,tab==="saved"?Infinity:hours,mode==="fast");
 if(tab==="cross")full=full.filter(x=>x.sources.length>=2);
 const pool=full.filter(x=>contains(x,$("#query").value));
 items=pool.filter(x=>!category||x.topic===category);
 if(mode==="new")items.sort((a,b)=>a.age-b.age);
 leader=items[0];
 for(const a of ["home","cross","saved"])$(attr(a)).setAttribute("aria-pressed",tab===a);
 $(attr("saved")).textContent="Закладки "+book.length;
 $("#period").hidden=tab==="saved";$("#src").disabled=tab==="cross";
 $("#notice").textContent=(data.sample?"Демо · условные показатели и даты":"Срез на "+new Date(data.now*1000).toLocaleString("ru"))+(note?" · "+note:"");
 $("#heading").textContent=tab==="saved"?"Закладки":tab==="cross"?"На нескольких площадках":"Лента";
 $("#total").textContent=`Карточек ${items.length} · публикаций ${items.reduce((a,x)=>a+x.rows.length,0)}`;
 $("#featured").innerHTML=leader?hero(leader):"";
 paint();
 $("#topics").innerHTML=cats.map((c,i)=>`<button data-act="topic" data-n="${i}" aria-pressed="${category===i}">${c}</button>`).join("");
 $("#items").innerHTML=items.slice(0,limit).map((x,i)=>{
  const marked=book.some(b=>b.key===x.key),open=x.key===opened;
  return `<div class="item"><div class="intro">
  <span class="num">${String(i+1).padStart(2,"0")}</span>
  <button class="info" data-act="detail" data-n="${i}" aria-expanded="${open}">
  <strong>${escape(x.title)}</strong>
  ${x.desc?`<span class="line">${escape(x.desc)}</span>`:""}
  <span class="flex desc"><span>${x.sources.map(s=>names[s]).join(" + ")}</span><span>${cats[x.topic]}</span><span>${when(x.age)} назад</span></span></button>
  <span class="score" aria-label="Рейтинг ${x.score}">${x.score}<i style="width:${x.score}%"></i></span>
  <button class="save" aria-pressed="${marked}" aria-label="${marked?"Убрать из закладок":"Сохранить"} ${escape(x.title)}" data-act="mark" data-n="${i}">${marked?"★":"☆"}</button></div>
  ${open?scoreDetail(x):""}</div>`;
 }).join("")||`<div class="empty">${tab==="saved"&&!book.length?"Нажмите ☆ в ленте, чтобы сохранить карточку.":"Нет подходящих карточек. Попробуйте другой запрос или сбросьте фильтры."}<div><button data-act="home">К ленте</button></div></div>`;
 $(attr("more")).hidden=items.length<=limit;
 const trends=cats.slice(1).map((name,i)=>[name,pool.filter(x=>x.topic===i+1).length]).sort((a,b)=>b[1]-a[1]);
 $("#aside").innerHTML=`<div><b>Темы в выборке</b>
 ${trends.map(([name,n])=>`<div class="flex space stats"><span>${name}</span><b>${n}</b></div><div class="track"><i style="width:${100*n/(pool.length||1)}%"></i></div>`).join("")}
 <div class="meta">До фильтра по теме</div></div>
 <div><div class="sep"></div><b>Источники ленты</b>
 ${Object.entries(names).map(([id,label])=>{
  const st=data.status[id],state=st?({ok:"обновлён",error:"нет данных",cache:"кеш",stale:"сбой, кеш"})[st.state]:"демо";
  return `<div class="flex space stats"><b>${label}</b><span>${data.rows.filter(r=>r.src===id).length} · ${state}</span></div>${st?.at?`<div>${new Date(st.at*1000).toLocaleString("ru")}</div>`:""}`;
 }).join("")}</div>`;
}
function changed(){opened="";limit=6;draw()}
$("#query").addEventListener("input",changed);
for(const id of ["#src","#period","#sort"])$(id).addEventListener("change",changed);
root.addEventListener("click",ev=>{
 const btn=ev.target.closest("[data-act]");if(!btn)return;
 const a=btn.dataset.act,n=Number(btn.dataset.n);
 if(["home","saved","cross"].includes(a)){tab=a;reset()}
 if(a==="topic"){category=n;opened="";limit=6}
 if(a==="reset")reset();
 if(a==="hide")opened="";
 if(a==="hero")opened=opened==="hero"?"":"hero";
 if(a==="more")limit+=10;
 if(a==="detail")opened=opened===items[n].key?"":items[n].key;
 if(a==="theme")save("light",root.classList.toggle("light"));
 if(a==="mark"){
  const x=items[n], list=saved(),pos=list.findIndex(v=>v.key===x.key);
  if(pos<0)list.unshift({key:x.key,rows:x.rows});else list.splice(pos,1);
  save(libraryKey(),list);
 }
 if(a==="check"){
  const ok=checks();$("#report").textContent=`Проверки алгоритма: ${ok.filter(Boolean).length} из ${ok.length}.`+
    (ok.every(Boolean)?"":" Ошибки: "+ok.map((x,i)=>x?null:i+1).filter(Boolean).join(", "));
  return;
 }
 if(a==="demo"){data=demo(Math.floor(Date.now()/1000));tab="home";note="";reset()}
 if(a==="live"){refresh();return}
 draw();
 if(!btn.isConnected)$(attr(a)+(Number.isInteger(n)?`[data-n="${n}"]`:""))?.focus({preventScroll:true});
});
if(typeof ResizeObserver!=="undefined")new ResizeObserver(paint).observe(root);
draw();
async function refresh(){
 if(busy)return;
 busy=true;$(attr("live")).disabled=true;$(attr("demo")).disabled=true;
 note="Загружаем данные…";draw();
 try{
  const res=await fetch("/api/feed",{headers:{"X-Pulse":"1"},signal:AbortSignal.timeout(24000)});
  if(!res.ok)throw Error("HTTP "+res.status);
  const batch=await res.json();
  if(!batch.rows.length)throw Error("Нет доступных источников");
  data=batch;tab="home";reset();
  note=Object.values(data.status).some(s=>s.state==="stale"||s.state==="error")?"Часть источников недоступна. Проверьте статусы.":"Кеш до 5 минут";
 }catch(e){note="Обновление не удалось. Сохранена текущая лента. "+e.message}
 finally{busy=false;$(attr("live")).disabled=false;$(attr("demo")).disabled=false;draw()}
}
})();
</script>
</body>
</html>'''

if __name__ == '__main__':
    if '--test' in sys.argv:
        test()
    else:
        with ThreadingHTTPServer((HOST,PORT), Handler) as server:
            print('PULSE  http://'+ADDRESS+'   Ctrl+C to exit')
            if '--no-browser' not in sys.argv:
                webbrowser.open('http://'+ADDRESS)
            try:
                server.serve_forever()
            except KeyboardInterrupt:
                pass
