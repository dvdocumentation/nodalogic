"""Optional standalone tracker ingress and tenant-scoped registry."""
import hashlib, hmac, io, ipaddress, json, math, os, re, secrets, sqlite3, time, uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo
from flask import Blueprint, abort, current_app, g, jsonify, render_template, request, redirect, url_for, session, send_file, make_response
from flask_login import current_user, login_required

bp = Blueprint('trackers', __name__, template_folder='templates')
SCHEMA = '''CREATE TABLE IF NOT EXISTS devices (
 id TEXT PRIMARY KEY, owner INTEGER NOT NULL, name TEXT NOT NULL, config_uid TEXT NOT NULL, class_name TEXT NOT NULL, engineer INTEGER NOT NULL,
 enabled INTEGER NOT NULL DEFAULT 0, start TEXT NOT NULL, end TEXT NOT NULL, zone TEXT NOT NULL, days TEXT NOT NULL,
 interval_s INTEGER NOT NULL, timeout_s INTEGER NOT NULL, accuracy REAL NOT NULL, revision INTEGER NOT NULL DEFAULT 1,
 pairing_hash TEXT, pairing_until INTEGER, token_hash TEXT UNIQUE, android_id TEXT, paired_at INTEGER, last_seen INTEGER, last_event TEXT, pending INTEGER DEFAULT 0);
 CREATE TABLE IF NOT EXISTS receipts(device_id TEXT NOT NULL, event_id TEXT NOT NULL, digest TEXT NOT NULL, node_id TEXT NOT NULL, PRIMARY KEY(device_id,event_id));'''

def _hash(s): return hashlib.sha256(s.encode()).hexdigest()
def _now(): return datetime.now(timezone.utc).isoformat(timespec='milliseconds')
def _host(): return current_app.extensions['trackers_host']
def _path(): return Path(current_app.instance_path) / 'trackers.sqlite3'
@contextmanager
def store(write=False):
    p=_path(); p.parent.mkdir(parents=True,exist_ok=True)
    conn=sqlite3.connect(p, timeout=15); conn.row_factory=sqlite3.Row
    try:
        conn.execute('PRAGMA busy_timeout=15000'); conn.executescript(SCHEMA)
        if write: conn.execute('BEGIN IMMEDIATE')
        yield conn; conn.commit()
    except BaseException:
        conn.rollback(); raise
    finally: conn.close()

def init_app(app, host):
    app.extensions['trackers_host']=host
    app.register_blueprint(bp)
    @app.context_processor
    def tracker_menu(): return {'trackers_available':True}

def _owner():
    if not current_user.is_authenticated or not (current_user.can_designer or current_user.can_manage_servers): abort(403)
    return int(_host()['_system_owner_id_for_user'](current_user))
def _record(conn, device, owner=None):
    row=conn.execute('SELECT * FROM devices WHERE id=?',(device,)).fetchone()
    if not row or (owner is not None and row['owner']!=owner): abort(404)
    return row

def _management_record(conn, device, owner):
    row = _record(conn, device, owner)
    if not _host()['user_can_access_config'](current_user, row['config_uid']): abort(404)
    return row

def _csrf():
    if not session.get('tracker_csrf'): session['tracker_csrf']=secrets.token_urlsafe(32)
    if request.method=='POST' and not hmac.compare_digest(str(session['tracker_csrf']),request.form.get('csrf','')): abort(403)
    return session['tracker_csrf']
def _target(owner, config_uid, class_name, engineer):
    h=_host(); cfg=h['Configuration'].query.filter_by(uid=config_uid,user_id=owner).first()
    if not cfg or getattr(cfg,'is_system',False): raise ValueError('Конфигурация недоступна')
    cl=next((x for x in cfg.classes if x.name==class_name and x.has_storage and not x.name.startswith('_')),None)
    if not cl: raise ValueError('Класс должен иметь хранилище')
    actor=h['db'].session.get(h['User'],engineer)
    if not h['_user_in_owner_scope'](actor,owner) or not h['user_can_access_class'](actor,config_uid,class_name): raise ValueError('Пользователь не имеет доступа к классу')
    return cfg,actor

def _settings(form):
    name=form.get('name','').strip(); start=form.get('start','08:00'); end=form.get('end','18:00'); zone=form.get('zone','Europe/Moscow').strip()
    days=','.join(str(d) for d in range(1,8) if str(d) in form.getlist('days'))
    if not name or len(name)>120 or not re.fullmatch(r'(?:[01]\d|2[0-3]):[0-5]\d',start) or not re.fullmatch(r'(?:[01]\d|2[0-3]):[0-5]\d',end) or start==end or not days: raise ValueError('Укажите имя, дни и непустой интервал времени')
    ZoneInfo(zone); interval=int(form.get('interval_s',900)); timeout=int(form.get('timeout_s',120)); accuracy=float(form.get('accuracy',20))
    if not 60<=interval<=86400 or not 5<=timeout<=min(120,interval-1) or not 1<=accuracy<=1000: raise ValueError('Проверьте интервал, таймаут и точность')
    return (name,int(form.get('enabled')=='on'),start,end,zone,days,interval,timeout,accuracy)

def _lan_http_host(host):
    host = (host or '').lower().rstrip('.')
    if host in ('localhost', '127.0.0.1', '::1'): return False
    try:
        ip = ipaddress.ip_address(host)
        return isinstance(ip, ipaddress.IPv4Address) and any(ip in ipaddress.ip_network(n) for n in ('10.0.0.0/8','172.16.0.0/12','192.168.0.0/16'))
    except ValueError:
        return bool(re.fullmatch(r'[a-z0-9](?:[a-z0-9-]*[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]*[a-z0-9])?)*', host)) and ('.' not in host or host.endswith(('.lan','.local','.home.arpa')))

def _pairing_base_url():
    base = str(_host()['_current_public_base_url']() or '').strip().rstrip('/')
    # Local installs sometimes still have the compiled-in cloud default.
    # Honor an explicitly configured public URL and reverse proxy first.
    if not os.environ.get('NODA_PUBLIC_URL') and not request.headers.get('X-Forwarded-Host') and not request.headers.get('X-Forwarded-Proto'):
        local=str(request.url_root or '').rstrip('/')
        if _lan_http_host(urlsplit(local).hostname): base=local
    u = urlsplit(base)
    if not u.hostname or u.username is not None or u.password is not None or u.query or u.fragment or any(c.isspace() for c in base):
        raise ValueError('Не удалось определить адрес сервера')
    if u.scheme == 'https': return base
    if u.scheme == 'http' and _lan_http_host(u.hostname): return base
    raise ValueError('Для внешнего сервера необходим HTTPS. Для локального откройте веб-клиент по LAN-адресу, доступному телефону (не localhost).')

def _tracker_api_url(base):
    # Use the same /client/trackers prefix as the already reachable registry.
    # Respect a path prefix when NodaLogic is deployed in a subdirectory.
    path=url_for('trackers.pair_client',device='__DEVICE__').split('/__DEVICE__/pair',1)[0]
    prefix=request.script_root.rstrip('/')
    if prefix and urlsplit(base).path.rstrip('/').endswith(prefix) and path.startswith(prefix+'/'):
        path=path[len(prefix):]
    return base.rstrip('/')+path

def _config(r): return {k:r[k] for k in ('id','name','enabled','start','end','zone','days','interval_s','timeout_s','accuracy','revision')}

def _view(error=None, qr=None, api_url=None):
    owner=_owner(); h=_host(); cfgs=[c for c in h['Configuration'].query.filter_by(user_id=owner).all() if not getattr(c,'is_system',False) and h['user_can_access_config'](current_user,c.uid)]
    users=h['db'].session.execute(h['_owner_scope_users_query'](owner)).scalars().all()
    with store() as c: rows=[dict(r) for r in c.execute('SELECT * FROM devices WHERE owner=? ORDER BY name',(owner,)) if h['user_can_access_config'](current_user,r['config_uid'])]
    for r in rows:
        for k in ('token_hash','pairing_hash'): r.pop(k,None)
        r['last_seen_text']=datetime.fromtimestamp(r['last_seen'],timezone.utc).isoformat(timespec='seconds') if r['last_seen'] else '—'
    targets=[{'value':c.uid+'|'+cl.name,'label':c.name+' / '+cl.name} for c in cfgs for cl in c.classes if cl.has_storage and not cl.name.startswith('_')]
    response=make_response(render_template('trackers_page.html',rows=rows,targets=targets,users=users,csrf=_csrf(),error=error,qr=qr,api_url=api_url))
    response.headers['Cache-Control']='no-store'; return response

@bp.route('/client/trackers',methods=['GET','POST'])
@login_required
def page():
    owner=_owner(); _csrf()
    if request.method=='GET': return _view()
    f=request.form; action=f.get('action'); device=f.get('id'); qr=None; api_url=None
    try:
        with store(True) as c:
            if action=='create':
                cfg,cl=f.get('target','').split('|',1); engineer=int(f['engineer'])
                if not _host()['user_can_access_config'](current_user,cfg): abort(403)
                _target(owner,cfg,cl,engineer)
                data=_settings(f); device=str(uuid.uuid4())
                c.execute('INSERT INTO devices(id,owner,config_uid,class_name,engineer,name,enabled,start,end,zone,days,interval_s,timeout_s,accuracy) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)',(device,owner,cfg,cl,engineer,*data))
            elif action=='save':
                r=_management_record(c,device,owner); data=_settings(f)
                c.execute('UPDATE devices SET name=?,enabled=?,start=?,end=?,zone=?,days=?,interval_s=?,timeout_s=?,accuracy=?,revision=revision+1 WHERE id=?',(*data,device))
            elif action=='pair':
                r=_management_record(c,device,owner)
                if r['token_hash']: raise ValueError('Устройство уже привязано. Для замены отзовите ключ после выгрузки очереди.')
                base=_pairing_base_url()
                import qrcode, base64
                key=secrets.token_urlsafe(32); c.execute('UPDATE devices SET pairing_hash=?,pairing_until=? WHERE id=?',(_hash(key),int(time.time())+600,device))
                api_url=_tracker_api_url(base)
                payload=json.dumps({'type':'nodalogic.tracker.v1','url':base,'api_url':api_url,'device_id':device,'pairing_key':key},separators=(',',':'))
                buf=io.BytesIO(); qrcode.make(payload).save(buf,format='PNG'); qr=base64.b64encode(buf.getvalue()).decode()
            elif action=='revoke':
                _management_record(c,device,owner); c.execute('UPDATE devices SET token_hash=NULL,pairing_hash=NULL,pairing_until=NULL,android_id=NULL,paired_at=NULL,enabled=0,revision=revision+1 WHERE id=?',(device,))
            elif action=='delete':
                _management_record(c,device,owner)
                c.execute('DELETE FROM receipts WHERE device_id=?',(device,))
                c.execute('DELETE FROM devices WHERE id=? AND owner=?',(device,owner))
            else: abort(400)
    except (ValueError,KeyError,TypeError,ImportError) as e: return _view(error=str(e)),400
    if qr: return _view(qr=qr,api_url=api_url)
    return redirect(url_for('trackers.page'))

def _json():
    if request.content_length is None or request.content_length>16384: abort(413)
    v=request.get_json(silent=True)
    if not isinstance(v,dict): abort(400)
    return v

def _token():
    v=request.headers.get('Authorization','')
    return v[7:] if v.startswith('Bearer ') and 40<=len(v[7:])<=150 else ''

def _auth(c, device):
    r=_record(c,device); token=_token()
    if not token or not r['token_hash'] or not hmac.compare_digest(r['token_hash'],_hash(token)): abort(401)
    return r

@bp.post('/client/trackers/api/v1/<device>/pair', endpoint='pair_client')
@bp.post('/api/trackers/v1/<device>/pair')
def pair(device):
    d=_json(); key=d.get('pairing_key'); android=d.get('android_id'); token=d.get('device_token')
    if not all(isinstance(v,str) for v in (key,android,token)) or not re.fullmatch(r'[A-Za-z0-9_-]{43,100}',token) or not re.fullmatch(r'[0-9a-fA-F]{1,32}',android) or len(key)>100: abort(400)
    with store(True) as c:
        r=_record(c,device); digest=_hash(token)
        if r['token_hash']:
            if not hmac.compare_digest(r['token_hash'],digest) or r['android_id']!=android: abort(409)
        else:
            if not r['pairing_hash'] or (r['pairing_until'] or 0)<time.time() or not hmac.compare_digest(r['pairing_hash'],_hash(key)): abort(401)
            c.execute('UPDATE devices SET token_hash=?,android_id=?,paired_at=?,pairing_hash=NULL,pairing_until=NULL WHERE id=?',(digest,android,int(time.time()),device))
        c.execute('UPDATE devices SET last_seen=? WHERE id=?',(int(time.time()),device)); result=_config(_record(c,device))
    return jsonify(ok=True,config=result)

@bp.post('/client/trackers/api/v1/<device>/sync')
@bp.post('/api/trackers/v1/<device>/sync')
def sync(device):
    d=_json(); pending=d.get('pending',0)
    if type(pending)!=int or not 0<=pending<=100000000: abort(400)
    with store(True) as c:
        r=_auth(c,device); c.execute('UPDATE devices SET last_seen=?,pending=? WHERE id=?',(int(time.time()),pending,device)); result=_config(r)
        try: _target(r['owner'],r['config_uid'],r['class_name'],r['engineer'])
        except ValueError as e: result.update(enabled=0,warning=str(e))
    return jsonify(ok=True,config=result)

def _iso(v):
    if not isinstance(v,str) or len(v)>40: raise ValueError('timestamp')
    t=datetime.fromisoformat(v.replace('Z','+00:00'))
    if t.tzinfo is None: raise ValueError('timezone required')
    return t.astimezone(timezone.utc).isoformat(timespec='milliseconds')

def _number(v,low,high):
    if type(v) not in (int,float) or not math.isfinite(v) or not low<=v<=high: raise ValueError('number out of range')
    return v

def _event(d):
    event_id=str(uuid.UUID(d['id'])); status=d['gps_status']; sample=_iso(d['sample_at']); at=_iso(d['at']); elapsed=_number(d['sample_seconds'],0,180)
    if status not in ('ok','low_accuracy','unavailable'): raise ValueError('gps_status')
    result={'_date':at[:10],'event':'track_unavailable' if status=='unavailable' else 'track','at':at,'sample_at':sample,'sample_seconds':elapsed,'gps_status':status,'request_id':''}
    if status!='unavailable':
        provider=d.get('provider');
        if not isinstance(provider,str) or not provider or len(provider)>50: raise ValueError('provider')
        result.update(latitude=_number(d['latitude'],-90,90),longitude=_number(d['longitude'],-180,180),accuracy=_number(d['accuracy'],0,100000),provider=provider,fix_at=_iso(d['fix_at']))
    else: result.update(latitude=None,longitude=None,accuracy=None,provider='',fix_at='')
    return event_id,result

def _write_node(r,event_id,data):
    import nodes
    h=_host(); cfg,actor=_target(r['owner'],r['config_uid'],r['class_name'],r['engineer']); g.api_user=actor
    user=h['_system_user_payload'](actor)
    if not user.get('_id'): raise ValueError('Системный пользователь не синхронизирован')
    data=dict(data,engineer_id=user['_id'],engineer_name=actor.config_display_name or actor.email,tracker_id=r['id'],tracker_name=r['name'])
    uid=str(uuid.uuid5(uuid.NAMESPACE_URL,'nodalogic:tracker:'+r['id']+':'+event_id))
    tokens=nodes.set_runtime_context(cfg.uid,h['_build_runtime_parsed_config'](cfg),system_user=user)
    try:
        cls=h['_load_server_handlers_ns'](cfg.uid,cfg).get(r['class_name'])
        if not isinstance(cls,type) or not issubclass(cls,nodes.Node): raise ValueError('Нет серверного класса')
        if not h['user_can_access_node'](actor,cfg.uid,r['class_name'],uid,data): raise ValueError('RLS запрещает запись')
        existing=cls.get(uid,cfg.uid)
        if existing and not h['_api_node_is_empty_placeholder'](existing):
            old=existing.get_data()
            if any(old.get(k)!=v for k,v in data.items() if k not in ('engineer_name','tracker_name')): raise ValueError('Конфликт идентификатора события')
        else:
            node=existing or cls(uid,cfg.uid)
            try: node.update_data(dict(data,received_at=_now()))
            except nodes.AcceptRejected:
                node.delete()
                raise
        h['update_node_rls_index_global'](cfg.uid,r['class_name'],uid,(cls.get(uid,cfg.uid)).get_data())
        return cfg.uid,r['class_name'],uid
    finally: nodes.reset_runtime_context(tokens)

@bp.post('/client/trackers/api/v1/<device>/events')
@bp.post('/api/trackers/v1/<device>/events')
def events(device):
    d=_json()
    try: event_id,data=_event(d)
    except (ValueError,TypeError,KeyError,AttributeError): return jsonify(ok=False,error='invalid event'),422
    digest=_hash(json.dumps(data,sort_keys=True,separators=(',',':')))
    try:
        with store(True) as c:
            r=_auth(c,device)
            receipt=c.execute('SELECT * FROM receipts WHERE device_id=? AND event_id=?',(device,event_id)).fetchone()
            if receipt:
                if receipt['digest']!=digest: return jsonify(ok=False,error='event conflict'),409
                return jsonify(ok=True,ack=event_id,node_id=receipt['node_id'])
            cfg,cl,uid=_write_node(r,event_id,data)
            c.execute('INSERT INTO receipts VALUES(?,?,?,?)',(device,event_id,digest,uid)); c.execute('UPDATE devices SET last_seen=?,last_event=? WHERE id=?',(int(time.time()),_now(),device))
        try: _host()['broadcast_node_change'](cfg,cl,uid,'created')
        except Exception: current_app.logger.exception('Tracker broadcast failed')
        return jsonify(ok=True,ack=event_id,node_id=uid)
    except ValueError as e: return jsonify(ok=False,error=str(e)),409
    except Exception:
        from werkzeug.exceptions import HTTPException
        import sys
        if isinstance(sys.exc_info()[1],HTTPException): raise
        current_app.logger.exception('Tracker node write failed'); return jsonify(ok=False,error='node write failed; event retained'),503

@bp.get('/api/trackers/v1/health')
@bp.get('/client/trackers/api/v1/health')
def health():
    return jsonify(ok=True,service='nodalogic.trackers',protocol=1)

@bp.errorhandler(404)
def tracker_not_found(error):
    if request.endpoint in ('trackers.pair','trackers.pair_client','trackers.sync','trackers.events'):
        return jsonify(ok=False,error='device_not_found'),404
    return error

# Register read-only maps before the blueprint is registered by init_app().
from . import maps
