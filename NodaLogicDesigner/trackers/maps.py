"""Read-only map UI. Uses actual nodes; no duplicate coordinate database."""
from datetime import datetime, date, time, timedelta, timezone
from zoneinfo import ZoneInfo
import math
from flask import abort, request, render_template, make_response, current_app
from flask_login import login_required, current_user
from . import bp, _host, _owner, store

COLORS=['#2563eb','#0d9488','#7c3aed','#c2410c','#be185d','#4d7c0f','#0369a1']

def moment(value):
    try:
        t=datetime.fromisoformat(str(value).replace('Z','+00:00'))
        if t.tzinfo is None: return None
        return t.astimezone(timezone.utc)
    except (ValueError,TypeError,OverflowError): return None

def fix_time(d): return moment(d.get('fix_at')) or moment(d.get('at'))

def coords(d):
    try:
        lat=float(d['latitude']); lon=float(d['longitude'])
        if math.isfinite(lat) and math.isfinite(lon) and -90<=lat<=90 and -180<=lon<=180:
            return [lat,lon]
    except (ValueError,TypeError,KeyError,OverflowError): pass
    return None

def period(args, default_zone='Europe/Moscow'):
    zone_name=args.get('zone') or default_zone
    try: zone=ZoneInfo(zone_name)
    except (KeyError,ValueError,TypeError): raise ValueError('Некорректный часовой пояс')
    today=datetime.now(zone).date()
    try:
        a=date.fromisoformat(args.get('start') or today.isoformat()); b=date.fromisoformat(args.get('end') or today.isoformat())
        if a>b: raise ValueError()
        lo=datetime.combine(a,time.min,zone).astimezone(timezone.utc)
        hi=datetime.combine(b+timedelta(days=1),time.min,zone).astimezone(timezone.utc)
    except (ValueError,OverflowError): raise ValueError('Укажите корректные даты: начало не позднее окончания')
    mode=args.get('mode','history')
    if mode not in ('current','history'): mode='history'
    return dict(zone=zone_name,start=a.isoformat(),end=b.isoformat(),lo=lo,hi=hi,mode=mode)

def marker(d, color, kind, title, uid):
    p=coords(d)
    return dict(type='point',kind=kind,id=uid,latitude=p[0],longitude=p[1],color=color,text=title,
        label=title,fix_at=str(d.get('fix_at') or d.get('at') or ''),accuracy=d.get('accuracy'),provider=str(d.get('provider') or ''),received_at=str(d.get('received_at') or ''))

def make_objects(events, jobs, p):
    """One latest valid point per device, or sorted history with per-device lines."""
    grouped={}; attempts={}; objects=[]; total=0; failed=0
    for d in events:
        # Never connect two devices, even if they have the same engineer.
        tr=str(d.get('tracker_id') or '').strip(); eng=str(d.get('engineer_id') or '').strip()
        key=('tracker:'+tr+'|'+eng) if tr else ('engineer:'+eng)
        if not tr and not eng: continue
        at=moment(d.get('at')) or fix_time(d)
        if at is None: continue
        if p['mode']=='history' and not p['lo']<=at<p['hi'] and not (fix_time(d) and p['lo']<=fix_time(d)<p['hi']): continue
        if d.get('event') in ('track','track_unavailable') and (key not in attempts or at>attempts[key][0]): attempts[key]=(at,d)
        fix=fix_time(d); pos=coords(d)
        if not pos or not fix or d.get('event')=='track_unavailable':
            if d.get('event')=='track_unavailable': failed+=1
            continue
        if p['mode']=='history' and not p['lo']<=fix<p['hi']: continue
        total+=1
        # Keep only the newest point in current mode; historical mode retains the selected period.
        if p['mode']=='current':
            if key not in grouped or fix>=grouped[key][0][0]: grouped[key]=[(fix,d)]
        else: grouped.setdefault(key,[]).append((fix,d))
    for i,(key,rows) in enumerate(sorted(grouped.items())):
        rows.sort(key=lambda item:(item[0],str(item[1].get('_id') or '')))
        color=COLORS[i%len(COLORS)]; t,d=rows[-1]; title=str(d.get('tracker_name') or d.get('engineer_name') or key)
        eng=d.get('engineer_name'); title+=(' · '+str(eng)) if eng and eng!=title else ''
        if p['mode']=='history':
            if len(rows)>1: objects.append(dict(type='polyline',points=[coords(v) for _,v in rows],color=color,label=title))
            for k,(_,v) in enumerate(rows): objects.append(marker(v,color,'sample',title,key+':'+str(k)))
        else:
            failed_last=key in attempts and attempts[key][1].get('event')=='track_unavailable' and attempts[key][0]>=t
            old=(datetime.now(timezone.utc)-t).total_seconds()>1800
            color='#64748b' if old or failed_last else ('#d97706' if d.get('gps_status')=='low_accuracy' else '#16a34a')
            m=marker(d,color,'latest',title,key); m['label']+=(' · устарела' if old else '')+(' · последний замер неудачен' if failed_last else ''); objects.append(m)
    for d in jobs:
        if not coords(d): continue
        uid=str(d.get('_id') or ''); title='Заявка '+str(d.get('number') or '')+' · '+str(d.get('farm') or '')
        objects.append(marker(d,'#2563eb','job',title,'job:'+uid))
        try: radius=float(d.get('radius_m') or 150)
        except (ValueError,TypeError): radius=150
        if math.isfinite(radius) and 0<radius<=100000:
            objects.append(dict(type='circle',latitude=coords(d)[0],longitude=coords(d)[1],radius=radius,color='#2563eb'))
    return objects,dict(points=total,trackers=len(grouped),failed=failed)

def _read_nodes(cfg, name):
    """Enforce platform ACL and RLS on the current session, not on tracker tokens."""
    import nodes
    h=_host()
    if not h['user_can_access_class'](current_user,cfg.uid,name): return
    if not any(x.name==name and x.has_storage for x in cfg.classes): return
    tokens=nodes.set_runtime_context(cfg.uid,h['_build_runtime_parsed_config'](cfg),system_user=h['_system_user_payload'](current_user))
    try:
        cls=h['_load_server_handlers_ns'](cfg.uid,cfg).get(name)
        if not isinstance(cls,type) or not issubclass(cls,nodes.Node): return
        for d in cls.iter_all_data(cfg.uid,page_size=1000):
            uid=str(d.get('_id') or '').split('$')[-1]
            if h['user_can_access_node'](current_user,cfg.uid,name,uid,d): yield d
    finally: nodes.reset_runtime_context(tokens)

def _render(events, jobs, p, title, devices=None, selected='', diagnostic=False, error=''):
    objects,stats=make_objects(events,jobs,p)
    if diagnostic:
        # Explicit test coordinates are independent of real employee data.
        objects=[dict(type='polyline',points=[[55.75,37.60],[55.76,37.63],[55.77,37.66]],color='#7c3aed',label='Тестовая линия')]+[dict(type='point',kind='sample',id='test'+str(i),latitude=lat,longitude=lon,color='#7c3aed',text='Тестовая точка '+str(i+1),label='Демонстрационные координаты') for i,(lat,lon) in enumerate([[55.75,37.60],[55.76,37.63],[55.77,37.66]])]
        stats=dict(points=3,trackers=0,failed=0)
    rsp=make_response(render_template('trackers_map.html',objects=objects,stats=stats,p=p,title=title,devices=devices,selected=selected,diagnostic=diagnostic,error=error))
    rsp.headers['Cache-Control']='no-store';rsp.headers['Referrer-Policy']='strict-origin-when-cross-origin'
    return rsp

def _period_or_default(zone='Europe/Moscow'):
    try:return period(request.args,zone),''
    except ValueError as exc:return period({},zone),str(exc)

@bp.get('/client/trackers/map')
@login_required
def tracker_map():
    owner=_owner();h=_host()
    with store() as c: devices=[dict(x) for x in c.execute('SELECT id,name,config_uid,class_name,zone FROM devices WHERE owner=? ORDER BY name',(owner,)) if h['user_can_access_config'](current_user,x['config_uid'])]
    selected=request.args.get('device',''); chosen=[d for d in devices if not selected or d['id']==selected]
    if selected and not chosen:abort(404)
    p,error=_period_or_default(chosen[0]['zone'] if len(chosen)==1 else 'Europe/Moscow')
    diag=request.args.get('diagnostic')=='1';targets={}
    for d in chosen:targets.setdefault((d['config_uid'],d['class_name']),set()).add(d['id'])
    def events():
        if diag or error:return
        for (uid,cl),ids in targets.items():
            cfg=h['Configuration'].query.filter_by(uid=uid,user_id=owner).first()
            if cfg and h['user_can_access_config'](current_user,uid):
                for d in _read_nodes(cfg,cl):
                    if str(d.get('tracker_id') or '') in ids:yield d
    return _render(events(),[],p,'Карта трекеров',devices,selected,diag,error)

@bp.get('/client/trackers/map/config/<config_uid>')
@login_required
def config_map(config_uid):
    h=_host();cfg=h['Configuration'].query.filter_by(uid=config_uid).first()
    if not cfg or not h['user_can_access_config'](current_user,config_uid) or not h['user_can_access_class'](current_user,config_uid,'VisitEvent') or not (h['user_can_access_class'](current_user,config_uid,'ManagerHome') or h['user_can_access_class'](current_user,config_uid,'EngineerHome')):abort(403)
    p,error=_period_or_default();diag=request.args.get('diagnostic')=='1'
    return _render([] if diag or error else _read_nodes(cfg,'VisitEvent'),[] if diag or error else _read_nodes(cfg,'ServiceRequest'),p,'Карта сервисных выездов',diagnostic=diag,error=error)
