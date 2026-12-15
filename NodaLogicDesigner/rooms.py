"""Room connections, tasks, devices, and object transport."""
from __future__ import annotations

# Keep each socket separately while retaining active_connections[room][user]
# for integrations that address a user by email.
_room_sessions = {}


def _room_sockets(room_uid):
    sessions = _room_sessions.get(room_uid, {})
    result = [(info['user'], ws) for ws, info in list(sessions.items())]
    known = {id(ws) for _, ws in result}
    # Compatibility with integrations that populate active_connections directly.
    result.extend((user, ws) for user, ws in list(active_connections.get(room_uid, {}).items())
                  if user and id(ws) not in known)
    return result


def _delivery_sockets(room_uid):
    sessions = _room_sessions.get(room_uid, {})
    authenticated_users = {info['user'] for info in sessions.values() if info['authenticated']}
    return [(user, ws) for user, ws in _room_sockets(room_uid)
            if not (user in authenticated_users and ws in sessions
                    and not sessions[ws]['authenticated'])]


def _register_room_socket(room_uid, user, ws, authenticated, android_id, device_model):
    sessions = _room_sessions.setdefault(room_uid, {})
    sessions[ws] = {
        'user': user, 'authenticated': authenticated,
        'android_id': android_id or '', 'device_model': device_model or '',
        'connected_at': datetime.now(timezone.utc).isoformat(),
    }
    current = active_connections[room_uid].get(user)
    current_info = sessions.get(current, {})
    if current is None or authenticated or not current_info.get('authenticated'):
        active_connections[room_uid][user] = ws


def _remove_room_socket(room_uid, user, ws):
    sessions = _room_sessions.get(room_uid, {})
    sessions.pop(ws, None)
    if not sessions:
        _room_sessions.pop(room_uid, None)
    connections = active_connections.get(room_uid, {})
    if connections.get(user) is ws:
        candidates = [(candidate, info) for candidate, info in sessions.items() if info['user'] == user]
        if candidates:
            connections[user] = max(candidates, key=lambda item: bool(item[1]['authenticated']))[0]
        else:
            connections.pop(user, None)


def get_connected_users(room_uid):
    """Returns a list of all connected users in the room."""
    users = []
    for username, ws in _room_sockets(room_uid):
        info = _room_sessions.get(room_uid, {}).get(ws, {})
        users.append({
            'user': username,
            'email': username,
            'device_model': info.get('device_model', ''),
            'connection_time': info.get('connected_at') or datetime.now(timezone.utc).isoformat(),
            'status': 'connected'
        })
    return users


def handle_websocket(ws, room_uid):
    with app.app_context():
        room = Room.query.filter_by(uid=room_uid).first()
    if room and (room.transport or 'websocket') != 'websocket':
        try:
            _safe_ws_send(ws, json.dumps({'error': 'This room uses FCM transport'}), context='wrong room transport')
        except Exception:
            pass
        try:
            _safe_ws_close(ws, context='wrong room transport')
        except Exception:
            pass
        return

    print(f"New connection for room {room_uid}")
    user = None
    android_id = None
    device_model = None
    
    try:

        auth_header = ws.environ.get('HTTP_AUTHORIZATION')
        auth_success=False
        if auth_header and auth_header.startswith('Basic '):
             try:
                 credentials = base64.b64decode(auth_header[6:]).decode('utf-8')
                 username, password = credentials.split(':', 1)
                
                
                 with app.app_context():
                     user_obj = db.session.execute(
                         select(User).where(User.email == username)
                     ).scalar_one_or_none()
                    
                     if not user_obj or not check_password_hash(user_obj.password, password):
                         _safe_ws_close(ws, code=4001)
                         return
                       
                     
                     user = user_obj.email
                     auth_success=True

                     #android_id = ws.environ.get('HTTP_ANDROID_ID')
                     #device_model = ws.environ.get('HTTP_DEVICE_MODEL')

                     query = parse_qs(ws.environ.get('QUERY_STRING', ''))
                     android_id = query.get('android_id', [None])[0]
                     device_model = query.get('device_model', [None])[0]

                     if android_id:
                        with app.app_context():
                            device = UserDevice.query.filter_by(user_id=user_obj.id, android_id=android_id).first()
                            if not device:
                                device = UserDevice(
                                    user_id=user_obj.id,
                                    android_id=android_id,
                                    device_model=device_model or "Unknown"
                                )
                                db.session.add(device)
                            else:
                                device.device_model = device_model or device.device_model
                                device.last_connected = datetime.now(timezone.utc)
                            db.session.commit()   

                     print(f"Authenticated user: {user}")
                   
             except Exception as e:
                 print(f"Auth error: {str(e)}")
                 _safe_ws_close(ws, code=4001)
                 return
        else:
             
             #ws.close(code=4001)
             #return    
             pass

        
        init_message = ws.receive()
        if not init_message:
            return
            
        try:
            data = json.loads(init_message)
            if data.get('type') != 'connection':
                raise ValueError("First message must be connection type")

            requested_user = data.get('user')
            # For authenticated sockets, keep the DB/API identity as the delivery/ack key.
            # Otherwise WS ack and HTTP /api/room/<room_uid>/objects ack may use
            # different users (for example display name vs email) and the same room
            # object will be delivered again forever.
            if not (auth_success and user):
                user = requested_user

            if not user:
                raise ValueError("User not specified")

            _register_room_socket(room_uid, user, ws, auth_success, android_id, device_model)
            print(f"User {user} connected to room {room_uid}")
            user_connected_message = {
                'type': 'user_connected', 'user': user,
                'timestamp': datetime.now(timezone.utc).isoformat(),
            }
            for conn_user, conn_ws in _room_sockets(room_uid):
                if not _safe_ws_send(conn_ws, json.dumps(user_connected_message), context='room user_connected'):
                    _remove_room_socket(room_uid, conn_user, conn_ws)
            
            
            is_debug_room = False
            room_name = ""
            with app.app_context():
                room = Room.query.filter_by(uid=room_uid).first()
                if room:
                    is_debug_room = ('debug' in room.name.lower() or room.name == 'Debug room')
                    room_name = room.name
            
            
            room_info = {
                'type': 'room_info',
                'is_debug_room': is_debug_room,
                'room_name': room_name,
                'room_uid': room_uid,
                'message': f'Connection to the room  "{room_name}" has been established'
            }
            if not _safe_ws_send(ws, json.dumps(room_info), context='room info'):
                return
            
            
            if is_debug_room:
                debug_message = {
                    'type': 'debug_connected',
                    'timestamp': datetime.now(timezone.utc).isoformat(),
                    'user': user,
                    'message': f'The user {user}  has connected to the debug room.'
                }
                
                
                for conn_user, conn_ws in _room_sockets(room_uid):
                    if not _safe_ws_send(conn_ws, json.dumps(debug_message), context='room debug_connected'):
                        _remove_room_socket(room_uid, conn_user, conn_ws)
            
            
            if not is_debug_room and auth_success:
                send_tasks_update(room_uid)
                send_nodes_update(room_uid, user)
            
            
            while True:
                message = ws.receive()
                if message is None:
                    break
                    
                try:
                    data = json.loads(message)
                    if not remote_ui.receive(ws, room_uid, user, android_id, device_model, auth_success, data):
                        handle_ws_command(room_uid, user, data, auth_success, ws=ws)
                except json.JSONDecodeError:
                    print(f"Invalid JSON from {user}")
                    _safe_ws_send(ws, json.dumps({'error': 'Invalid JSON format'}), context='room invalid json')
                
                #time.sleep(0.1)    

        except (ValueError, json.JSONDecodeError) as e:
            print(f"Connection error: {str(e)}")
            _safe_ws_send(ws, json.dumps({'error': str(e)}), context='room connection error')
            
    except WebSocketError as e:
        print(f"WebSocket error: {str(e)}")
    except Exception as e:
        # A broken realtime channel must never escape into gevent's WSGI loop.
        print(f"WebSocket handler error suppressed: {type(e).__name__}: {e}")
    finally:
        remote_ui.disconnect(ws)
        
        if user:
            was_registered = ws in _room_sessions.get(room_uid, {})
            _remove_room_socket(room_uid, user, ws)
            
            user_disconnected_message = {
                'type': 'user_disconnected',
                'user': user,
                'timestamp': datetime.now(timezone.utc).isoformat()
            }
            
            if was_registered:
                for conn_user, conn_ws in _room_sockets(room_uid):
                    if not _safe_ws_send(conn_ws, json.dumps(user_disconnected_message), context='room user_disconnected'):
                        _remove_room_socket(room_uid, conn_user, conn_ws)

        _safe_ws_close(ws, context='room finally')
        print(f"Connection closed for {user} in room {room_uid}")


def send_nodes_update(room_uid, user_id=None):
    """Sends objects to room clients, excluding those already confirmed"""
    with app.app_context():
        query = RoomObjects.query.filter_by(room_uid=room_uid)
        
        objects = query.order_by(RoomObjects.created_at.desc()).all()
        
        if room_uid in active_connections:
            for user, ws in _delivery_sockets(room_uid):
                
                if not user:
                    continue
                
                if user_id and user != user_id:
                    continue
                    
                objects_data = []
                for obj in objects:
                    
                    if user in (obj.acknowledged_by or []):
                        continue
                        
                    objects_data.append({
                        'id': obj.id,
                        'object_id': obj.id,  
                        'config_uid': obj.config_uid,
                        'class_name': obj.class_name,
                        'objects': obj.objects_data,
                        'created_at': obj.created_at.isoformat()
                    })
                
                if objects_data:
                    if not _safe_ws_send(ws, json.dumps({
                        'type': 'nodes_update',
                        'objects': objects_data
                    }), context='room nodes_update'):
                        _remove_room_socket(room_uid, user, ws)
                        print(f"Removed dead connection for {user}")


def send_tasks_update(room_uid):
    """Sends a task update to all clients in the room"""
    with app.app_context():  
        with SqliteDict(TASKS_DB_PATH) as tasks_db:
            tasks = tasks_db.get(room_uid, [])
            active_tasks = [t for t in tasks if not t.get('_done') and not t.get('_blocked')]
            
            if room_uid in active_connections:
                for user, ws in _delivery_sockets(room_uid):
                    if not _safe_ws_send(ws, json.dumps({
                        'type': 'tasks_update',
                        'data': active_tasks
                    }), context='room tasks_update'):
                        _remove_room_socket(room_uid, user, ws)
                        print(f"Removed dead connection for {user}")


def add_tasks(room_uid):
    if not request.is_json:
        abort(400, description="Request must be JSON")
    
    tasks = request.json
    if not isinstance(tasks, list):
        abort(400, description="Tasks should be an array")
    
    with SqliteDict(TASKS_DB_PATH) as tasks_db:
        room_tasks = tasks_db.get(room_uid, [])
        
       
        for task in tasks:
            if not isinstance(task, dict):
                continue
                
            if 'uid' not in task:
                task['uid'] = str(uuid.uuid4())
            task['_created'] = datetime.now(timezone.utc).isoformat()
            room_tasks.append(task)
        
        tasks_db[room_uid] = room_tasks
        tasks_db.commit()
        
        # Sending an update via websocket
        active_tasks = [t for t in room_tasks if not t.get('_done') and not t.get('_blocked')]
        send_tasks_update(room_uid)
    
    return jsonify({"status": "success", "count": len(tasks)})


def get_available_task(room_uid):
    with SqliteDict(TASKS_DB_PATH) as tasks_db:
        room_tasks = tasks_db.get(room_uid, [])
        
        # Find the first available task
        for i, task in enumerate(room_tasks):
            if not task.get('_done') and not task.get('_blocked'):
                # Mark as blocked
                room_tasks[i]['_blocked'] = True
                room_tasks[i]['_blocked_at'] = datetime.now(timezone.utc).isoformat()
                tasks_db[room_uid] = room_tasks
                tasks_db.commit()
                
                # Sending an update via websocket
                active_tasks = [t for t in room_tasks if not t.get('_done') and not t.get('_blocked')]
                send_tasks_update(room_uid)
                
                return jsonify(task)
    
    return jsonify({"status": "no_tasks_available"}), 404


def complete_task(room_uid, task_uid):
    with SqliteDict(TASKS_DB_PATH) as tasks_db:
        room_tasks = tasks_db.get(room_uid, [])
        
        for i, task in enumerate(room_tasks):
            if task.get('uid') == task_uid:
                room_tasks[i]['_done'] = True
                room_tasks[i]['_completed_at'] = datetime.now(timezone.utc).isoformat()
                tasks_db[room_uid] = room_tasks
                tasks_db.commit()
                
                # Sending an update via websocket
                active_tasks = [t for t in room_tasks if not t.get('_done') and not t.get('_blocked')]
                send_tasks_update(room_uid)
                
                return jsonify({"status": "success"})
    
    return jsonify({"status": "task_not_found"}), 404


def clear_completed_tasks(room_uid):
    with SqliteDict(TASKS_DB_PATH) as tasks_db:
        room_tasks = tasks_db.get(room_uid, [])
        
        # We leave only unfinished tasks
        updated_tasks = [t for t in room_tasks if not t.get('_done')]
        tasks_db[room_uid] = updated_tasks
        tasks_db.commit()
        
        # Sending an update via websocket
        active_tasks = [t for t in updated_tasks if not t.get('_done') and not t.get('_blocked')]
        send_tasks_update(room_uid)
    
    return jsonify({"status": "success", "remaining": len(updated_tasks)})


def handle_room_objects(config_uid, class_name, room_uid,data):
    """Processing objects across the room"""

    if not isinstance(data, list):
        data = [data]

    room_objects = RoomObjects(
        room_uid=room_uid,
        config_uid=config_uid,
        class_name=class_name,
        objects_data=data,
        expires_at=datetime.now(timezone.utc),
        acknowledged_by=[]
    )
    db.session.add(room_objects)
    db.session.commit()

    room = Room.query.filter_by(uid=room_uid).first()
    transport = (getattr(room, 'transport', 'websocket') or 'websocket').strip().lower()

    push_result = None
    if transport == 'fcm':
        push_result = notify_room_transport(room_uid, config_uid=config_uid, class_name=class_name, object_id=room_objects.id)
    else:
        send_nodes_update(room_uid)

    delivery_ok = True
    delivery_error = ''
    if transport == 'fcm':
        delivery_ok = bool(isinstance(push_result, dict) and push_result.get('ok'))
        if not delivery_ok:
            delivery_error = str((push_result or {}).get('error') or 'FCM push failed')
            try:
                app.logger.warning(
                    'Room object queued, but FCM notification failed: room=%s object_id=%s error=%s result=%r',
                    room_uid,
                    room_objects.id,
                    delivery_error,
                    push_result,
                )
            except Exception:
                pass

    return jsonify({
        "ok": delivery_ok,
        "queued": True,
        "status": "objects_queued" if delivery_ok else "objects_queued_push_failed",
        "count": len(data),
        "room_uid": room_uid,
        "object_id": room_objects.id,
        "transport": transport,
        "push": push_result,
        "delivery_error": delivery_error,
        "message": "Objects sent to room for client processing"
    }), 202


def send_objects_update(room_uid, config_uid, class_name, objects_data):
    """Sends an object update to all clients of the room"""
    if room_uid in active_connections:
        message = {
            'type': 'objects_create',
            'config_uid': config_uid,
            'class_name': class_name,
            'objects': objects_data,
            'timestamp': datetime.now(timezone.utc).isoformat()
        }
        
        for user, ws in _delivery_sockets(room_uid):
            if not _safe_ws_send(ws, json.dumps(message), context='room objects_create'):
                _remove_room_socket(room_uid, user, ws)
                print(f"Removed dead connection for {user}")


def notify_room_transport(room_uid, title='Receiving nodes', body='New nodes is available', data_payload=None, config_uid=None, class_name=None, object_id=None):
    room = Room.query.filter_by(uid=room_uid).first()
    if not room:
        return {'ok': False, 'error': 'room not found'}
    transport = (room.transport or 'websocket').strip().lower()
    if transport != 'fcm':
        send_nodes_update(room_uid)
        return {'ok': True, 'transport': 'websocket'}

    devices = RoomDevice.query.filter_by(room_uid=room_uid, push_channel='fcm').all()
    tokens = [d.fcm_token for d in devices if (d.fcm_token or '').strip()]

    if not tokens:
        return {
            'ok': False,
            'error': 'no FCM tokens registered for room',
            'room_uid': room_uid,
            'device_count': len(devices),
            'token_count': 0,
        }

    payload = dict(data_payload or {})
    payload.setdefault('type', 'room_objects_available')
    payload.setdefault('room_uid', room_uid)
    if config_uid:
        payload.setdefault('config_uid', config_uid)
    if class_name:
        payload.setdefault('class_name', class_name)
    if object_id is not None:
        payload.setdefault('object_id', str(object_id))
    api_base = (request.url_root.rstrip('/') if request else '')
    if api_base:
        download_url = f"{api_base}/api/room/{room_uid}/objects"
        params = []
        if config_uid:
            params.append(f"config_uid={config_uid}")
        if class_name:
            params.append(f"class_name={class_name}")
        if object_id is not None:
            params.append(f"object_id={object_id}")
        if params:
            download_url += '?' + '&'.join(params)
        payload.setdefault('download_url', download_url)

    result = _send_fcm_to_tokens(tokens, title, body, payload, data_only=True)
    if isinstance(result, dict):
        result.setdefault('room_uid', room_uid)
        result.setdefault('device_count', len(devices))
        result.setdefault('token_count', len(tokens))
    return result


def register_room_device(room_uid):
    room = Room.query.filter_by(uid=room_uid).first_or_404()
    data = request.get_json(silent=True) or {}
    api_user = getattr(g, 'api_user', None)

    device_uid = (data.get('device_uid') or data.get('uid') or data.get('android_id') or '').strip()
    if not device_uid:
        return jsonify({'error': 'device_uid is required'}), 400

    push_channel = (data.get('push_channel') or room.transport or 'websocket').strip().lower()
    if push_channel not in ('websocket', 'fcm'):
        push_channel = room.transport or 'websocket'

    fcm_token = (data.get('fcm_token') or data.get('token') or '').strip()
    android_id = (data.get('android_id') or device_uid).strip()
    device_model = (data.get('device_model') or '').strip()
    user_key = (data.get('user_key') or (api_user.email if api_user else '') or '').strip()

    room_device = RoomDevice.query.filter_by(room_uid=room_uid, device_uid=device_uid).first()
    existing_fcm_token = ((room_device.fcm_token if room_device else '') or '').strip()
    if push_channel == 'fcm' and not fcm_token and not existing_fcm_token:
        return jsonify({
            'ok': False,
            'error': 'fcm_token is required for an FCM room',
            'room_uid': room_uid,
            'device_uid': device_uid,
            'push_channel': push_channel,
        }), 400

    if not room_device:
        room_device = RoomDevice(room_uid=room_uid, device_uid=device_uid)
        db.session.add(room_device)

    room_device.user_id = api_user.id if api_user else None
    room_device.user_key = user_key
    room_device.push_channel = push_channel
    if fcm_token:
        room_device.fcm_token = fcm_token
    room_device.android_id = android_id
    room_device.device_model = device_model
    room_device.extra_json = data
    room_device.last_seen = datetime.now(timezone.utc)

    if api_user:
        user_device = UserDevice.query.filter_by(user_id=api_user.id, android_id=android_id).first()
        if not user_device:
            user_device = UserDevice(
                user_id=api_user.id,
                device_uid=device_uid,
                android_id=android_id,
                device_model=device_model or 'Unknown',
                token=fcm_token,
                extra_json=data,
                last_connected=datetime.now(timezone.utc)
            )
            db.session.add(user_device)
        else:
            user_device.device_uid = device_uid
            user_device.device_model = device_model or user_device.device_model
            user_device.last_connected = datetime.now(timezone.utc)
            user_device.extra_json = data
            if fcm_token:
                user_device.token = fcm_token

    db.session.commit()

    return jsonify({
        'ok': True,
        'room_uid': room_uid,
        'device_uid': device_uid,
        'transport': room.transport or 'websocket',
        'push_channel': push_channel,
        'has_fcm_token': bool((room_device.fcm_token or '').strip()),
        'fcm_token_length': len((room_device.fcm_token or '').strip()),
    })


def push_room_message(room_uid):
    room = Room.query.filter_by(uid=room_uid).first_or_404()
    data = request.get_json(silent=True) or {}
    title = data.get('title') or 'Room message'
    body = data.get('body') or data.get('message') or 'New message'
    payload = data.get('data') if isinstance(data.get('data'), dict) else {}
    result = notify_room_transport(room_uid, title=title, body=body, data_payload=payload)
    return jsonify({
        'ok': bool(isinstance(result, dict) and result.get('ok')),
        'room_uid': room_uid,
        'transport': room.transport or 'websocket',
        'result': result,
    })


def get_room_objects(room_uid):
    """Get objects for the room"""
    config_uid = request.args.get('config_uid')
    class_name = request.args.get('class_name')
    since = request.args.get('since')
    object_id = request.args.get('object_id')

    query = RoomObjects.query.filter_by(room_uid=room_uid)

    if object_id:
        try:
            query = query.filter(RoomObjects.id == int(object_id))
        except Exception:
            pass
    if config_uid:
        query = query.filter_by(config_uid=config_uid)
    if class_name:
        query = query.filter_by(class_name=class_name)
    if since:
        try:
            since_date = datetime.fromisoformat(since.replace('Z', '+00:00'))
            query = query.filter(RoomObjects.created_at > since_date)
        except ValueError:
            pass

    api_user = getattr(g, 'api_user', None)
    ack_user = api_user.email if api_user else None

    objects = query.order_by(RoomObjects.created_at.desc()).all()

    if ack_user:
        objects = [o for o in objects if ack_user not in (o.acknowledged_by or [])]

    objects_data = []
    for obj in objects:
        objects_data.append({
            'id': obj.id,
            'object_id': obj.id,
            'config_uid': obj.config_uid,
            'class_name': obj.class_name,
            'objects': obj.objects_data,
            'created_at': obj.created_at.isoformat(),
            'expires_at': obj.expires_at.isoformat() if obj.expires_at else None
        })

    return jsonify(objects_data)


def acknowledge_room_objects(room_uid):
    Room.query.filter_by(uid=room_uid).first_or_404()

    data = request.get_json(silent=True) or {}
    object_ids = data.get('object_ids', [])

    if not isinstance(object_ids, list):
        return jsonify({
            'ok': False,
            'error': 'object_ids must be a list'
        }), 400

    api_user = getattr(g, 'api_user', None)
    if not api_user:
        return jsonify({
            'ok': False,
            'error': 'Unauthorized'
        }), 401

    ack_user = api_user.email

    updated_ids = []
    not_found_ids = []

    for obj_id in object_ids:
        try:
            obj_id_int = int(obj_id)
        except Exception:
            not_found_ids.append(obj_id)
            continue

        room_object = db.session.get(RoomObjects, obj_id_int)
        if not room_object or room_object.room_uid != room_uid:
            not_found_ids.append(obj_id)
            continue

        acknowledged = set(room_object.acknowledged_by or [])
        acknowledged.add(ack_user)
        room_object.acknowledged_by = list(acknowledged)
        updated_ids.append(obj_id_int)

    db.session.commit()

    return jsonify({
        'ok': True,
        'room_uid': room_uid,
        'acknowledged_by': ack_user,
        'updated_object_ids': updated_ids,
        'not_found_object_ids': not_found_ids
    })


def cleanup_room_objects(room_uid):
    """Delete old objects in the room"""
    older_than = request.args.get('older_than')
    
    if not older_than:
        return jsonify({"error": "Parameter 'older_than' is required"}), 400
    
    try:
        cutoff_date = datetime.fromisoformat(older_than.replace('Z', '+00:00'))
        
        # Delete objects older than the specified date
        deleted_count = RoomObjects.query.filter(
            RoomObjects.room_uid == room_uid,
            RoomObjects.created_at < cutoff_date
        ).delete()
        
        db.session.commit()
        
        return jsonify({
            "status": "success",
            "deleted_count": deleted_count,
            "cutoff_date": cutoff_date.isoformat()
        })
        
    except ValueError:
        return jsonify({"error": "Invalid date format. Use ISO format"}), 400


def get_task(room_uid, task_uid):
    with SqliteDict(TASKS_DB_PATH) as tasks_db:
        tasks = tasks_db.get(room_uid, [])
        for i, task in enumerate(tasks):
            if task.get('uid') == task_uid:
                if task.get('_blocked'):
                    return jsonify({
                        'status': 'error',
                        'message': 'Task already blocked'
                    }), 400
                
                
                tasks[i]['_blocked'] = True
                tasks[i]['_blocked_at'] = datetime.now().isoformat()
                tasks_db[room_uid] = tasks
                tasks_db.commit()
                
                
                send_tasks_update(room_uid)
                
                return jsonify({
                    'status': 'success',
                    'task': task
                })
    
    return jsonify({'status': 'error', 'message': 'Task not found'}), 404


def handle_ws_command(room_uid, user, data, auth_success, ws=None):
    command = data.get('type')
    # Replies go to the requesting socket, even when the same user has several.
    ws = ws or active_connections.get(room_uid, {}).get(user)
    
    if not (command == "debug" or command == "get_users"):
        if not auth_success==True:
            return


    if command == 'get_task':
        # Task reservation logic
        with app.app_context():  
            with SqliteDict(TASKS_DB_PATH) as tasks_db:
                tasks = tasks_db.get(room_uid, [])
                for task in tasks:
                    if task.get('uid') == data.get('task_uid') and not task.get('_blocked'):
                        task['_blocked'] = True
                        task['_blocked_by'] = user
                        task['_blocked_at'] = datetime.now().isoformat()
                        tasks_db[room_uid] = tasks
                        tasks_db.commit()
                        
                        if ws and not _safe_ws_send(ws, json.dumps({
                            'type': 'task_assigned',
                            'task': task
                        }), context='task assigned'):
                            _remove_room_socket(room_uid, user, ws)
                        send_tasks_update(room_uid)
                        return
                        
                # If the task is not found
                if ws and not _safe_ws_send(ws, json.dumps({
                    'type': 'error',
                    'message': 'Task not available'
                }), context='task unavailable'):
                    _remove_room_socket(room_uid, user, ws)
    elif command == 'get_users':
        # Send a list of all connected users
        users_list = get_connected_users(room_uid)
        if ws and not _safe_ws_send(ws, json.dumps({
            'type': 'users_update',
            'users': users_list
        }), context='users update'):
            _remove_room_socket(room_uid, user, ws)
    elif command == 'acknowledge_objects':
        # The client confirms receipt of the objects
        object_ids = data.get('object_ids', [])
        
        with app.app_context():
            for obj_id in object_ids:
                room_object = db.session.get(RoomObjects, obj_id)
                if room_object and room_object.room_uid == room_uid:
                    # Add the user to the list of confirmed users
                    acknowledged = set(room_object.acknowledged_by or [])
                    acknowledged.add(user)
                    room_object.acknowledged_by = list(acknowledged)

                   
                                
            db.session.commit()
            
            # Send confirmation to the client
            if ws and not _safe_ws_send(ws, json.dumps({
                'type': 'acknowledgment_confirmed',
                'object_ids': object_ids
            }), context='acknowledgment confirmed'):
                _remove_room_socket(room_uid, user, ws)
    elif command == 'remote_method_response':
        # Processing the response from the remote method
        request_id = data.get('request_id')
        result_data = data.get('data', {})
        error = data.get('error')
        
        # Save the result for the corresponding query
        if request_id in pending_responses:
            pending_responses[request_id]['completed'] = True
            pending_responses[request_id]['result'] = result_data
            pending_responses[request_id]['error'] = error
    
    elif command == 'get_objects':
       # Client requests objects. This is the WebSocket equivalent of
       # GET /api/room/<room_uid>/objects and can be used as a recovery pull
       # when a previous nodes_update frame was missed.
        config_uid = data.get('config_uid')
        class_name = data.get('class_name')
        since = data.get('since')
        object_id = data.get('object_id') or data.get('id')
        
        with app.app_context():
            query = RoomObjects.query.filter_by(room_uid=room_uid)

            if object_id:
                try:
                    query = query.filter(RoomObjects.id == int(object_id))
                except Exception:
                    pass
            if config_uid:
                query = query.filter_by(config_uid=config_uid)
            if class_name:
                query = query.filter_by(class_name=class_name)
            if since:
                try:
                    since_date = datetime.fromisoformat(str(since).replace('Z', '+00:00'))
                    query = query.filter(RoomObjects.created_at > since_date)
                except ValueError:
                    pass
            
            objects = query.order_by(RoomObjects.created_at.desc()).all()

            # РќР• РѕС‚РґР°С‘Рј РєР»РёРµРЅС‚Сѓ С‚Рѕ, С‡С‚Рѕ РѕРЅ СѓР¶Рµ ack-РЅСѓР»
            objects = [o for o in objects if user not in (o.acknowledged_by or [])]
            
            if ws:
                objects_data = []
                for obj in objects:
                    objects_data.append({
                        'id': obj.id,
                        'object_id': obj.id,
                        'config_uid': obj.config_uid,
                        'class_name': obj.class_name,
                        'objects': obj.objects_data,
                        'created_at': obj.created_at.isoformat(),
                        'expires_at': obj.expires_at.isoformat() if obj.expires_at else None
                    })
                
                if not _safe_ws_send(ws, json.dumps({
                    'type': 'objects_response',
                    'objects': objects_data
                }), context='objects response'):
                    _remove_room_socket(room_uid, user, ws)
    elif command == 'debug':
        description = data.get("description")
        node_id = data.get("node_id")
        node_data = data.get("node_data")
        
        # Send a debug message to all connected clients
        if room_uid in active_connections:
            debug_message = {
                'type': 'debug',
                'timestamp': datetime.now(timezone.utc).isoformat(),
                'description': description,
                'node_id': node_id,
                'node_data': node_data,
                'user': user
            }
            
            for conn_user, conn_ws in _room_sockets(room_uid):
                if not _safe_ws_send(conn_ws, json.dumps(debug_message), context='room debug'):
                    _remove_room_socket(room_uid, conn_user, conn_ws)


_RUNTIME_DEPENDENCIES = ('Room', 'RoomDevice', 'RoomObjects', 'SqliteDict', 'TASKS_DB_PATH', 'User', 'UserDevice', 'WebSocketError', '_safe_ws_close', '_safe_ws_send', '_send_fcm_to_tokens', 'abort', 'active_connections', 'app', 'base64', 'check_password_hash', 'datetime', 'db', 'g', 'json', 'jsonify', 'parse_qs', 'pending_responses', 'remote_ui', 'request', 'select', 'timezone', 'uuid')
_EXPORTED_NAMES = ('get_connected_users', 'handle_websocket', 'send_nodes_update', 'send_tasks_update', 'add_tasks', 'get_available_task', 'complete_task', 'clear_completed_tasks', 'handle_room_objects', 'send_objects_update', 'notify_room_transport', 'register_room_device', 'push_room_message', 'get_room_objects', 'acknowledge_room_objects', 'cleanup_room_objects', 'get_task', 'handle_ws_command')

def exports():
    """Return the original public names for existing runtime integrations."""
    return {name: globals()[name] for name in _EXPORTED_NAMES}

def bind(context):
    """Bind shared runtime objects without creating a second application state."""
    # nodes.register_in_config_rooms_many discovers these via the handler's
    # module, so keep its existing integration available after extraction.
    dependencies = _RUNTIME_DEPENDENCIES + ('Configuration', 'RoomAlias')
    missing = [name for name in dependencies if name not in context]
    if missing:
        raise RuntimeError("Missing rooms dependencies: " + ", ".join(missing))
    globals().update({name: context[name] for name in dependencies})

def register(app, api_auth_required, login_required):
    """Register routes with their existing endpoints and authentication."""
    globals()["add_tasks"] = api_auth_required(globals()["add_tasks"])
    app.route('/api/room/<room_uid>/tasks', methods=['POST'])(globals()["add_tasks"])
    globals()["get_available_task"] = api_auth_required(globals()["get_available_task"])
    app.route('/api/room/<room_uid>/tasks/available', methods=['GET'])(globals()["get_available_task"])
    globals()["complete_task"] = api_auth_required(globals()["complete_task"])
    app.route('/api/room/<room_uid>/tasks/<task_uid>/complete', methods=['POST'])(globals()["complete_task"])
    globals()["clear_completed_tasks"] = api_auth_required(globals()["clear_completed_tasks"])
    app.route('/api/room/<room_uid>/tasks/completed', methods=['DELETE'])(globals()["clear_completed_tasks"])
    globals()["register_room_device"] = api_auth_required(globals()["register_room_device"])
    app.route('/api/room/<room_uid>/register-device', methods=['POST'])(globals()["register_room_device"])
    globals()["push_room_message"] = api_auth_required(globals()["push_room_message"])
    app.route('/api/room/<room_uid>/messages', methods=['POST'])(globals()["push_room_message"])
    globals()["get_room_objects"] = api_auth_required(globals()["get_room_objects"])
    app.route('/api/room/<room_uid>/objects', methods=['GET'])(globals()["get_room_objects"])
    globals()["acknowledge_room_objects"] = api_auth_required(globals()["acknowledge_room_objects"])
    app.route('/api/room/<room_uid>/objects/ack', methods=['POST'])(globals()["acknowledge_room_objects"])
    globals()["cleanup_room_objects"] = api_auth_required(globals()["cleanup_room_objects"])
    app.route('/api/room/<room_uid>/objects', methods=['DELETE'])(globals()["cleanup_room_objects"])
    globals()["get_task"] = api_auth_required(globals()["get_task"])
    app.route('/api/room/<room_uid>/task/<task_uid>', methods=['GET'])(globals()["get_task"])
    return exports()
