"""Messaging, group delivery, and node discussions."""
from __future__ import annotations

def _node_discussion_existing_thread_ref(node_id: str) -> str:
    """Return the thread_ref already used by clients for this raw node, if known."""
    node_id = str(node_id or '').strip()
    if not node_id:
        return ''

    def _pick(payload):
        if not isinstance(payload, dict):
            return ''
        for key in ('thread_ref', 'download_url', 'raw_node_url', 'node_url'):
            value = str(payload.get(key) or '').strip()
            if '/api/raw-node/' in value:
                return value
        return ''

    try:
        rows = NodeDiscussionMessage.query.filter_by(node_id=node_id).order_by(
            NodeDiscussionMessage.created_at.desc(),
            NodeDiscussionMessage.id.desc(),
        ).limit(50).all()
        for msg in rows:
            ref = _pick(msg.payload_json if isinstance(msg.payload_json, dict) else {})
            if ref:
                return ref
    except Exception:
        pass

    try:
        rows = OutgoingMessageLog.query.filter(
            OutgoingMessageLog.target_type.in_(('user', 'group'))
        ).order_by(OutgoingMessageLog.created_at.desc(), OutgoingMessageLog.id.desc()).limit(500).all()
        for msg in rows:
            payload = msg.payload_json if isinstance(msg.payload_json, dict) else {}
            if not (
                _extract_node_discussion_node_id(payload) == node_id
                or _node_discussion_payload_matches_node(payload, node_id)
                or _node_delivery_payload_matches_node(payload, node_id)
            ):
                continue
            ref = _pick(payload)
            if ref:
                return ref
    except Exception:
        pass

    return ''


def _node_discussion_thread_ref(node_id: str, preferred: str = '') -> str:
    """Build a client-compatible raw-node thread_ref.

    Prefer an existing thread_ref from discussion history to avoid http/https
    mismatches on Android clients that key chats by exact thread_ref string.
    """
    preferred = str(preferred or '').strip()
    if '/api/raw-node/' in preferred:
        return preferred
    existing = _node_discussion_existing_thread_ref(node_id)
    if existing:
        return existing
    return _raw_node_public_url(_current_public_base_url(), node_id)


def _save_raw_node_local(node_id: str, payload: dict, owner_user_id=None, content_type='node'):
    obj = db.session.execute(
        select(RawNode).where(RawNode.node_id == str(node_id))
    ).scalar_one_or_none()

    now = datetime.now(timezone.utc)

    if obj is None:
        obj = RawNode(
            node_id=str(node_id),
            payload_json=payload,
            content_type=content_type,
            owner_user_id=owner_user_id,
            created_at=now,
            updated_at=now,
        )
        db.session.add(obj)
    else:
        obj.payload_json = payload
        obj.content_type = content_type
        obj.updated_at = now
        if owner_user_id is not None:
            obj.owner_user_id = owner_user_id

    db.session.commit()
    try:
        for _u in (
            _raw_node_public_url(_current_public_base_url(), node_id),
            f"/api/raw-node/{node_id}",
            f"raw-node/{node_id}",
        ):
            _runtime_cache_invalidate(_u)
    except Exception:
        pass
    return obj


def _node_discussion_group_id(class_name, node_id):
    class_name = str(class_name or '').strip()
    node_id = str(node_id or '').strip()
    return f"node:{class_name}:{node_id}"


def _ensure_node_discussion_group(class_name, node_id, title=None, members=None):
    group_id = _node_discussion_group_id(class_name, node_id)
    group = MessageGroup.query.filter_by(group_id=group_id).first()

    if group is None:
        group = MessageGroup(
            group_id=group_id,
            title=title or f"{class_name}:{node_id}",
            created_by=_normalize_user_key(getattr(getattr(g, 'api_user', None), 'email', None)) or None,
        )
        db.session.add(group)
        db.session.flush()

    current_user_key = _normalize_user_key(getattr(getattr(g, 'api_user', None), 'email', None))
    all_members = _normalize_member_user_keys(members, include_user_key=current_user_key)

    existing = {
        m.user_key.lower()
        for m in MessageGroupMember.query.filter_by(group_id=group_id).all()
    }

    for user_key in all_members:
        if user_key.lower() not in existing:
            db.session.add(MessageGroupMember(group_id=group_id, user_key=user_key))

    group.updated_at = datetime.now(timezone.utc)
    db.session.commit()
    return group


def api_node_discussion_messages(class_name, node_id):
    group_id = _node_discussion_group_id(class_name, node_id)

    group = MessageGroup.query.filter_by(group_id=group_id).first()
    if not group:
        return jsonify({
            'ok': True,
            'group_id': group_id,
            'class_name': class_name,
            'node_id': node_id,
            'count': 0,
            'messages': [],
        }), 200

    limit = request.args.get('limit', 1000)
    before = request.args.get('before')

    payload, status = _get_group_messages_history_impl(group_id, limit=limit, before=before)

    if status == 200 and payload.get('ok'):
        messages = []
        for m in payload.get('messages', []):
            data = m.get('data') if isinstance(m.get('data'), dict) else {}

            messages.append({
                'client_message_id': m.get('client_message_id'),
                'sender_user': m.get('sender_user'),
                'sender_display_name': m.get('sender_display_name'),
                'created_at': m.get('created_at'),
                'text': data.get('text') if data.get('text') is not None else m.get('text'),
                'image': data.get('image'),
                'image_url': data.get('image_url'),
                'data': data,
            })

        payload.update({
            'class_name': class_name,
            'node_id': node_id,
            'messages': messages,
            'count': len(messages),
        })

    return jsonify(payload), status


def api_post_node_discussion_message(class_name, node_id):
    data = request.get_json(silent=True) or {}

    group = _ensure_node_discussion_group(
        class_name,
        node_id,
        title=data.get('title') or f"{class_name}:{node_id}",
        members=data.get('members'),
    )

    # Sender identity is always taken from the authenticated API user/session.
    # Do not trust sender_user from JSON; otherwise one client can spoof another.
    sender_user = _get_sender_user(None)
    sender_display_name = _get_sender_display_name(sender_user)

    text = data.get('text')
    image = data.get('image')
    image_url = data.get('image_url')

    payload = {
        'type': 'node_discussion_message',
        'class_name': class_name,
        'node_id': node_id,
        'text': text or '',
    }

    if image is not None:
        payload['image'] = image
    if image_url is not None:
        payload['image_url'] = image_url
    if sender_display_name:
        payload['sender_display_name'] = sender_display_name

    extra = data.get('data')
    if isinstance(extra, dict):
        payload.update(extra)
        payload['type'] = 'node_discussion_message'
        payload['class_name'] = class_name
        payload['node_id'] = node_id
        payload['text'] = text or payload.get('text') or ''
    if sender_user:
        payload['sender_user'] = sender_user
    if sender_display_name:
        payload['sender_display_name'] = sender_display_name

    body = text or data.get('body') or data.get('message') or 'New message'
    title = data.get('title') or sender_display_name or group.title or 'Node discussion'

    result = send_message_to_group_global(
        group.group_id,
        title,
        body,
        payload,
        sender_user=sender_user,
    )

    return jsonify({
        'ok': bool(result.get('ok')),
        'group_id': group.group_id,
        'class_name': class_name,
        'node_id': node_id,
        'result': result,
    }), (200 if result.get('ok') else 400)


def _node_discussion_ref_candidates(node_id):
    node_id = str(node_id or '').strip()
    if not node_id:
        return set()
    candidates = {node_id}
    try:
        candidates.add(_raw_node_public_url(_current_public_base_url(), node_id))
    except Exception:
        pass
    candidates.add(f'/api/raw-node/{node_id}')
    candidates.add(f'raw-node/{node_id}')
    return {str(x).strip() for x in candidates if str(x or '').strip()}


def _node_discussion_value_matches_node(value, node_id):
    node_id = str(node_id or '').strip()
    value = str(value or '').strip()
    if not node_id or not value:
        return False
    if value == node_id:
        return True
    if value.rstrip('/').endswith('/' + node_id):
        return True
    if f'/api/raw-node/{node_id}' in value or f'raw-node/{node_id}' in value:
        return True
    return False


def _node_discussion_payload_matches_node(payload, node_id):
    if not isinstance(payload, dict):
        return False

    for key in ('node_id', 'node_uid', '_id', 'discussion_node_id', 'discussion_node_uid'):
        if _node_discussion_value_matches_node(payload.get(key), node_id):
            return True

    for key in ('thread_ref', 'download_url', 'node_url', 'raw_node_url'):
        if _node_discussion_value_matches_node(payload.get(key), node_id):
            return True

    # Some clients put nested data into a stringified JSON field.
    for key in ('payload', 'data'):
        nested = payload.get(key)
        if isinstance(nested, dict) and _node_discussion_payload_matches_node(nested, node_id):
            return True

    return False


def _node_discussion_debug(event, **fields):
    """Small stdout logger for node-discussion delivery/pending diagnostics.

    Enable on VPS with:
        export NODA_NODE_DISCUSSION_DEBUG=1
    """
    try:
        enabled = str(os.environ.get('NODA_NODE_DISCUSSION_DEBUG') or '').strip().lower() in {'1', 'true', 'yes', 'on'}
        try:
            enabled = enabled or bool(app.config.get('NODA_NODE_DISCUSSION_DEBUG'))
        except Exception:
            pass
        if not enabled:
            return

        safe = []
        for key, value in fields.items():
            key_s = str(key)
            if 'token' in key_s.lower():
                value = '<redacted>'
            elif isinstance(value, (dict, list, tuple)):
                try:
                    value = json.dumps(value, ensure_ascii=False, default=str)
                except Exception:
                    value = str(value)
            safe.append(f"{key_s}={value}")
        print('[node-discussion-debug] ' + str(event) + (' | ' + ' | '.join(safe) if safe else ''), flush=True)
    except Exception as e:
        try:
            print('[node-discussion-debug] logger_failed:', e, flush=True)
        except Exception:
            pass


def _node_discussion_response_timezone_name():
    """Timezone used only by GET /api/node-discussion/by-node/.../messages."""
    try:
        tz_arg = request.args.get('tz') or request.args.get('timezone')
        if tz_arg:
            return str(tz_arg).strip()
    except Exception:
        pass

    try:
        api_user = getattr(g, 'api_user', None)
        tz_name = getattr(api_user, 'timezone', None)
        if tz_name:
            return str(tz_name).strip()
    except Exception:
        pass

    try:
        g_user = getattr(g, 'user', None)
        tz_name = getattr(g_user, 'timezone', None)
        if tz_name:
            return str(tz_name).strip()
    except Exception:
        pass

    try:
        return str(app.config.get('USER_TIMEZONE') or 'Europe/Moscow').strip()
    except Exception:
        return 'Europe/Moscow'


def _node_discussion_parse_dt(value):
    if value in (None, ''):
        return None
    if isinstance(value, datetime):
        dt = value
    else:
        try:
            dt = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
        except Exception:
            return None
    if dt.tzinfo is None:
        # SQLite often returns timezone-aware columns as naive datetimes.
        # In this app those values are stored as UTC, so treat naive as UTC.
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _node_discussion_format_dt(value, tz_name=None):
    dt = _node_discussion_parse_dt(value)
    if dt is None:
        return value if value in (None, '') else str(value)
    tz_name = str(tz_name or _node_discussion_response_timezone_name() or 'Europe/Moscow').strip()
    try:
        tz = pytz.timezone(tz_name)
    except Exception:
        tz = pytz.timezone('Europe/Moscow')
    return dt.astimezone(tz).isoformat()


def _node_discussion_format_dt_utc(value):
    dt = _node_discussion_parse_dt(value)
    if dt is None:
        return value if value in (None, '') else str(value)
    return dt.isoformat().replace('+00:00', 'Z')


def _localize_node_discussion_message_times(message, tz_name=None):
    """Return a copy with local timestamps for by-node GET only.

    Backward compatible: existing fields such as created_at become local-time
    strings; additional *_utc fields preserve the original UTC value.
    """
    if not isinstance(message, dict):
        return message
    result = dict(message)
    for field in ('created_at', 'accepted_at', 'pushed_at', 'ack_at'):
        value = result.get(field)
        if value in (None, ''):
            continue
        result[field + '_utc'] = _node_discussion_format_dt_utc(value)
        result[field] = _node_discussion_format_dt(value, tz_name=tz_name)
    return result


def _node_discussion_group_matches_node(group_id, node_id):
    group_id = str(group_id or '').strip()
    node_id = str(node_id or '').strip()
    return bool(group_id and node_id and group_id.startswith('node:') and group_id.rstrip('/').endswith(':' + node_id))


def _node_discussion_text_from_msg(msg, payload=None):
    payload = payload if isinstance(payload, dict) else (msg.payload_json if isinstance(msg.payload_json, dict) else {})
    for key in ('text', 'message', 'body', 'caption'):
        value = payload.get(key)
        if value not in (None, ''):
            return value
    return msg.body or ''


def _serialize_node_discussion_message(msg):
    payload = msg.payload_json if isinstance(msg.payload_json, dict) else {}
    data = dict(payload)
    text_value = _node_discussion_text_from_msg(msg, payload)
    return {
        'id': msg.id,
        'client_message_id': msg.client_message_id,
        'target_type': msg.target_type,
        'target_id': msg.target_id,
        'sender_user': msg.sender_user,
        'sender_display_name': _resolve_sender_display_name(msg.sender_user, payload),
        'title': msg.title or '',
        'body': msg.body or '',
        'text': text_value,
        'image': payload.get('image'),
        'image_url': payload.get('image_url'),
        'thread_type': payload.get('thread_type'),
        'thread_ref': payload.get('thread_ref') or payload.get('download_url'),
        'node_id': payload.get('node_id') or payload.get('node_uid') or payload.get('_id'),
        'type': payload.get('type'),
        'data': data,
        'status': msg.status,
        'created_at': msg.created_at.isoformat() if msg.created_at else None,
        'accepted_at': msg.accepted_at.isoformat() if msg.accepted_at else None,
        'pushed_at': msg.pushed_at.isoformat() if msg.pushed_at else None,
        'ack_at': msg.ack_at.isoformat() if msg.ack_at else None,
        'last_error': msg.last_error,
    }


def _extract_node_discussion_node_id(payload):
    if not isinstance(payload, dict):
        return ''

    thread_type = str(payload.get('thread_type') or '').strip()
    msg_type = str(payload.get('type') or '').strip()

    # Strict enough not to capture ordinary type='node' payloads.
    if thread_type != 'node_discussion' and msg_type not in ('node_discussion_message', 'node_discussion'):
        return ''

    node_id = (
        payload.get('node_id')
        or payload.get('node_uid')
        or payload.get('_id')
        or payload.get('raw_node_id')
    )

    if not node_id:
        for key in ('thread_ref', 'raw_node_url', 'download_url', 'node_url'):
            value = str(payload.get(key) or '')
            if '/api/raw-node/' in value:
                node_id = value.rsplit('/api/raw-node/', 1)[-1].split('?', 1)[0].split('#', 1)[0]
                break

    return str(node_id or '').strip()


def _save_node_discussion_history_message(
    node_id,
    client_message_id,
    sender_user=None,
    sender_display_name='',
    target_type='user',
    target_id='',
    text='',
    image=None,
    image_url=None,
    payload=None,
    delivery_status='accepted',
):
    node_id = str(node_id or '').strip()
    client_message_id = str(client_message_id or '').strip()
    if not node_id or not client_message_id:
        return None

    try:
        msg = NodeDiscussionMessage.query.filter_by(client_message_id=client_message_id).first()
        if msg is None:
            msg = NodeDiscussionMessage(
                node_id=node_id,
                client_message_id=client_message_id,
                created_at=datetime.now(timezone.utc),
            )
            db.session.add(msg)

        msg.node_id = node_id
        msg.sender_user = str(sender_user or '').strip() or None
        msg.sender_display_name = str(sender_display_name or '')
        msg.target_type = str(target_type or 'user').strip() or 'user'
        msg.target_id = str(target_id or '').strip()
        msg.text = str(text or '')
        msg.image = image
        msg.image_url = image_url
        msg.payload_json = payload if isinstance(payload, dict) else {}
        msg.delivery_status = str(delivery_status or 'accepted')
        db.session.commit()
        try:
            broadcast_node_discussion_change(node_id, message=_serialize_node_discussion_history_message(msg), event='message')
        except Exception:
            pass
        return msg
    except Exception as e:
        db.session.rollback()
        print('Could not save node discussion history:', e)
        return None


def _update_node_discussion_delivery_status(client_message_id, delivery_status):
    client_message_id = str(client_message_id or '').strip()
    if not client_message_id:
        return None

    try:
        msg = NodeDiscussionMessage.query.filter_by(client_message_id=client_message_id).first()
        if not msg:
            return None
        msg.delivery_status = str(delivery_status or msg.delivery_status or 'accepted')
        db.session.commit()
        try:
            broadcast_node_discussion_change(msg.node_id, message=_serialize_node_discussion_history_message(msg), event='message')
        except Exception:
            pass
        return msg
    except Exception as e:
        db.session.rollback()
        print('Could not update node discussion delivery status:', e)
        return None


def _serialize_node_discussion_history_message(msg):
    payload = msg.payload_json if isinstance(msg.payload_json, dict) else {}
    text_value = msg.text or payload.get('text') or payload.get('message') or payload.get('body') or ''
    return {
        'id': msg.id,
        'client_message_id': msg.client_message_id,
        'target_type': msg.target_type,
        'target_id': msg.target_id,
        'sender_user': msg.sender_user,
        'sender_display_name': msg.sender_display_name or _resolve_sender_display_name(msg.sender_user, payload),
        'title': payload.get('title') or '',
        'body': payload.get('body') or '',
        'text': text_value,
        'image': msg.image or payload.get('image'),
        'image_url': msg.image_url or payload.get('image_url'),
        'thread_type': 'node_discussion',
        'thread_ref': payload.get('thread_ref') or payload.get('download_url') or payload.get('raw_node_url'),
        'node_id': msg.node_id,
        'type': payload.get('type') or 'node_discussion_message',
        'data': dict(payload),
        'status': msg.delivery_status,
        'delivery_status': msg.delivery_status,
        'created_at': msg.created_at.isoformat() if msg.created_at else None,
    }


def _maybe_save_node_discussion_history_from_payload(
    *,
    target_type,
    target_id,
    title='',
    body='',
    payload=None,
    sender_user=None,
    delivery_status='accepted',
):
    if not isinstance(payload, dict):
        return None

    node_id = _extract_node_discussion_node_id(payload)
    if not node_id:
        return None

    client_message_id = str(payload.get('_client_message_id') or payload.get('client_message_id') or '').strip()
    if not client_message_id:
        return None

    text = payload.get('text') or payload.get('message') or payload.get('body') or body or ''
    sender_display_name = str(payload.get('sender_display_name') or '').strip()

    return _save_node_discussion_history_message(
        node_id=node_id,
        client_message_id=client_message_id,
        sender_user=sender_user or payload.get('sender_user'),
        sender_display_name=sender_display_name,
        target_type=target_type,
        target_id=target_id,
        text=text,
        image=payload.get('image'),
        image_url=payload.get('image_url'),
        payload=payload,
        delivery_status=delivery_status,
    )


def _get_node_discussion_messages_by_node_id(node_id, viewer_user=None):
    node_id = str(node_id or '').strip()
    if not node_id:
        return []

    viewer_keys = _node_discussion_user_keys_for_user(viewer_user) if viewer_user is not None else []
    group_ids = _node_discussion_group_ids_for_user_keys(viewer_keys) if viewer_keys else set()

    def visible(row):
        if not viewer_keys:
            # Backward compatible internal use: no viewer means trusted server-side read.
            return True
        return _node_discussion_message_visible_to_user_keys(row, viewer_keys, group_ids=group_ids)

    messages = []
    seen_client_ids = set()

    try:
        history_rows = NodeDiscussionMessage.query.filter_by(node_id=node_id).order_by(
            NodeDiscussionMessage.created_at.asc(),
            NodeDiscussionMessage.id.asc(),
        ).all()
        for msg in history_rows:
            if msg.client_message_id:
                seen_client_ids.add(msg.client_message_id)
            if not visible(msg):
                continue
            messages.append(_serialize_node_discussion_history_message(msg))
    except Exception as e:
        print('Could not read node discussion history:', e)

    # Legacy fallback for messages that were written before node_discussion_message existed.
    # Query only rows related to the viewer by indexed columns. The previous
    # implementation scanned the whole outgoing_message_log table and inspected
    # every JSON payload, which could peg CPU on busy servers.
    try:
        if viewer_keys:
            rows = _query_outgoing_rows_for_user_keys(viewer_keys, group_ids=group_ids, limit=1000, ascending=True)
        else:
            rows = OutgoingMessageLog.query.filter(
                OutgoingMessageLog.target_type.in_(('user', 'group'))
            ).order_by(OutgoingMessageLog.created_at.asc(), OutgoingMessageLog.id.asc()).limit(1000).all()

        for msg in rows:
            if msg.client_message_id in seen_client_ids:
                continue
            payload = msg.payload_json if isinstance(msg.payload_json, dict) else {}
            if (
                _extract_node_discussion_node_id(payload) == node_id
                or _node_discussion_payload_matches_node(payload, node_id)
                or _node_discussion_group_matches_node(msg.target_id, node_id)
            ):
                if not visible(msg):
                    continue
                messages.append(_serialize_node_discussion_message(msg))
                if msg.client_message_id:
                    seen_client_ids.add(msg.client_message_id)
    except Exception as e:
        print('Could not read legacy node discussion history:', e)

    return messages


def _add_node_discussion_target(targets, target_type, target_id, group_id=None, user_key=None):
    target_type = str(target_type or '').strip()
    target_id = str(target_id or '').strip()
    if not target_type or not target_id:
        return
    key = (target_type, target_id)
    if key not in targets:
        targets[key] = {
            'target_type': target_type,
            'target_id': target_id,
            'group_id': group_id if group_id is not None else (target_id if target_type == 'group' else None),
            'user_key': user_key if user_key is not None else (target_id if target_type == 'user' else None),
        }


def _node_delivery_payload_matches_node(payload, node_id):
    """Match a previously delivered node payload to a raw node id.

    Initial node delivery has type='node', not thread_type='node_discussion'.
    This is used only to discover the first discussion target.
    """
    node_id = str(node_id or '').strip()
    if not node_id:
        return False
    if isinstance(payload, dict):
        if _node_discussion_payload_matches_node(payload, node_id):
            return True
        for key in ('placed', 'node', 'payload', 'data', '_data'):
            nested = payload.get(key)
            if isinstance(nested, dict) and _node_delivery_payload_matches_node(nested, node_id):
                return True
        try:
            return node_id in json.dumps(payload, ensure_ascii=False)
        except Exception:
            return False
    if isinstance(payload, str):
        return node_id in payload or _node_discussion_value_matches_node(payload, node_id)
    return False


def _remember_node_delivery_target(node_id, target_type, target_id, sender_user=None):
    """Remember who received a node so a later empty by-node discussion can start.

    This does not alter delivery/FCM. It only stores a small target hint in the
    RawNode payload for future /api/node-discussion/by-node/<node_id>/messages POSTs.
    """
    node_id = str(node_id or '').strip()
    target_type = str(target_type or '').strip()
    target_id = str(target_id or '').strip()
    if not node_id or target_type not in ('user', 'group') or not target_id:
        return False
    try:
        obj = db.session.execute(select(RawNode).where(RawNode.node_id == node_id)).scalar_one_or_none()
        if obj is None:
            return False
        payload = obj.payload_json if isinstance(obj.payload_json, dict) else {}
        hints = payload.get('_node_message_targets')
        if not isinstance(hints, list):
            hints = []
        hint = {
            'target_type': target_type,
            'target_id': target_id,
            'sender_user': str(sender_user or '').strip(),
            'created_at': datetime.now(timezone.utc).isoformat(),
        }
        exists = False
        for old in hints:
            if isinstance(old, dict) and str(old.get('target_type') or '') == target_type and str(old.get('target_id') or '') == target_id:
                old.update(hint)
                exists = True
                break
        if not exists:
            hints.append(hint)
        payload['_node_message_targets'] = hints[-20:]
        obj.payload_json = payload
        db.session.add(obj)
        db.session.commit()
        return True
    except Exception as e:
        db.session.rollback()
        print('Could not remember node delivery target:', e)
        return False


def _add_targets_from_node_delivery_hints(targets, hints, sender_user=None):
    sender_lower = str(sender_user or '').strip().lower()
    if not isinstance(hints, list):
        return
    for hint in hints:
        if not isinstance(hint, dict):
            continue
        target_type = str(hint.get('target_type') or '').strip()
        target_id = str(hint.get('target_id') or hint.get('user_key') or hint.get('group_id') or '').strip()
        if target_type == 'user':
            user_key = _normalize_user_key(target_id)
            if user_key and user_key.lower() != sender_lower:
                _add_node_discussion_target(targets, 'user', user_key)
        elif target_type == 'group' and target_id:
            _add_node_discussion_target(targets, 'group', target_id)


def _find_node_discussion_targets(node_id, sender_user=None):
    node_id = str(node_id or '').strip()
    sender_user = str(sender_user or '').strip()
    sender_lower = sender_user.lower()
    targets = {}

    if not node_id:
        return []

    # First use the permanent node-discussion history.
    try:
        rows = NodeDiscussionMessage.query.filter_by(node_id=node_id).order_by(
            NodeDiscussionMessage.created_at.asc(),
            NodeDiscussionMessage.id.asc(),
        ).all()

        for msg in rows:
            target_type = str(msg.target_type or '').strip()
            target_id = str(msg.target_id or '').strip()
            payload = msg.payload_json if isinstance(msg.payload_json, dict) else {}

            if target_type == 'group':
                _add_node_discussion_target(targets, 'group', target_id)
                continue

            if target_type == 'user':
                original_sender = str(msg.sender_user or payload.get('sender_user') or '').strip()
                reply_target = target_id

                # If the current API user was the previous recipient, answer back to the previous sender.
                if sender_lower and target_id.lower() == sender_lower and original_sender and original_sender.lower() != sender_lower:
                    reply_target = original_sender

                if reply_target:
                    _add_node_discussion_target(targets, 'user', reply_target)
    except Exception as e:
        print('Could not find node discussion targets from history:', e)

    if targets:
        return list(targets.values())

    # Legacy fallback: old messages kept only in OutgoingMessageLog.
    try:
        rows = OutgoingMessageLog.query.filter(
            OutgoingMessageLog.target_type.in_(('user', 'group'))
        ).order_by(OutgoingMessageLog.created_at.asc(), OutgoingMessageLog.id.asc()).all()

        for msg in rows:
            payload = msg.payload_json if isinstance(msg.payload_json, dict) else {}
            if not (
                _extract_node_discussion_node_id(payload) == node_id
                or _node_discussion_payload_matches_node(payload, node_id)
                or _node_delivery_payload_matches_node(payload, node_id)
                or _node_discussion_group_matches_node(msg.target_id, node_id)
            ):
                continue

            target_type = str(msg.target_type or '').strip()
            target_id = str(msg.target_id or '').strip()
            if target_type == 'group':
                _add_node_discussion_target(targets, 'group', target_id)
                continue

            if target_type == 'user':
                original_sender = str(msg.sender_user or payload.get('sender_user') or '').strip()
                reply_target = target_id
                if sender_lower and target_id.lower() == sender_lower and original_sender and original_sender.lower() != sender_lower:
                    reply_target = original_sender
                if reply_target:
                    _add_node_discussion_target(targets, 'user', reply_target)
    except Exception as e:
        print('Could not find node discussion targets from legacy log:', e)

    # Existing legacy synthetic groups: node:<class>:<node_id>
    try:
        for group in MessageGroup.query.filter(MessageGroup.group_id.like('node:%')).all():
            if _node_discussion_group_matches_node(group.group_id, node_id):
                _add_node_discussion_target(targets, 'group', group.group_id)
    except Exception:
        pass

    return list(targets.values())


def _find_node_discussion_targets_from_raw_node(node_id, sender_user=None):
    """Best-effort initial target discovery for a brand-new node discussion.

    Used only when there is no discussion history yet and the by-node POST did
    not explicitly provide target_user/user_key/members/group_id. It keeps the
    general /api/user/... flow unchanged.
    """
    targets = {}
    node_id = str(node_id or '').strip()
    sender_lower = str(sender_user or '').strip().lower()
    if not node_id:
        return []

    try:
        obj = db.session.execute(
            select(RawNode).where(RawNode.node_id == node_id)
        ).scalar_one_or_none()
    except Exception:
        obj = None

    if obj is None:
        return []

    # Common case: an external by-node client starts a discussion on a raw node
    # owned by another API user/client. Use that owner as the first p2p target.
    try:
        owner_id = getattr(obj, 'owner_user_id', None)
        if owner_id:
            owner = db.session.execute(select(User).where(User.id == owner_id)).scalar_one_or_none()
            owner_key = _normalize_user_key(getattr(owner, 'email', None))
            if owner_key and owner_key.lower() != sender_lower:
                _add_node_discussion_target(targets, 'user', owner_key)
    except Exception:
        pass

    # Also scan the stored raw-node payload for explicit recipient hints.
    payload = obj.payload_json if isinstance(getattr(obj, 'payload_json', None), dict) else {}
    sources = [payload]
    for key in ('data', '_data', 'payload', 'node'):
        if isinstance(payload.get(key), dict):
            sources.append(payload.get(key))

    # Target hints written when the node itself was sent through /nodes-message.
    _add_targets_from_node_delivery_hints(targets, payload.get('_node_message_targets'), sender_user=sender_user)

    for source in sources:
        if not isinstance(source, dict):
            continue

        group_id = str(source.get('group_id') or source.get('discussion_group_id') or '').strip()
        target_key = str(source.get('target_key') or '').strip()
        if target_key.startswith('group:') and not group_id:
            group_id = target_key[len('group:'):].strip()
        if group_id:
            _add_node_discussion_target(targets, 'group', group_id)

        for key in ('target_user', 'user_key', 'target_key', 'target_id', 'recipient',
                    'recipient_user', 'to', 'to_user', 'peer', 'peer_user', 'receiver'):
            value = source.get(key)
            if key == 'target_key' and str(value or '').startswith('group:'):
                continue
            user_key = _normalize_user_key(value)
            if user_key and user_key.lower() != sender_lower:
                _add_node_discussion_target(targets, 'user', user_key)

    return list(targets.values())


def _create_node_discussion_targets_from_request(data, node_id, sender_user):
    targets = {}
    data = data if isinstance(data, dict) else {}
    nested = data.get('data') if isinstance(data.get('data'), dict) else {}
    sources = (data, nested)

    def _first_value(*keys):
        for source in sources:
            for key in keys:
                value = source.get(key)
                if value not in (None, ''):
                    return value
        return None

    group_id = str(_first_value('group_id', 'discussion_group_id') or '').strip()
    members = _first_value('members', 'participants')

    raw_target_key = str(_first_value('target_key') or '').strip()
    if raw_target_key.startswith('group:') and not group_id:
        group_id = raw_target_key[len('group:'):].strip()

    if group_id:
        group = MessageGroup.query.filter_by(group_id=group_id).first()
        if group is None:
            group = MessageGroup(
                group_id=group_id,
                title=data.get('title') or nested.get('title') or f'Node discussion: {node_id}',
                created_by=sender_user or None,
            )
            db.session.add(group)
            db.session.flush()

        for member_key in _normalize_member_user_keys(members, include_user_key=sender_user):
            exists = MessageGroupMember.query.filter_by(group_id=group.group_id, user_key=member_key).first()
            if not exists:
                db.session.add(MessageGroupMember(group_id=group.group_id, user_key=member_key))

        group.updated_at = datetime.now(timezone.utc)
        db.session.commit()
        _add_node_discussion_target(targets, 'group', group.group_id)

    elif isinstance(members, (list, tuple, set)) and members:
        group = MessageGroup(
            group_id=_make_group_id(),
            title=data.get('title') or nested.get('title') or f'Node discussion: {node_id}',
            created_by=sender_user or None,
        )
        db.session.add(group)
        db.session.flush()

        for member_key in _normalize_member_user_keys(members, include_user_key=sender_user):
            db.session.add(MessageGroupMember(group_id=group.group_id, user_key=member_key))

        db.session.commit()
        _add_node_discussion_target(targets, 'group', group.group_id)

    for source in sources:
        for key in ('target_user', 'user_key', 'target_key', 'target_id', 'recipient',
                    'recipient_user', 'to', 'to_user', 'peer', 'peer_user', 'receiver'):
            value = source.get(key)
            if key == 'target_key' and str(value or '').startswith('group:'):
                continue
            user_key = _normalize_user_key(value)
            if user_key:
                _add_node_discussion_target(targets, 'user', user_key)

    return list(targets.values())


def api_node_discussion_messages_by_node_id(node_id):
    viewer_user = getattr(g, 'api_user', None) or (_get_sender_user(None) or None)
    messages = _get_node_discussion_messages_by_node_id(node_id, viewer_user=viewer_user)
    tz_name = _node_discussion_response_timezone_name()
    messages = [_localize_node_discussion_message_times(m, tz_name=tz_name) for m in messages]
    _node_discussion_debug('route_get_by_node.result', node_id=str(node_id or '').strip(), count=len(messages), timezone=tz_name)
    return jsonify(messages), 200


def api_post_node_discussion_message_by_node_id(node_id):
    data = request.get_json(silent=True) or {}
    if not isinstance(data, dict):
        data = {}

    # Allow the external by-node client to pass first-discussion targets either
    # in JSON body or in query string. Existing clients are unaffected.
    for _key in (
        'target_user', 'user_key', 'target_key', 'target_id', 'recipient',
        'recipient_user', 'to', 'to_user', 'peer', 'peer_user', 'receiver',
        'group_id', 'discussion_group_id'
    ):
        if data.get(_key) in (None, '') and request.args.get(_key) not in (None, ''):
            data[_key] = request.args.get(_key)

    # Sender identity is always taken from the authenticated API user/session.
    # Do not trust sender_user from JSON; otherwise one client can spoof another.
    sender_user = _get_sender_user(None)
    sender_display_name = _get_sender_display_name(sender_user)

    text = data.get('text')
    if text is None:
        text = data.get('message')
    if text is None:
        text = data.get('body')
    image = data.get('image')
    image_url = data.get('image_url')

    if text in (None, '') and image in (None, '') and image_url in (None, ''):
        return jsonify({'ok': False, 'error': 'text_or_image_required', 'node_id': node_id}), 400

    api_user = getattr(g, 'api_user', None)
    if not _user_can_access_node_discussion_id(node_id, user_obj=api_user):
        return jsonify({'ok': False, 'error': 'forbidden', 'node_id': str(node_id or '').strip(), 'results': []}), 403

    targets = _find_node_discussion_targets(node_id, sender_user=sender_user)
    if not targets:
        targets = _create_node_discussion_targets_from_request(data, node_id, sender_user)
    if not targets:
        targets = _find_node_discussion_targets_from_raw_node(node_id, sender_user=sender_user)

    if not targets:
        return jsonify({
            'ok': False,
            'error': 'node_discussion_target_required',
            'details': 'No existing discussion target was found. For the first by-node message provide target_user/user_key/target_key/recipient/to/peer, or members/group_id.',
            'node_id': str(node_id or '').strip(),
            'results': [],
        }), 400

    thread_ref = _node_discussion_thread_ref(node_id, data.get('thread_ref'))
    message_type = 'image' if image not in (None, '') or image_url not in (None, '') else 'text'
    # Important: Android/iOS chat clients already handle node discussion replies
    # as ordinary chat messages with thread_type='node_discussion'. Do not send
    # type='node_discussion_message' to FCM clients: they may ignore that custom
    # type. Keep node_id/node_uid for server-side history, and thread_ref for
    # older clients that identify the discussion by raw-node URL.
    payload = {
        'type': message_type,
        'thread_type': 'node_discussion',
        'thread_ref': thread_ref,
        'node_id': str(node_id or '').strip(),
        'node_uid': str(node_id or '').strip(),
        'text': text or '',
    }
    if image is not None:
        payload['image'] = image
    if image_url is not None:
        payload['image_url'] = image_url
    if sender_user:
        payload['sender_user'] = sender_user
    if sender_display_name:
        payload['sender_display_name'] = sender_display_name

    extra = data.get('data')
    if isinstance(extra, dict):
        payload.update(extra)
        # Preserve the externally visible chat type expected by clients.
        # Extra data is allowed, but not allowed to change the discussion marker
        # or node identity/sender.
        payload['type'] = message_type
        payload.pop('message_type', None)
        payload['thread_type'] = 'node_discussion'
        payload['thread_ref'] = thread_ref
        payload['node_id'] = str(node_id or '').strip()
        payload['node_uid'] = str(node_id or '').strip()
    if sender_user:
        payload['sender_user'] = sender_user
    if sender_display_name:
        payload['sender_display_name'] = sender_display_name

    title = data.get('title') or sender_display_name or 'РћР±СЃСѓР¶РґРµРЅРёРµ СѓР·Р»Р°'
    body = text or data.get('body') or data.get('message') or 'New message'

    results = []
    delivery_ok_count = 0
    accepted_count = 0
    saved_messages = []

    for target in targets:
        target_type = target.get('target_type')
        target_id = target.get('target_id')
        item_payload = dict(payload)

        if target_type == 'group':
            item_payload['group_id'] = target_id
            result = send_message_to_group_global(
                target_id,
                title,
                body,
                item_payload,
                sender_user=sender_user,
            )
        elif target_type == 'user':
            item_payload['user_key'] = target_id
            result = send_message_to_user_global(
                target_id,
                title,
                body,
                item_payload,
                sender_user=sender_user,
            )
        else:
            result = {'ok': False, 'error': 'unsupported_target_type'}

        client_message_id = result.get('client_message_id') if isinstance(result, dict) else None
        history_msg = None
        if client_message_id:
            try:
                history_msg = NodeDiscussionMessage.query.filter_by(client_message_id=client_message_id).first()
            except Exception:
                history_msg = None

        if history_msg:
            accepted_count += 1
            saved_messages.append(_serialize_node_discussion_history_message(history_msg))

        if bool((result or {}).get('ok')):
            delivery_ok_count += 1

        results.append({
            'target_type': target_type,
            'target_id': target_id,
            'client_message_id': client_message_id,
            # by-node success is about history acceptance; delivery result is separate.
            'ok': bool(history_msg),
            'delivery_ok': bool((result or {}).get('ok')),
            'history_saved': bool(history_msg),
            'result': result,
        })

    return jsonify({
        'ok': accepted_count > 0,
        'node_id': node_id,
        'thread_ref': thread_ref,
        'count': len(saved_messages),
        'accepted_count': accepted_count,
        'delivery_ok_count': delivery_ok_count,
        'ok_count': delivery_ok_count,
        'messages': saved_messages,
        'results': results,
    }), (200 if accepted_count > 0 else 400)


def _is_group_target(target_key):
    return str(target_key or '').startswith('group:')


def _extract_group_id(target_key):
    return str(target_key or '')[len('group:'):].strip()


def _build_node_message_payload(
    *,
    class_name,
    node_id,
    download_url,
    sender_user=None,
    sender_display_name=None,
    group_id=None,
    thread_ref=None,
    text='Node',
    client_message_id=None,
):
    payload = {
        'type': 'node',
        'text': text or 'Node',
        'class_name': class_name,
        'node_id': node_id,
        'node_uid': node_id,
        'download_url': download_url,
        '_client_message_id': client_message_id or uuid.uuid4().hex,
    }

    if sender_user:
        payload['sender_user'] = sender_user
    if sender_display_name:
        payload['sender_display_name'] = sender_display_name
    if group_id:
        payload['group_id'] = group_id
    # Р’РђР–РќРћ: РѕС‚РїСЂР°РІРєР° СЃР°РјРѕРіРѕ СѓР·Р»Р° С‡РµСЂРµР· /nodes-message РЅРµ СЏРІР»СЏРµС‚СЃСЏ
    # РєРѕРјРјРµРЅС‚Р°СЂРёРµРј/discussion-СЃРѕРѕР±С‰РµРЅРёРµРј. РќРµ РїСЂРѕСЃС‚Р°РІР»СЏРµРј thread_type=
    # node_discussion Р·РґРµСЃСЊ, РёРЅР°С‡Рµ РјРѕР±РёР»СЊРЅС‹Р№ РєР»РёРµРЅС‚ РѕС‚РєСЂС‹РІР°РµС‚ РѕР±С‹С‡РЅС‹Р№
    # node-message РєР°Рє РєРѕРјРјРµРЅС‚Р°СЂРёР№ Рє СѓР·Р»Сѓ. thread_ref/thread_type
    # РІС‹СЃС‚Р°РІР»СЏСЋС‚СЃСЏ С‚РѕР»СЊРєРѕ РІ СЂРѕСѓС‚Рµ РєРѕРјРјРµРЅС‚Р°СЂРёРµРІ РїРѕ СѓР·Р»Сѓ.
    if thread_ref:
        payload['thread_ref'] = thread_ref

    return payload


def _place_uploaded_node(upload_url: str, node: dict, auth=None, api_user=None):
    if not isinstance(node, dict):
        raise ValueError('request body must be a node object')

    raw_class = node.get('_class')
    class_name = _extract_node_class_name(raw_class)
    node_id = str(node.get('_id') or '').strip()
    node_data = node.get('_data', {})
    attached_nodes = node.get('_attached_nodes', [])

    if raw_class is None or (isinstance(raw_class, str) and not raw_class.strip()):
        raise ValueError('node._class is required')
    if not class_name:
        raise ValueError('node._class must contain a valid class identifier')
    if not node_id:
        raise ValueError('node._id is required')
    if not isinstance(node_data, dict):
        raise ValueError('node._data must be an object')
    if not isinstance(attached_nodes, list):
        raise ValueError('node._attached_nodes must be an array')

    current_base = _current_public_base_url()
    target_base = _normalized_base_url(upload_url) or current_base
    same_server = _same_server_base_url(target_base, current_base)
    raw_node_url = _raw_node_public_url(target_base, node_id)

    # РџРёС€РµРј СЃСЃС‹Р»РєСѓ СЃРєР°С‡РёРІР°РЅРёСЏ РІРЅСѓС‚СЂСЊ РґР°РЅРЅС‹С… СЃР°РјРѕРіРѕ СѓР·Р»Р° РґРѕ СЃРѕС…СЂР°РЅРµРЅРёСЏ/РІС‹РіСЂСѓР·РєРё,
    # С‡С‚РѕР±С‹ РїРѕР»СѓС‡Р°С‚РµР»СЊ СЃРєР°С‡РёРІР°Р» СѓР¶Рµ СЃР°РјРѕРґРѕСЃС‚Р°С‚РѕС‡РЅС‹Р№ payload СЃ _data._download_url.
    node_data = dict(node_data)
    node_data['_download_url'] = raw_node_url

    # _class СЃРѕС…СЂР°РЅСЏРµРј РєР°Рє РµСЃС‚СЊ: СЃС‚СЂРѕРєР° РёР»Рё JSON object
    payload = {
        '_class': raw_class,
        '_id': node_id,
        '_data': node_data,
        '_attached_nodes': attached_nodes,
    }

    if same_server:
        _save_raw_node_local(
            node_id=node_id,
            payload=payload,
            owner_user_id=getattr(api_user, 'id', None),
            content_type='node',
        )
    else:
        resp = requests.post(
            _raw_node_public_url(target_base, node_id),
            json={
                'payload': payload,
                'content_type': 'node',
            },
            auth=auth,
            timeout=20,
        )
        if resp.status_code >= 300:
            raise RuntimeError(f'remote upload failed: {resp.status_code} {resp.text}')

    return {
        '_class': raw_class,
        '_class_name': class_name,
        '_id': node_id,
        'raw_node_url': raw_node_url,
    }


def push_user_nodes_message(target_key):
    data = request.get_json(silent=True) or {}

    upload_url = _normalized_base_url(data.get('upload_url')) or _current_public_base_url()

    auth = None
    req_auth = request.authorization
    if req_auth:
        auth = (req_auth.username, req_auth.password)

    api_user = getattr(g, 'api_user', None)

    try:
        placed = _place_uploaded_node(upload_url, data, auth=auth, api_user=api_user)
    except ValueError as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    except Exception as e:
        return jsonify({'ok': False, 'error': str(e)}), 500

    # A raw-node message belongs to the authenticated API user, not to a
    # user-provided sender_user field in the JSON body.
    sender_user = _get_sender_user(None)
    sender_display_name = _get_sender_display_name(sender_user)

    class_name = placed['_class_name']
    node_id = placed['_id']
    download_url = placed['raw_node_url']

    group_id = None
    if _is_group_target(target_key):
        group_id = _extract_group_id(target_key)
        if not group_id:
            return jsonify({'ok': False, 'error': 'group id is empty'}), 400

    message_data = _build_node_message_payload(
        class_name=class_name,
        node_id=node_id,
        download_url=download_url,
        sender_user=sender_user,
        sender_display_name=sender_display_name,
        group_id=group_id,
        thread_ref=data.get('thread_ref'),
        text=data.get('text') or data.get('body') or 'Node',
    )

    title = data.get('title') or class_name or node_id or 'Node'
    body = data.get('body') or data.get('text') or 'Node'

    # Remember the recipient of the node itself. If a by-node discussion is
    # started later on an otherwise empty thread, this is the first target.
    try:
        if group_id:
            _remember_node_delivery_target(node_id, 'group', group_id, sender_user=sender_user)
        else:
            _remember_node_delivery_target(node_id, 'user', target_key, sender_user=sender_user)
    except Exception as e:
        print('Could not remember nodes-message target:', e)

    if group_id:
        result = send_message_to_group_global(
            group_id,
            title,
            body,
            message_data,
            sender_user=sender_user,
        )
    else:
        result = send_message_to_user_global(
            target_key,
            title,
            body,
            message_data,
            sender_user=sender_user,
        )

    return jsonify({
        'ok': bool(result.get('ok')),
        'target_key': target_key,
        'user_key': None if group_id else target_key,
        'group_id': group_id,
        'upload_url': upload_url,
        'placed': {
            '_class': placed['_class'],
            '_id': node_id,
            'raw_node_url': download_url,
        },
        'message': message_data,
        'result': result,
    }), (200 if result.get('ok') else 400)


def _get_firebase_app():
    if firebase_admin is None or firebase_credentials is None:
        return None, 'firebase_admin is not installed'
    try:
        if firebase_admin._apps:
            return firebase_admin.get_app(), None
    except Exception:
        pass

    service_account_path = (
        os.environ.get('FIREBASE_SERVICE_ACCOUNT')
        or os.environ.get('GOOGLE_APPLICATION_CREDENTIALS')
        or os.path.join(os.path.dirname(os.path.abspath(__file__)), 'firebase-service-account.json')
    )
    if not service_account_path or not os.path.isfile(service_account_path):
        return None, f'Firebase service account file is not configured or not found: {service_account_path}'
    try:
        cred = firebase_credentials.Certificate(service_account_path)
        app_obj = firebase_admin.initialize_app(cred)
        return app_obj, None
    except Exception as e:
        return None, str(e)


def _gateway_headers():
    return {
        'Content-Type': 'application/json',
        'Authorization': f'Bearer {PUSH_GATEWAY_TOKEN}',
    }


def _gateway_send_fcm(tokens, title, body, data_payload=None, data_only=False):
    gateway_url = (PUSH_GATEWAY_URL or '').strip().rstrip('/')
    if not gateway_url:
        return {'ok': False, 'error': 'gateway url is not configured', 'tokens': len(tokens or [])}
    payload = {
        'tokens': [str(t).strip() for t in (tokens or []) if str(t).strip()],
        'title': str(title or ''),
        'body': str(body or ''),
        'data': data_payload or {},
        'data_only': bool(data_only),
    }
    req = urllib.request.Request(
        gateway_url + '/api/push/fcm/send',
        data=json.dumps(payload, ensure_ascii=False).encode('utf-8'),
        headers=_gateway_headers(),
        method='POST',
    )
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            raw = resp.read().decode('utf-8')
            try:
                data = json.loads(raw)
            except Exception:
                data = {'ok': False, 'error': raw or 'invalid gateway response'}
            data.setdefault('via', 'gateway')
            return data
    except urllib.error.HTTPError as e:
        raw = e.read().decode('utf-8', errors='ignore')
        return {'ok': False, 'error': f'gateway http {e.code}', 'details': raw, 'tokens': len(payload['tokens'])}
    except Exception as e:
        return {'ok': False, 'error': f'gateway request failed: {e}', 'tokens': len(payload['tokens'])}


def _gateway_send_user(user_key, title, body, data_payload=None):
    gateway_url = (NMAKER_SERVER_URL or PUSH_GATEWAY_URL or '').strip().rstrip('/')
    if not gateway_url:
        return {'ok': False, 'error': 'gateway url is not configured', 'user_key': str(user_key or '').strip()}
    payload = {
        'user_key': str(user_key or '').strip(),
        'title': str(title or ''),
        'body': str(body or ''),
        'data': data_payload or {},
    }
    req = urllib.request.Request(
        gateway_url + '/api/push/user/send',
        data=json.dumps(payload, ensure_ascii=False).encode('utf-8'),
        headers=_gateway_headers(),
        method='POST',
    )
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            raw = resp.read().decode('utf-8')
            try:
                data = json.loads(raw)
            except Exception:
                data = {'ok': False, 'error': raw or 'invalid gateway response'}
            data.setdefault('via', 'gateway-user')
            return data
    except urllib.error.HTTPError as e:
        raw = e.read().decode('utf-8', errors='ignore')
        return {'ok': False, 'error': f'gateway http {e.code}', 'details': raw, 'user_key': str(user_key or '').strip()}
    except Exception as e:
        return {'ok': False, 'error': f'gateway request failed: {e}', 'user_key': str(user_key or '').strip()}


def _gateway_send_device(device_uid, title, body, data_payload=None):
    gateway_url = (NMAKER_SERVER_URL or PUSH_GATEWAY_URL or '').strip().rstrip('/')
    if not gateway_url:
        return {'ok': False, 'error': 'gateway url is not configured', 'device_uid': str(device_uid or '').strip()}
    payload = {
        'device_uid': str(device_uid or '').strip(),
        'title': str(title or ''),
        'body': str(body or ''),
        'data': data_payload or {},
    }
    req = urllib.request.Request(
        gateway_url + '/api/push/device/send',
        data=json.dumps(payload, ensure_ascii=False).encode('utf-8'),
        headers=_gateway_headers(),
        method='POST',
    )
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            raw = resp.read().decode('utf-8')
            try:
                data = json.loads(raw)
            except Exception:
                data = {'ok': False, 'error': raw or 'invalid gateway response'}
            data.setdefault('via', 'gateway-device')
            return data
    except urllib.error.HTTPError as e:
        raw = e.read().decode('utf-8', errors='ignore')
        return {'ok': False, 'error': f'gateway http {e.code}', 'details': raw, 'device_uid': str(device_uid or '').strip()}
    except Exception as e:
        return {'ok': False, 'error': f'gateway request failed: {e}', 'device_uid': str(device_uid or '').strip()}


def _public_api_base_url():
    base = (PUBLIC_API_BASE_URL or '').strip().rstrip('/')
    if base:
        return base
    try:
        return request.url_root.rstrip('/')
    except Exception:
        return ''


def _node_download_url(config_uid, class_name, node_id):
    config_uid = str(config_uid or '').strip()
    class_name = str(class_name or '').strip()
    node_id = _nodes_mod.extract_internal_id(node_id) or str(node_id or '').strip()
    base = _public_api_base_url()
    if not (base and config_uid and class_name and node_id):
        return ''
    return f"{base}/api/config/{config_uid}/node/{class_name}/{node_id}"


def _get_sender_user(explicit_sender=None):
    sender = str(explicit_sender or '').strip()
    if sender:
        return sender
    try:
        api_user = getattr(g, 'api_user', None)
        if api_user and getattr(api_user, 'email', None):
            return str(api_user.email).strip()
    except Exception:
        pass
    try:
        if getattr(current_user, 'is_authenticated', False) and getattr(current_user, 'email', None):
            return str(current_user.email).strip()
    except Exception:
        pass
    return ''


def _get_sender_display_name(explicit_sender=None):
    sender_user = _get_sender_user(explicit_sender)
    if not sender_user:
        return ''

    try:
        api_user = getattr(g, 'api_user', None)
        if api_user and getattr(api_user, 'email', None):
            api_email = str(api_user.email).strip()
            if api_email.lower() == sender_user.lower():
                return str(getattr(api_user, 'config_display_name', '') or api_email).strip()
    except Exception:
        pass

    try:
        if getattr(current_user, 'is_authenticated', False) and getattr(current_user, 'email', None):
            current_email = str(current_user.email).strip()
            if current_email.lower() == sender_user.lower():
                return str(getattr(current_user, 'config_display_name', '') or current_email).strip()
    except Exception:
        pass

    try:
        user = User.query.filter_by(email=sender_user).first()
        if user:
            return str(getattr(user, 'config_display_name', '') or getattr(user, 'email', '') or sender_user).strip()
    except Exception:
        pass

    return sender_user


def _node_discussion_user_keys_for_user(user_obj=None):
    """Return all known message aliases for the authenticated user.

    Raw-node download links are delivered through the message layer, where the
    recipient is stored as ``target_id``/``user_key``.  Android clients may use
    an application-level user_key that is not exactly the Flask login email.
    Therefore raw-node authorization must compare delivery history with every
    alias we know belongs to the authenticated account, not only email/id.
    """
    keys = []

    if user_obj is None:
        try:
            user_obj = getattr(g, 'api_user', None)
        except Exception:
            user_obj = None
        try:
            if user_obj is None and getattr(current_user, 'is_authenticated', False):
                user_obj = current_user
        except Exception:
            pass

    def add(value):
        value = str(value or '').strip()
        if value:
            keys.append(value)

    # If only the email/string key was passed, keep it first.
    if isinstance(user_obj, str) and user_obj.strip():
        add(user_obj.strip())

    for attr in ('email', 'id', 'config_display_name', 'user_key', 'username', 'name'):
        try:
            add(getattr(user_obj, attr, ''))
        except Exception:
            pass

    user_id = None
    try:
        user_id = getattr(user_obj, 'id', None)
    except Exception:
        user_id = None
    if user_id is None:
        try:
            api_user = getattr(g, 'api_user', None)
            user_id = getattr(api_user, 'id', None) if api_user is not None else None
        except Exception:
            user_id = None
    if user_id is None:
        try:
            if getattr(current_user, 'is_authenticated', False):
                user_id = getattr(current_user, 'id', None)
        except Exception:
            user_id = None

    # Room/device registration binds Android user_key aliases to the Basic-auth
    # user.  This is the critical link that lets a recipient download a raw-node
    # URL from a message addressed to that Android user_key.
    device_uids = set()
    if user_id is not None:
        try:
            for rd in RoomDevice.query.filter_by(user_id=user_id).all():
                add(getattr(rd, 'user_key', ''))
                du = str(getattr(rd, 'device_uid', '') or '').strip()
                if du:
                    device_uids.add(du)
                    add(du)
                extra = getattr(rd, 'extra_json', None)
                if isinstance(extra, dict):
                    for k in ('user_key', 'target_user', 'recipient', 'to_user'):
                        add(extra.get(k))
        except Exception:
            pass
        try:
            for ud in UserDevice.query.filter_by(user_id=user_id).all():
                du = str(getattr(ud, 'device_uid', '') or '').strip()
                if du:
                    device_uids.add(du)
                    add(du)
                add(getattr(ud, 'android_id', ''))
                extra = getattr(ud, 'extra_json', None)
                if isinstance(extra, dict):
                    for k in ('user_key', 'target_user', 'recipient', 'to_user'):
                        add(extra.get(k))
        except Exception:
            pass

    # If this account/device already acknowledged messages, keep those stored
    # ack aliases too.  This helps with old rows created before raw-node target
    # hints were written into RawNode.payload_json.
    if device_uids:
        try:
            for ack in OutgoingMessageDeviceAck.query.filter(OutgoingMessageDeviceAck.device_uid.in_(list(device_uids))).order_by(OutgoingMessageDeviceAck.id.desc()).limit(200).all():
                add(getattr(ack, 'user_key', ''))
                add(getattr(ack, 'ack_by', ''))
                ack_payload = getattr(ack, 'ack_payload', None)
                if isinstance(ack_payload, dict):
                    for k in ('user_key', 'ack_user', 'target_user', 'recipient', 'to_user'):
                        add(ack_payload.get(k))
        except Exception:
            pass

    seen = set()
    out = []
    for key in keys:
        low = str(key or '').strip().lower()
        if not low or low in seen:
            continue
        seen.add(low)
        out.append(str(key).strip())
    return out


def _node_discussion_group_ids_for_user_keys(user_keys):
    lows = {str(k or '').strip().lower() for k in (user_keys or []) if str(k or '').strip()}
    if not lows:
        return set()
    try:
        rows = MessageGroupMember.query.filter(sa.func.lower(MessageGroupMember.user_key).in_(lows)).all()
        return {str(row.group_id or '').strip() for row in rows if str(row.group_id or '').strip()}
    except Exception:
        return set()


def _node_discussion_message_visible_to_user_keys(msg, user_keys, group_ids=None):
    """Check visibility of NodeDiscussionMessage or OutgoingMessageLog row."""
    lows = {str(k or '').strip().lower() for k in (user_keys or []) if str(k or '').strip()}
    if not lows:
        return False
    if group_ids is None:
        group_ids = _node_discussion_group_ids_for_user_keys(user_keys)

    try:
        payload = msg.payload_json if isinstance(getattr(msg, 'payload_json', None), dict) else {}
    except Exception:
        payload = {}

    sender = str(getattr(msg, 'sender_user', '') or payload.get('sender_user') or '').strip().lower()
    if sender and sender in lows:
        return True

    target_type = str(getattr(msg, 'target_type', '') or '').strip().lower()
    target_id = str(getattr(msg, 'target_id', '') or '').strip()

    if target_type in ('user', 'device') and target_id.lower() in lows:
        return True
    if target_type == 'group' and target_id in (group_ids or set()):
        return True

    # Some older payloads kept user/group only inside JSON.
    for key in ('user_key', 'target_user', 'recipient', 'recipient_user', 'to', 'to_user', 'receiver'):
        value = str(payload.get(key) or '').strip().lower()
        if value and value in lows:
            return True

    group_id = str(payload.get('group_id') or payload.get('discussion_group_id') or '').strip()
    if group_id and group_id in (group_ids or set()):
        return True

    return False


def _dt_sort_value(value):
    if value is None:
        return 0.0
    try:
        if getattr(value, 'tzinfo', None) is None:
            value = value.replace(tzinfo=timezone.utc)
        return float(value.timestamp())
    except Exception:
        try:
            return float(datetime.fromisoformat(str(value)).timestamp())
        except Exception:
            return 0.0


def _query_outgoing_rows_for_user_keys(user_keys, group_ids=None, limit=1000, ascending=False):
    """Fetch message rows for a user via indexed columns, not a full JSON scan."""
    lows = {str(k or '').strip().lower() for k in (user_keys or []) if str(k or '').strip()}
    keys = [str(k or '').strip() for k in (user_keys or []) if str(k or '').strip()]
    groups = set(group_ids or set())
    rows_by_id = {}

    clauses = []
    if keys:
        clauses.append(OutgoingMessageLog.sender_user.in_(keys))
        clauses.append(sa.and_(OutgoingMessageLog.target_type.in_(('user', 'device')), OutgoingMessageLog.target_id.in_(keys)))
    if groups:
        clauses.append(sa.and_(OutgoingMessageLog.target_type == 'group', OutgoingMessageLog.target_id.in_(list(groups))))

    order = (OutgoingMessageLog.created_at.asc(), OutgoingMessageLog.id.asc()) if ascending else (OutgoingMessageLog.created_at.desc(), OutgoingMessageLog.id.desc())

    try:
        if clauses:
            for row in OutgoingMessageLog.query.filter(sa.or_(*clauses)).order_by(*order).limit(limit).all():
                rows_by_id[getattr(row, 'id', id(row))] = row
    except Exception:
        pass

    # Compatibility fallback for old direct-device rows where the indexed
    # target is only a device id and the user_key lives inside payload_json.
    # This is deliberately tiny and shallow to avoid the CPU spike from the old
    # full-table scan.
    try:
        fallback_limit = min(200, max(50, int(limit // 5)))
        for row in OutgoingMessageLog.query.order_by(OutgoingMessageLog.created_at.desc(), OutgoingMessageLog.id.desc()).limit(fallback_limit).all():
            if _node_discussion_message_visible_to_user_keys(row, user_keys, group_ids=groups):
                rows_by_id[getattr(row, 'id', id(row))] = row
    except Exception:
        pass

    rows = list(rows_by_id.values())
    rows.sort(key=lambda r: (_dt_sort_value(getattr(r, 'created_at', None)), getattr(r, 'id', 0) or 0), reverse=not ascending)
    return rows[:limit]


def _raw_node_payload_user_has_hint(payload, user_keys, group_ids=None, include_sender=True):
    payload = payload if isinstance(payload, dict) else {}
    lows = {str(k or '').strip().lower() for k in (user_keys or []) if str(k or '').strip()}
    if not lows:
        return False
    if group_ids is None:
        group_ids = _node_discussion_group_ids_for_user_keys(user_keys)

    hints = payload.get('_node_message_targets')
    if isinstance(hints, list):
        for hint in hints:
            if not isinstance(hint, dict):
                continue
            target_type = str(hint.get('target_type') or '').strip().lower()
            target_id = str(hint.get('target_id') or hint.get('user_key') or hint.get('group_id') or '').strip()
            if target_type == 'user' and target_id.lower() in lows:
                return True
            if target_type == 'group' and target_id in (group_ids or set()):
                return True
            if include_sender and str(hint.get('sender_user') or '').strip().lower() in lows:
                return True

    if include_sender and str(payload.get('sender_user') or '').strip().lower() in lows:
        return True

    for key in ('target_user', 'user_key', 'target_key', 'target_id', 'recipient', 'recipient_user', 'to', 'to_user', 'peer', 'peer_user', 'receiver'):
        value = str(payload.get(key) or '').strip()
        if value and value.lower() in lows:
            return True
    group_id = str(payload.get('group_id') or payload.get('discussion_group_id') or '').strip()
    if group_id and group_id in (group_ids or set()):
        return True

    for key in ('data', '_data', 'payload', 'node'):
        nested = payload.get(key)
        if isinstance(nested, dict) and _raw_node_payload_user_has_hint(nested, user_keys, group_ids=group_ids, include_sender=include_sender):
            return True

    return False


def _user_can_access_raw_node_id(node_id, user_obj=None, include_sender=True):
    node_id = str(node_id or '').strip()
    if not node_id:
        return False
    user_keys = _node_discussion_user_keys_for_user(user_obj)
    if not user_keys:
        return False
    group_ids = _node_discussion_group_ids_for_user_keys(user_keys)

    try:
        obj = db.session.execute(select(RawNode).where(RawNode.node_id == node_id)).scalar_one_or_none()
    except Exception:
        obj = None

    if obj is not None:
        try:
            user_id = getattr(user_obj, 'id', None)
            if user_id is None:
                api_user = getattr(g, 'api_user', None)
                if api_user is not None:
                    user_id = getattr(api_user, 'id', None)
            if user_id is None and getattr(current_user, 'is_authenticated', False):
                user_id = getattr(current_user, 'id', None)
            if user_id is not None and getattr(obj, 'owner_user_id', None) == user_id:
                return True
        except Exception:
            pass

        payload = obj.payload_json if isinstance(getattr(obj, 'payload_json', None), dict) else {}
        if _raw_node_payload_user_has_hint(payload, user_keys, group_ids=group_ids, include_sender=include_sender):
            return True

    # Delivery history is the source of truth for received raw nodes, but it
    # must be queried through indexed user/group columns, not by scanning every
    # outgoing message JSON payload.
    try:
        rows = _query_outgoing_rows_for_user_keys(user_keys, group_ids=group_ids, limit=1000, ascending=False)
        for row in rows:
            payload = row.payload_json if isinstance(row.payload_json, dict) else {}
            if not _node_delivery_payload_matches_node(payload, node_id):
                continue
            return True
    except Exception:
        pass

    return False


def _user_can_access_node_discussion_id(node_id, user_obj=None):
    node_id = str(node_id or '').strip()
    if not node_id:
        return False
    user_keys = _node_discussion_user_keys_for_user(user_obj)
    if not user_keys:
        return False
    group_ids = _node_discussion_group_ids_for_user_keys(user_keys)

    if _user_can_access_raw_node_id(node_id, user_obj=user_obj):
        return True

    try:
        rows = NodeDiscussionMessage.query.filter_by(node_id=node_id).limit(2000).all()
        for row in rows:
            if _node_discussion_message_visible_to_user_keys(row, user_keys, group_ids=group_ids):
                return True
    except Exception:
        pass

    try:
        rows = _query_outgoing_rows_for_user_keys(user_keys, group_ids=group_ids, limit=1000, ascending=False)
        for row in rows:
            payload = row.payload_json if isinstance(row.payload_json, dict) else {}
            if (
                _extract_node_discussion_node_id(payload) == node_id
                or _node_discussion_payload_matches_node(payload, node_id)
                or _node_discussion_group_matches_node(row.target_id, node_id)
            ):
                return True
    except Exception:
        pass

    return False


def _normalize_message_payload(payload, sender_user=None):
    sender_user = _get_sender_user(sender_user)
    sender_display_name = _get_sender_display_name(sender_user)

    if isinstance(payload, dict):
        out = {str(k): v for k, v in payload.items()}

        if sender_user:
            out.setdefault('sender_user', sender_user)
        if sender_display_name:
            out.setdefault('sender_display_name', sender_display_name)

        is_node_download = bool(out.get('download_url') or out.get('node_uid'))
        is_node_download_list = str(out.get('type') or '').strip() == 'node_download_list'

        if sender_user and (is_node_download or is_node_download_list):
            out['sender_user'] = sender_user
        if sender_display_name and (is_node_download or is_node_download_list):
            out['sender_display_name'] = sender_display_name

        if sender_user and is_node_download_list:
            items = None
            if isinstance(out.get('items'), list):
                items = out.get('items')
            elif isinstance(out.get('items_json'), str):
                try:
                    parsed = json.loads(out.get('items_json') or '[]')
                    if isinstance(parsed, list):
                        items = parsed
                except Exception:
                    items = None

            if isinstance(items, list):
                normalized_items = []
                for item in items:
                    if isinstance(item, dict):
                        item_out = {str(k): v for k, v in item.items()}
                        if item_out.get('download_url') or item_out.get('node_uid'):
                            item_out['sender_user'] = sender_user
                            if sender_display_name:
                                item_out['sender_display_name'] = sender_display_name
                        normalized_items.append(item_out)
                    else:
                        normalized_items.append(item)
                out['items_json'] = json.dumps(normalized_items, ensure_ascii=False)
                if 'items' in out:
                    out['items'] = normalized_items

        return out, {'kind': 'json', 'sender_user': sender_user, 'sender_display_name': sender_display_name}

    is_node_like = hasattr(payload, '_config_uid') and hasattr(payload, '_id')
    if is_node_like:
        config_uid = str(getattr(payload, '_config_uid', '') or '').strip()
        class_name = str(getattr(payload, '_schema_class_name', None) or getattr(payload.__class__, '__name__', '') or '').strip()
        node_id = str(getattr(payload, '_id', '') or '').strip()
        download_url = _node_download_url(config_uid, class_name, node_id)
        if not download_url:
            return None, {'kind': 'node', 'error': 'cannot build node download_url'}
        out = {
            'type': 'node_download',
            'config_uid': config_uid,
            'class_name': class_name,
            'node_id': _nodes_mod.extract_internal_id(node_id) or node_id,
            'node_uid': _nodes_mod.normalize_own_uid(config_uid, class_name, node_id),
            'download_url': download_url,
        }
        if sender_user:
            out['sender_user'] = sender_user
        if sender_display_name:
            out['sender_display_name'] = sender_display_name
        return out, {'kind': 'node', 'sender_user': sender_user, 'sender_display_name': sender_display_name}

    if isinstance(payload, str):
        raw = payload.strip()
        cfg_uid, cls_name, internal_id = _nodes_mod.parse_uid_any(raw)
        if cfg_uid and cls_name and internal_id:
            download_url = _node_download_url(cfg_uid, cls_name, internal_id)
            if not download_url:
                return None, {'kind': 'node', 'error': 'cannot build node download_url'}
            out = {
                'type': 'node_download',
                'config_uid': cfg_uid,
                'class_name': cls_name,
                'node_id': internal_id,
                'node_uid': _nodes_mod.normalize_own_uid(cfg_uid, cls_name, internal_id),
                'download_url': download_url,
            }
            if sender_user:
                out['sender_user'] = sender_user
            if sender_display_name:
                out['sender_display_name'] = sender_display_name
            return out, {'kind': 'node', 'sender_user': sender_user, 'sender_display_name': sender_display_name}
        out = {'value': raw}
        if sender_user:
            out.setdefault('sender_user', sender_user)
        if sender_display_name:
            out.setdefault('sender_display_name', sender_display_name)
        return out, {'kind': 'json', 'sender_user': sender_user, 'sender_display_name': sender_display_name}

    if payload is None:
        out = {}
        if sender_user:
            out.setdefault('sender_user', sender_user)
        if sender_display_name:
            out.setdefault('sender_display_name', sender_display_name)
        return out, {'kind': 'json', 'sender_user': sender_user, 'sender_display_name': sender_display_name}

    try:
        out = {'value': json.dumps(payload, ensure_ascii=False, default=str)}
    except Exception:
        out = {'value': str(payload)}
    if sender_user:
        out.setdefault('sender_user', sender_user)
    if sender_display_name:
        out.setdefault('sender_display_name', sender_display_name)
    return out, {'kind': 'json', 'sender_user': sender_user, 'sender_display_name': sender_display_name}


def _ensure_payload_client_message_id(payload):
    if not isinstance(payload, dict):
        payload = {}
    client_message_id = str(payload.get('_client_message_id') or payload.get('client_message_id') or '').strip()
    if not client_message_id:
        client_message_id = uuid.uuid4().hex
    payload['_client_message_id'] = client_message_id
    payload.setdefault('client_message_id', client_message_id)
    return payload, client_message_id


def _upsert_outgoing_message_log(client_message_id, target_type, target_id, title, body, payload, sender_user=None):
    client_message_id = str(client_message_id or '').strip()
    if not client_message_id:
        return None

    msg = OutgoingMessageLog.query.filter_by(client_message_id=client_message_id).first()
    now = datetime.now(timezone.utc)
    if not msg:
        msg = OutgoingMessageLog(
            client_message_id=client_message_id,
            created_at=now,
        )
        db.session.add(msg)

    msg.sender_user = str(sender_user or '').strip() or None
    msg.target_type = str(target_type or '').strip() or 'user'
    msg.target_id = str(target_id or '').strip()
    msg.title = str(title or '')
    msg.body = str(body or '')
    msg.payload_json = payload if isinstance(payload, dict) else {'value': str(payload or '')}
    msg.status = 'accepted'
    msg.accepted_at = now
    if msg.last_error:
        msg.last_error = None
    db.session.commit()
    return msg


def _mark_outgoing_message_push_result(client_message_id, result):
    client_message_id = str(client_message_id or '').strip()
    if not client_message_id:
        return None
    msg = OutgoingMessageLog.query.filter_by(client_message_id=client_message_id).first()
    if not msg:
        return None

    now = datetime.now(timezone.utc)
    if bool((result or {}).get('ok')):
        msg.status = 'pushed'
        msg.pushed_at = now
        msg.last_error = None
    else:
        msg.status = 'error'
        msg.last_error = str((result or {}).get('error') or (result or {}).get('details') or '')
    db.session.commit()
    return msg


def _is_same_gateway_host() -> bool:
    try:
        current = (request.host_url or '').strip().rstrip('/')
        gateway = (NMAKER_SERVER_URL or PUSH_GATEWAY_URL or '').strip().rstrip('/')
        if not current or not gateway:
            return False
        return urlparse(current).netloc.lower() == urlparse(gateway).netloc.lower()
    except Exception:
        return False


def send_message_to_user_global(user_key, title, body, payload=None, sender_user=None):
    user_key = str(user_key or '').strip()
    if not user_key:
        return {'ok': False, 'error': 'user_key is required'}

    normalized_payload, meta = _normalize_message_payload(payload, sender_user=sender_user)
    if normalized_payload is None:
        return {'ok': False, 'error': meta.get('error') or 'payload normalization failed', 'user_key': user_key}

    if isinstance(normalized_payload, dict):
        normalized_payload.setdefault('user_key', user_key)
    normalized_payload, client_message_id = _ensure_payload_client_message_id(normalized_payload)

    # Safe isolated hook: only node_discussion payloads are copied to permanent history.
    # This does not change delivery, FCM, pending or the return semantics for ordinary messages.
    try:
        _maybe_save_node_discussion_history_from_payload(
            target_type='user',
            target_id=user_key,
            title=title,
            body=body,
            payload=normalized_payload,
            sender_user=sender_user,
            delivery_status='accepted',
        )
    except Exception as e:
        print('Node discussion history hook failed:', e)

    try:
        _maybe_trigger_node_discussion_input_from_payload(
            target_type='user',
            target_id=user_key,
            title=title,
            body=body,
            payload=normalized_payload,
            sender_user=sender_user,
        )
    except Exception as e:
        print('Node discussion input hook failed:', e)

    _upsert_outgoing_message_log(
        client_message_id=client_message_id,
        target_type='user',
        target_id=user_key,
        title=title,
        body=body,
        payload=normalized_payload,
        sender_user=sender_user,
    )

    try:
        if isinstance(normalized_payload, dict) and str(normalized_payload.get('type') or '') == 'node':
            node_target_hint_id = normalized_payload.get('node_id') or normalized_payload.get('node_uid') or normalized_payload.get('_id')
            _remember_node_delivery_target(node_target_hint_id, 'user', user_key, sender_user=sender_user)
    except Exception as e:
        print('Could not remember user node delivery target:', e)

    if _is_same_gateway_host():
        result = send_message_to_user_internal(user_key, title, body, normalized_payload)
        result.setdefault('via', 'internal-user')
    else:
        result = _gateway_send_user(user_key, title, body, normalized_payload)

    _mark_outgoing_message_push_result(client_message_id, result)

    try:
        if _extract_node_discussion_node_id(normalized_payload):
            _update_node_discussion_delivery_status(
                client_message_id,
                'pushed' if bool((result or {}).get('ok')) else 'accepted',
            )
    except Exception as e:
        print('Node discussion status update failed:', e)

    if isinstance(result, dict):
        result.setdefault('client_message_id', client_message_id)
    return result


def send_message_to_device_global(device_uid, title, body, payload=None, sender_user=None):
    device_uid = str(device_uid or '').strip()
    if not device_uid:
        return {'ok': False, 'error': 'device_uid is required'}

    normalized_payload, meta = _normalize_message_payload(payload, sender_user=sender_user)
    if normalized_payload is None:
        return {'ok': False, 'error': meta.get('error') or 'payload normalization failed', 'device_uid': device_uid}

    if isinstance(normalized_payload, dict):
        normalized_payload.setdefault('device_uid', device_uid)
    normalized_payload, client_message_id = _ensure_payload_client_message_id(normalized_payload)

    _upsert_outgoing_message_log(
        client_message_id=client_message_id,
        target_type='device',
        target_id=device_uid,
        title=title,
        body=body,
        payload=normalized_payload,
        sender_user=sender_user,
    )

    if _is_same_gateway_host():
        result = send_message_to_device_internal(device_uid, title, body, normalized_payload)
        result.setdefault('via', 'internal-device')
    else:
        result = _gateway_send_device(device_uid, title, body, normalized_payload)

    _mark_outgoing_message_push_result(client_message_id, result)
    if isinstance(result, dict):
        result.setdefault('client_message_id', client_message_id)
    return result


def _normalize_group_id(value):
    return str(value or '').strip()


def _make_group_id():
    return f"g_{uuid.uuid4().hex[:12]}"


def _normalize_member_user_keys(values, include_user_key=None):
    raw_items = []
    if isinstance(values, (list, tuple, set)):
        raw_items.extend(list(values))
    elif values not in (None, ''):
        raw_items.append(values)
    if include_user_key not in (None, ''):
        raw_items.append(include_user_key)

    normalized = []
    seen = set()
    for item in raw_items:
        user_key = _normalize_user_key(item)
        if not user_key:
            continue
        key_lower = user_key.lower()
        if key_lower in seen:
            continue
        seen.add(key_lower)
        normalized.append(user_key)
    return normalized


def _get_group_member_keys(group_id):
    group_id = _normalize_group_id(group_id)
    if not group_id:
        return []
    rows = MessageGroupMember.query.filter_by(group_id=group_id).order_by(MessageGroupMember.user_key.asc()).all()
    return [str(row.user_key or '').strip() for row in rows if str(row.user_key or '').strip()]


def _user_can_access_group(user_key, group_id):
    user_key = _normalize_user_key(user_key)
    group_id = _normalize_group_id(group_id)
    if not user_key or not group_id:
        return False
    return MessageGroupMember.query.filter(
        MessageGroupMember.group_id == group_id,
        sa.func.lower(MessageGroupMember.user_key) == user_key.lower(),
    ).first() is not None


def _serialize_group(group, include_members=False):
    if not group:
        return None
    data = {
        'group_id': group.group_id,
        'title': group.title or '',
        'created_by': group.created_by or None,
        'created_at': group.created_at.isoformat() if getattr(group, 'created_at', None) else None,
        'updated_at': group.updated_at.isoformat() if getattr(group, 'updated_at', None) else None,
    }
    if include_members:
        members = _get_group_member_keys(group.group_id)
        data['members'] = members
        data['member_count'] = len(members)
    return data


def _collect_user_tokens(user_key):
    user_key = _normalize_user_key(user_key)
    if not user_key:
        return []

    tokens = []
    room_devices = RoomDevice.query.filter_by(user_key=user_key).all()
    tokens.extend([(d.fcm_token or '').strip() for d in room_devices if (d.fcm_token or '').strip()])

    user_obj = User.query.filter_by(email=user_key).first()
    if user_obj:
        user_devices = UserDevice.query.filter_by(user_id=user_obj.id).all()
        tokens.extend([(d.token or '').strip() for d in user_devices if (d.token or '').strip()])

    return list(dict.fromkeys([token for token in tokens if token]))


def send_message_to_group_internal(group_id, title, body, payload=None):
    group_id = _normalize_group_id(group_id)
    if not group_id:
        return {'ok': False, 'error': 'group_id is required'}

    group = MessageGroup.query.filter_by(group_id=group_id).first()
    if not group:
        return {'ok': False, 'error': 'group_not_found', 'group_id': group_id}

    payload = payload if isinstance(payload, dict) else {}
    member_keys = _get_group_member_keys(group_id)
    if not member_keys:
        return {'ok': False, 'error': 'group_has_no_members', 'group_id': group_id}

    tokens = []
    for member_key in member_keys:
        tokens.extend(_collect_user_tokens(member_key))

    dedup_tokens = list(dict.fromkeys([token for token in tokens if token]))
    if not dedup_tokens:
        return {'ok': False, 'error': 'no FCM tokens for group', 'group_id': group_id, 'member_count': len(member_keys)}

    result = _send_fcm_to_tokens(dedup_tokens, title, body, payload)
    if isinstance(result, dict):
        result.setdefault('group_id', group_id)
        result.setdefault('group_title', group.title or '')
        result.setdefault('member_count', len(member_keys))
    return result


def _gateway_send_group(group_id, title, body, data_payload=None):
    group_id = _normalize_group_id(group_id)
    if not group_id:
        return {'ok': False, 'error': 'group_id is required'}

    group = MessageGroup.query.filter_by(group_id=group_id).first()
    if not group:
        return {'ok': False, 'error': 'group_not_found', 'group_id': group_id}

    member_keys = _get_group_member_keys(group_id)
    if not member_keys:
        return {'ok': False, 'error': 'group_has_no_members', 'group_id': group_id}

    success = 0
    failures = []
    for member_key in member_keys:
        result = _gateway_send_user(member_key, title, body, data_payload or {})
        if bool((result or {}).get('ok')):
            success += 1
        else:
            failures.append({
                'user_key': member_key,
                'error': str((result or {}).get('error') or (result or {}).get('details') or 'delivery_failed'),
            })

    return {
        'ok': success > 0 and not failures,
        'success': success,
        'failures': failures,
        'member_count': len(member_keys),
        'group_id': group_id,
        'group_title': group.title or '',
        'via': 'gateway-group',
    }


def send_message_to_group_global(group_id, title, body, payload=None, sender_user=None):
    group_id = _normalize_group_id(group_id)
    if not group_id:
        return {'ok': False, 'error': 'group_id is required'}

    group = MessageGroup.query.filter_by(group_id=group_id).first()
    if not group:
        return {'ok': False, 'error': 'group_not_found', 'group_id': group_id}

    normalized_payload, meta = _normalize_message_payload(payload, sender_user=sender_user)
    if normalized_payload is None:
        return {'ok': False, 'error': meta.get('error') or 'payload normalization failed', 'group_id': group_id}

    if isinstance(normalized_payload, dict):
        normalized_payload['group_id'] = group.group_id
        normalized_payload['group_title'] = group.title or ''
    normalized_payload, client_message_id = _ensure_payload_client_message_id(normalized_payload)

    # Safe isolated hook: only node_discussion payloads are copied to permanent history.
    # This does not change delivery, FCM, pending or the return semantics for ordinary messages.
    try:
        _maybe_save_node_discussion_history_from_payload(
            target_type='group',
            target_id=group.group_id,
            title=title,
            body=body,
            payload=normalized_payload,
            sender_user=sender_user,
            delivery_status='accepted',
        )
    except Exception as e:
        print('Node discussion history hook failed:', e)

    try:
        _maybe_trigger_node_discussion_input_from_payload(
            target_type='group',
            target_id=group.group_id,
            title=title,
            body=body,
            payload=normalized_payload,
            sender_user=sender_user,
        )
    except Exception as e:
        print('Node discussion input hook failed:', e)

    _upsert_outgoing_message_log(
        client_message_id=client_message_id,
        target_type='group',
        target_id=group.group_id,
        title=title,
        body=body,
        payload=normalized_payload,
        sender_user=sender_user,
    )

    try:
        if isinstance(normalized_payload, dict) and str(normalized_payload.get('type') or '') == 'node':
            node_target_hint_id = normalized_payload.get('node_id') or normalized_payload.get('node_uid') or normalized_payload.get('_id')
            _remember_node_delivery_target(node_target_hint_id, 'group', group.group_id, sender_user=sender_user)
    except Exception as e:
        print('Could not remember group node delivery target:', e)

    if _is_same_gateway_host():
        result = send_message_to_group_internal(group.group_id, title, body, normalized_payload)
        result.setdefault('via', 'internal-group')
    else:
        result = _gateway_send_group(group.group_id, title, body, normalized_payload)

    _mark_outgoing_message_push_result(client_message_id, result)

    try:
        if _extract_node_discussion_node_id(normalized_payload):
            _update_node_discussion_delivery_status(
                client_message_id,
                'pushed' if bool((result or {}).get('ok')) else 'accepted',
            )
    except Exception as e:
        print('Node discussion status update failed:', e)

    if isinstance(result, dict):
        result.setdefault('client_message_id', client_message_id)
    return result


def _noda_target_is_group(target: str) -> bool:
    return str(target or '').strip().startswith('group:')


def _noda_target_group_id(target: str) -> str:
    value = str(target or '').strip()
    return value[len('group:'):].strip() if value.startswith('group:') else value


def _noda_userfile_url(config_uid: str, filename: str) -> str:
    config_uid = str(config_uid or '').strip()
    filename = secure_filename(str(filename or '').strip())
    if not (config_uid and filename):
        return ''
    base = _current_public_base_url() or _public_api_base_url()
    if not base:
        return ''
    return f"{base}/api/userfiles/{config_uid}/raw/{filename}"


def _noda_prepare_image_payload(text: str, filename: str, *, config_uid: str = '') -> dict:
    text = str(text or '')
    filename = str(filename or '').strip()
    payload = {
        'type': 'image',
        'text': text,
        'message': text,
        'body': text,
        'filename': filename,
        'sender_user': SCRIPT_HANDLER_SENDER,
    }
    if not filename:
        return payload

    parsed = urlparse(filename)
    if parsed.scheme in ('http', 'https'):
        payload['image_url'] = filename
        return payload

    # If the handler passes only a filename saved in UserFiles/<config_uid>,
    # expose it through the existing raw userfiles route.  Keep the filename in
    # `image` for older clients that display local names.
    payload['image'] = os.path.basename(filename)
    candidate_url = _noda_userfile_url(config_uid, os.path.basename(filename))
    if candidate_url:
        payload['image_url'] = candidate_url
    return payload


def _noda_send_text_message(target: str, text: str) -> dict:
    target = str(target or '').strip()
    text = str(text or '')
    if not target:
        return {'ok': False, 'error': 'target is required'}
    payload = {
        'type': 'text',
        'text': text,
        'message': text,
        'body': text,
        'sender_user': SCRIPT_HANDLER_SENDER,
    }
    title = SCRIPT_HANDLER_SENDER
    if _noda_target_is_group(target):
        return send_message_to_group_global(_noda_target_group_id(target), title, text or 'New message', payload, sender_user=SCRIPT_HANDLER_SENDER)
    return send_message_to_user_global(target, title, text or 'New message', payload, sender_user=SCRIPT_HANDLER_SENDER)


def _noda_send_image_message(target: str, text: str, filename: str, *, config_uid: str = '') -> dict:
    target = str(target or '').strip()
    if not target:
        return {'ok': False, 'error': 'target is required'}
    payload = _noda_prepare_image_payload(text, filename, config_uid=config_uid)
    title = SCRIPT_HANDLER_SENDER
    body = str(text or '') or os.path.basename(str(filename or '').strip()) or 'Image'
    if _noda_target_is_group(target):
        return send_message_to_group_global(_noda_target_group_id(target), title, body, payload, sender_user=SCRIPT_HANDLER_SENDER)
    return send_message_to_user_global(target, title, body, payload, sender_user=SCRIPT_HANDLER_SENDER)


def _noda_add_node_id_candidate(candidates, value):
    """Append possible discussion node ids without losing raw-node identity.

    node-discussion history is keyed by the raw-node id from thread_ref, e.g.
    <config_uid>$<class_name>$<internal_id>.  Do not collapse that to only
    <internal_id>, otherwise replies cannot find history/targets.
    """
    raw = str(value or '').strip()
    if not raw:
        return

    # A URL like https://host/api/raw-node/<raw_id> is the strongest identity.
    url_id = ''
    try:
        url_id = _raw_node_id_from_download_url(raw)
    except Exception:
        url_id = ''
    for item in (url_id, raw):
        item = str(item or '').strip()
        if item and item not in candidates:
            candidates.append(item)

    # Keep full composite ids first, but still add the internal id as a fallback
    # for older local discussions keyed only by internal node id.
    try:
        internal_id = _nodes_mod.extract_internal_id(raw)
    except Exception:
        internal_id = ''
    if internal_id and internal_id not in candidates:
        candidates.append(internal_id)


def _noda_node_id_candidates_from_ref(node_or_id) -> list[str]:
    candidates = []

    def add_from_mapping(mapping):
        if not isinstance(mapping, dict):
            return
        # URLs first: they point to the raw-node row used by Android thread_ref.
        for key in ('thread_ref', 'download_url', 'raw_node_url', 'node_url', '_download_url'):
            _noda_add_node_id_candidate(candidates, mapping.get(key))
        for key in ('_id', 'node_id', 'node_uid', 'raw_node_id'):
            _noda_add_node_id_candidate(candidates, mapping.get(key))
        data = mapping.get('_data') if isinstance(mapping.get('_data'), dict) else {}
        for key in ('_id', 'node_id', 'node_uid', 'raw_node_id'):
            _noda_add_node_id_candidate(candidates, data.get(key))

    if isinstance(node_or_id, dict):
        add_from_mapping(node_or_id)
    else:
        # RemoteJsonNode has _download_url.  Prefer it over _id because _id may
        # later be normalized by generic helpers.
        for attr in ('_download_url', 'download_url', 'raw_node_url', 'node_url', 'thread_ref'):
            _noda_add_node_id_candidate(candidates, getattr(node_or_id, attr, None))
        for attr in ('_id', 'node_id', 'node_uid', 'raw_node_id'):
            _noda_add_node_id_candidate(candidates, getattr(node_or_id, attr, None))
        try:
            add_from_mapping(getattr(node_or_id, '_raw', None))
        except Exception:
            pass
        try:
            add_from_mapping(getattr(node_or_id, '_data', None))
        except Exception:
            pass
        if isinstance(node_or_id, str):
            _noda_add_node_id_candidate(candidates, node_or_id)

    return candidates


def _noda_node_id_from_ref(node_or_id) -> str:
    candidates = _noda_node_id_candidates_from_ref(node_or_id)
    return candidates[0] if candidates else ''


def _noda_send_node_discussion_message(node_or_id, text: str, *, filename: str = '', config_uid: str = '') -> dict:
    node_id_candidates = _noda_node_id_candidates_from_ref(node_or_id)
    node_id = node_id_candidates[0] if node_id_candidates else ''
    text = str(text or '')
    filename = str(filename or '').strip()
    if not node_id:
        _node_discussion_debug('script_send.no_node_id', ref_type=type(node_or_id).__name__, ref=str(node_or_id)[:300])
        return {'ok': False, 'error': 'node_id is required', 'node_id_candidates': node_id_candidates}
    if not text and not filename:
        return {'ok': False, 'error': 'text_or_image_required', 'node_id': node_id, 'node_id_candidates': node_id_candidates}

    _node_discussion_debug('script_send.start', node_id=node_id, candidates=node_id_candidates, has_text=bool(text), filename=filename)

    targets = []
    target_probe = []
    for candidate in node_id_candidates:
        found = _find_node_discussion_targets(candidate, sender_user=SCRIPT_HANDLER_SENDER)
        source = 'history'
        if not found:
            found = _find_node_discussion_targets_from_raw_node(candidate, sender_user=SCRIPT_HANDLER_SENDER)
            source = 'raw_node'
        target_probe.append({'node_id': candidate, 'source': source, 'count': len(found or [])})
        if found:
            node_id = candidate
            targets = found
            break

    _node_discussion_debug('script_send.targets', selected_node_id=node_id, targets=targets, probe=target_probe)

    if not targets:
        return {
            'ok': False,
            'error': 'node_discussion_target_required',
            'node_id': node_id,
            'node_id_candidates': node_id_candidates,
            'target_probe': target_probe,
            'results': [],
        }

    thread_ref = _node_discussion_thread_ref(node_id)
    message_type = 'image' if filename else 'text'
    if filename:
        payload = _noda_prepare_image_payload(text, filename, config_uid=config_uid)
        payload['type'] = message_type
    else:
        payload = {'type': message_type, 'text': text}

    payload.update({
        'thread_type': 'node_discussion',
        'thread_ref': thread_ref,
        'node_id': node_id,
        'node_uid': node_id,
        'sender_user': SCRIPT_HANDLER_SENDER,
        'sender_display_name': SCRIPT_HANDLER_SENDER,
    })
    # Keep FCM data close to the mobile client contract for node discussions.
    # Notification body is still passed as the FCM notification body below;
    # duplicated data fields can make Android route the message as a generic DM.
    payload.pop('message', None)
    payload.pop('body', None)

    title = SCRIPT_HANDLER_SENDER
    body = text or os.path.basename(filename) or 'New message'
    results = []
    accepted_count = 0
    delivery_ok_count = 0

    for target in targets:
        target_type = target.get('target_type')
        target_id = target.get('target_id')
        item_payload = dict(payload)
        if target_type == 'group':
            item_payload['group_id'] = target_id
            result = send_message_to_group_global(target_id, title, body, item_payload, sender_user=SCRIPT_HANDLER_SENDER)
        elif target_type == 'user':
            item_payload['user_key'] = target_id
            result = send_message_to_user_global(target_id, title, body, item_payload, sender_user=SCRIPT_HANDLER_SENDER)
        else:
            result = {'ok': False, 'error': 'unsupported_target_type'}

        client_message_id = result.get('client_message_id') if isinstance(result, dict) else None
        history_msg = None
        if client_message_id:
            try:
                history_msg = NodeDiscussionMessage.query.filter_by(client_message_id=client_message_id).first()
            except Exception:
                history_msg = None
        if history_msg:
            accepted_count += 1
        if bool((result or {}).get('ok')):
            delivery_ok_count += 1
        results.append({
            'target_type': target_type,
            'target_id': target_id,
            'client_message_id': client_message_id,
            'ok': bool(history_msg),
            'delivery_ok': bool((result or {}).get('ok')),
            'history_saved': bool(history_msg),
            'result': result,
        })

    return {
        'ok': accepted_count > 0,
        'node_id': node_id,
        'thread_ref': thread_ref,
        'accepted_count': accepted_count,
        'delivery_ok_count': delivery_ok_count,
        'results': results,
    }


def _noda_send_text_to_node_discussion(node_or_id, text: str) -> dict:
    return _noda_send_node_discussion_message(node_or_id, text)


def _noda_send_image_to_node_discussion(node_or_id, text: str, filename: str, *, config_uid: str = '') -> dict:
    return _noda_send_node_discussion_message(node_or_id, text, filename=filename, config_uid=config_uid)


def _group_history_before_dt(before):
    before_value = str(before or '').strip()
    if not before_value:
        return None, None
    try:
        return datetime.fromisoformat(before_value.replace('Z', '+00:00')), None
    except Exception:
        pass
    msg = OutgoingMessageLog.query.filter_by(client_message_id=before_value).first()
    if msg and msg.created_at:
        return msg.created_at, None
    return None, {'ok': False, 'error': 'invalid_before', 'details': 'Use ISO datetime or existing client_message_id'}


def _get_group_messages_history_impl(group_id, limit=100, before=None):
    group_id = _normalize_group_id(group_id)
    if not group_id:
        return {'ok': False, 'error': 'group_id is required'}, 400

    group = MessageGroup.query.filter_by(group_id=group_id).first()
    if not group:
        return {'ok': False, 'error': 'group_not_found', 'group_id': group_id}, 404

    try:
        limit = int(limit or 100)
    except Exception:
        limit = 100
    if limit <= 0:
        limit = 100
    if limit > 1000:
        limit = 1000

    before_dt, before_error = _group_history_before_dt(before)
    if before_error:
        return before_error, 400

    query = OutgoingMessageLog.query.filter_by(target_type='group', target_id=group_id)
    if before_dt is not None:
        query = query.filter(OutgoingMessageLog.created_at < before_dt)

    messages = query.order_by(OutgoingMessageLog.created_at.desc()).limit(limit).all()
    items = [_serialize_outgoing_message(msg) for msg in messages]

    return {
        'ok': True,
        'group_id': group_id,
        'title': group.title or '',
        'count': len(items),
        'messages': items,
    }, 200


def _gateway_token_ok():
    auth_header = request.headers.get('Authorization', '')
    token = ''
    if auth_header.lower().startswith('bearer '):
        token = auth_header.split(' ', 1)[1].strip()
    elif request.headers.get('X-API-Token'):
        token = request.headers.get('X-API-Token', '').strip()
    expected = str(PUSH_GATEWAY_TOKEN or '').strip()
    if not expected:
        return False, 'gateway token is not configured'
    if not token:
        return False, 'missing gateway token'
    if token != expected:
        return False, 'invalid gateway token'
    return True, ''


def send_message_to_user_internal(user_key, title, body, payload=None):
    user_key = str(user_key or '').strip()
    if not user_key:
        return {'ok': False, 'error': 'user_key is required'}
    payload = payload if isinstance(payload, dict) else {}
    tokens = []
    room_devices = RoomDevice.query.filter_by(user_key=user_key).all()
    tokens.extend([(d.fcm_token or '').strip() for d in room_devices if (d.fcm_token or '').strip()])
    user_obj = User.query.filter_by(email=user_key).first()
    if user_obj:
        user_devices = UserDevice.query.filter_by(user_id=user_obj.id).all()
        tokens.extend([(d.token or '').strip() for d in user_devices if (d.token or '').strip()])
    dedup_tokens = list(dict.fromkeys([t for t in tokens if t]))
    if not dedup_tokens:
        return {'ok': False, 'error': 'no FCM tokens for user', 'user_key': user_key}
    return _send_fcm_to_tokens(dedup_tokens, title, body, payload)


def send_message_to_device_internal(device_uid, title, body, payload=None):
    device_uid = str(device_uid or '').strip()
    if not device_uid:
        return {'ok': False, 'error': 'device_uid is required'}
    payload = payload if isinstance(payload, dict) else {}
    tokens = []
    room_devices = RoomDevice.query.filter_by(device_uid=device_uid).all()
    tokens.extend([(d.fcm_token or '').strip() for d in room_devices if (d.fcm_token or '').strip()])
    user_devices = UserDevice.query.filter((UserDevice.device_uid == device_uid) | (UserDevice.android_id == device_uid)).all()
    tokens.extend([(d.token or '').strip() for d in user_devices if (d.token or '').strip()])
    dedup_tokens = list(dict.fromkeys([t for t in tokens if t]))
    if not dedup_tokens:
        return {'ok': False, 'error': 'device has no FCM token', 'device_uid': device_uid}
    return _send_fcm_to_tokens(dedup_tokens, title, body, payload)


def _sanitize_fcm_data_payload(data_payload):
    """Return a Firebase-safe data payload.

    Firebase data payload keys cannot use reserved names such as
    message_type/from/gcm/google*/collapse_key. Keep the original payload in
    OutgoingMessageLog; this sanitized copy is only for FCM delivery.
    """
    source = data_payload if isinstance(data_payload, dict) else {}
    sanitized = {}
    skipped = []
    aliases = {
        'message_type': 'noda_message_type',
        'from': 'noda_from',
        'collapse_key': 'noda_collapse_key',
        'gcm': 'noda_gcm',
    }

    for raw_key, raw_value in source.items():
        key = str(raw_key or '').strip()
        if not key:
            continue

        lower_key = key.lower()
        safe_key = aliases.get(lower_key)
        if safe_key is None:
            if lower_key.startswith('google') or lower_key.startswith('gcm.'):
                safe_key = 'noda_' + re.sub(r'[^A-Za-z0-9_]', '_', key)
            else:
                safe_key = key

        if safe_key != key:
            skipped.append(key)

        if raw_value is None:
            value = ''
        elif isinstance(raw_value, str):
            value = raw_value
        else:
            try:
                value = json.dumps(raw_value, ensure_ascii=False)
            except Exception:
                value = str(raw_value)
        sanitized[str(safe_key)] = value

    if skipped:
        try:
            #print('[node-discussion-debug] fcm.send.sanitized_payload | skipped_keys=' + json.dumps(skipped, ensure_ascii=False), flush=True)
            pass
        except Exception:
            pass
    return sanitized


def _send_fcm_to_tokens(tokens, title, body, data_payload=None, data_only=False):
    data_payload = _sanitize_fcm_data_payload(data_payload)

    bad_tokens = {"", "null", "none", "undefined", "nan"}

    tokens = [
        str(t).strip()
        for t in (tokens or [])
        if str(t).strip().lower() not in bad_tokens
    ]
    tokens = list(dict.fromkeys(tokens))

    if not tokens:
        return {'ok': False, 'error': 'no tokens'}

    app_obj, err = _get_firebase_app()
    if app_obj is None:
        if (PUSH_GATEWAY_URL or '').strip():
            return _gateway_send_fcm(tokens, title, body, data_payload, data_only=data_only)
        return {'ok': False, 'error': err or 'firebase unavailable', 'tokens': len(tokens)}

    success = 0
    failures = []

    invalid_token_errors = (
        'invalid registration token',
        'registration token is not a valid',
        'requested entity was not found',
        'unregistered',
        'UNREGISTERED',
    )

    for token in tokens:
        try:
            message_kwargs = {
                'token': token,
                'data': data_payload,
            }
            if data_only:
                # Room delivery is a wake-up/fetch signal. Prefer a high-priority
                # Android data message when the installed firebase-admin version
                # supports AndroidConfig. Older/vendor-copied firebase_admin
                # packages do not expose AndroidConfig; in that case a normal
                # data-only Message is still valid and must be sent instead of
                # failing before the request reaches FCM.
                android_config_cls = getattr(firebase_messaging, 'AndroidConfig', None)
                if android_config_cls is not None:
                    try:
                        message_kwargs['android'] = android_config_cls(priority='high')
                    except Exception as android_config_error:
                        app.logger.warning(
                            'FCM AndroidConfig is unavailable; sending compatible data-only message: %s',
                            android_config_error,
                        )
            else:
                message_kwargs['notification'] = firebase_messaging.Notification(
                    title=str(title or ''),
                    body=str(body or '')
                )

            try:
                msg = firebase_messaging.Message(**message_kwargs)
            except TypeError as message_error:
                # Some old firebase-admin releases have Message but do not accept
                # the android keyword. Retry without the optional platform config.
                if data_only and 'android' in message_kwargs:
                    message_kwargs.pop('android', None)
                    app.logger.warning(
                        'Installed firebase-admin does not accept AndroidConfig; '
                        'retrying data-only FCM message without it: %s',
                        message_error,
                    )
                    msg = firebase_messaging.Message(**message_kwargs)
                else:
                    raise
            firebase_messaging.send(msg, app=app_obj)
            success += 1
        except Exception as e:
            err_text = str(e)
            failures.append({'token': token, 'error': err_text})

            # Do not delete FCM tokens automatically from a send error.
            # FCM INVALID_ARGUMENT can be caused by a bad data payload key, not by
            # the token itself. Deleting here made valid device tokens disappear.
            # Token refresh/replace is handled by register-device endpoints.
            if False and any(x.lower() in err_text.lower() for x in invalid_token_errors):
                pass

    _node_discussion_debug(
        'fcm.send.finish',
        success=success,
        failures_count=len(failures),
        tokens=len(tokens),
        failure_errors=[f.get('error') for f in failures[:3]],
    )

    return {
        'ok': success > 0,
        'success': success,
        'failures': failures,
        'tokens': len(tokens),
        'via': 'local',
        'data_only': bool(data_only),
    }


def gateway_push_fcm_send():
    ok, err = _gateway_token_ok()
    if not ok:
        return jsonify({'ok': False, 'error': err}), 401
    data = request.get_json(silent=True) or {}
    tokens = data.get('tokens') if isinstance(data.get('tokens'), list) else []
    title = data.get('title') or 'Message'
    body = data.get('body') or ''
    payload = data.get('data') if isinstance(data.get('data'), dict) else {}
    data_only = bool(data.get('data_only'))
    app_obj, fb_err = _get_firebase_app()
    if app_obj is None:
        return jsonify({'ok': False, 'error': fb_err or 'firebase unavailable'}), 503
    result = _send_fcm_to_tokens(tokens, title, body, payload, data_only=data_only)
    result['gateway'] = True
    return jsonify(result), (200 if result.get('ok') else 400)


def gateway_push_user_send():
    ok, err = _gateway_token_ok()
    if not ok:
        return jsonify({'ok': False, 'error': err}), 401
    data = request.get_json(silent=True) or {}
    user_key = (data.get('user_key') or '').strip()
    if not user_key:
        return jsonify({'ok': False, 'error': 'user_key is required'}), 400
    title = data.get('title') or 'Direct message'
    body = data.get('body') or ''
    payload = data.get('data') if isinstance(data.get('data'), dict) else {}
    payload.setdefault('user_key', user_key)
    result = send_message_to_user_internal(user_key, title, body, payload)
    result['gateway'] = True
    return jsonify(result), (200 if result.get('ok') else 400)


def gateway_push_device_send():
    ok, err = _gateway_token_ok()
    if not ok:
        return jsonify({'ok': False, 'error': err}), 401
    data = request.get_json(silent=True) or {}
    device_uid = (data.get('device_uid') or '').strip()
    if not device_uid:
        return jsonify({'ok': False, 'error': 'device_uid is required'}), 400
    title = data.get('title') or 'Direct message'
    body = data.get('body') or ''
    payload = data.get('data') if isinstance(data.get('data'), dict) else {}
    payload.setdefault('device_uid', device_uid)
    result = send_message_to_device_internal(device_uid, title, body, payload)
    result['gateway'] = True
    return jsonify(result), (200 if result.get('ok') else 400)


def register_my_device():
    api_user = getattr(g, 'api_user', None)
    data = request.get_json(silent=True) or {}
    device_uid = (data.get('device_uid') or data.get('uid') or data.get('android_id') or '').strip()
    if not device_uid:
        return jsonify({'error': 'device_uid is required'}), 400
    android_id = (data.get('android_id') or device_uid).strip()
    device_model = (data.get('device_model') or '').strip()
    fcm_token = (data.get('fcm_token') or data.get('token') or '').strip()
    ud = UserDevice.query.filter_by(user_id=api_user.id, android_id=android_id).first()
    if not ud:
        ud = UserDevice(user_id=api_user.id, android_id=android_id)
        db.session.add(ud)
    ud.device_uid = device_uid
    ud.device_model = device_model
    if fcm_token:
        ud.token = fcm_token
    ud.extra_json = data
    ud.last_connected = datetime.now(timezone.utc)
    db.session.commit()
    return jsonify({'ok': True, 'user_id': api_user.id, 'device_uid': device_uid, 'android_id': android_id})


def push_user_message(user_key):
    data = request.get_json(silent=True) or {}
    if user_key == "_server":
        return handle_server_user_message(data)

    if not isinstance(data, dict):
        data = {}

    explicit_sender = data.get('sender_user')
    sender_display_name = _get_sender_display_name(explicit_sender)
    title = data.get('title') or sender_display_name or 'Direct message'
    body = data.get('body') or data.get('message') or data.get('text') or 'New message'

    raw_payload = data.get('data')
    if isinstance(raw_payload, dict):
        payload = dict(raw_payload)
    elif raw_payload is not None:
        payload = raw_payload
    else:
        # Android/mobile clients sometimes POST the node message itself as the
        # top-level JSON body to /api/user/<user_key>/messages instead of nesting
        # it under data. Do not strip that payload: Received Nodes relies on the
        # same node_id/download_url that is delivered to the device. Ordinary
        # non-node messages keep the old empty-payload behaviour.
        top_type_for_payload = str(data.get('type') or data.get('message_type') or '').strip().lower()
        node_marker_keys = (
            'download_url', '_download_url', 'raw_node_url', 'node_url',
            'thread_ref', 'node_id', 'node_uid', 'raw_node_id',
        )
        is_top_level_node_payload = (
            top_type_for_payload in {'node', 'node_download', 'raw_node', 'raw-node', 'node_message'}
            or any(str(data.get(k) or '').strip() for k in node_marker_keys)
        )
        payload = dict(data) if is_top_level_node_payload else raw_payload

    # Keep ordinary /api/user/.../messages unchanged.
    # Only when the caller explicitly marks node_discussion do we copy top-level
    # node fields into payload so the history hook can record the discussion.
    top_thread_type = str(data.get('thread_type') or '').strip()
    payload_thread_type = str(payload.get('thread_type') or '').strip() if isinstance(payload, dict) else ''
    top_type = str(data.get('type') or '').strip()
    payload_type = str(payload.get('type') or '').strip() if isinstance(payload, dict) else ''

    is_node_discussion = (
        top_thread_type == 'node_discussion'
        or payload_thread_type == 'node_discussion'
        or top_type == 'node_discussion_message'
        or payload_type == 'node_discussion_message'
    )

    if is_node_discussion:
        if not isinstance(payload, dict):
            payload = {}
        payload['thread_type'] = 'node_discussion'
        payload.setdefault('type', 'node_discussion_message')

        for key in ('node_id', 'node_uid', '_id', 'raw_node_id', 'thread_ref', 'raw_node_url', 'download_url'):
            if data.get(key) not in (None, '') and payload.get(key) in (None, ''):
                payload[key] = data.get(key)

        if payload.get('node_id') in (None, ''):
            payload['node_id'] = payload.get('node_uid') or payload.get('_id') or payload.get('raw_node_id')
        if payload.get('node_uid') in (None, ''):
            payload['node_uid'] = payload.get('node_id')
        if payload.get('text') in (None, ''):
            payload['text'] = data.get('text') or data.get('message') or data.get('body') or ''

        if explicit_sender and payload.get('sender_user') in (None, ''):
            payload['sender_user'] = explicit_sender
        if sender_display_name and payload.get('sender_display_name') in (None, ''):
            payload['sender_display_name'] = sender_display_name

    sender_user = _get_sender_user(explicit_sender)

    result = send_message_to_user_global(user_key, title, body, payload, sender_user=sender_user)
    if isinstance(result, dict):
        if sender_user:
            result.setdefault('sender_user', sender_user)
        if sender_display_name:
            result.setdefault('sender_display_name', sender_display_name)

    return jsonify({'ok': bool(result.get('ok')), 'user_key': user_key, 'result': result}), (200 if result.get('ok') else 400)


def api_create_group():
    data = request.get_json(silent=True) or {}
    api_user = getattr(g, 'api_user', None)
    current_user_key = _normalize_user_key(getattr(api_user, 'email', None))

    title = str(data.get('title') or '').strip()
    members = _normalize_member_user_keys(data.get('members'), include_user_key=current_user_key)

    if not title:
        return jsonify({'ok': False, 'error': 'title is required'}), 400
    if not members:
        return jsonify({'ok': False, 'error': 'members must contain at least one user'}), 400

    group = MessageGroup(
        group_id=_make_group_id(),
        title=title,
        created_by=current_user_key or None,
    )
    db.session.add(group)
    db.session.flush()

    for member_key in members:
        db.session.add(MessageGroupMember(group_id=group.group_id, user_key=member_key))

    db.session.commit()
    return jsonify({'group_id': group.group_id, 'title': group.title or ''}), 201


def api_list_groups():
    api_user = getattr(g, 'api_user', None)
    current_user_key = _normalize_user_key(getattr(api_user, 'email', None))
    groups = MessageGroup.query.join(
        MessageGroupMember,
        MessageGroupMember.group_id == MessageGroup.group_id,
    ).filter(
        sa.func.lower(MessageGroupMember.user_key) == current_user_key.lower()
    ).order_by(MessageGroup.updated_at.desc(), MessageGroup.created_at.desc()).all()

    items = [_serialize_group(group) for group in groups]
    return jsonify({'ok': True, 'count': len(items), 'groups': items})


def api_get_group(group_id):
    api_user = getattr(g, 'api_user', None)
    current_user_key = _normalize_user_key(getattr(api_user, 'email', None))
    group = MessageGroup.query.filter_by(group_id=_normalize_group_id(group_id)).first()
    if not group:
        return jsonify({'ok': False, 'error': 'group_not_found', 'group_id': _normalize_group_id(group_id)}), 404
    if not _user_can_access_group(current_user_key, group.group_id):
        return jsonify({'ok': False, 'error': 'forbidden', 'group_id': group.group_id}), 403
    return jsonify({'ok': True, 'group': _serialize_group(group, include_members=True)})


def api_get_group_members(group_id):
    api_user = getattr(g, 'api_user', None)
    current_user_key = _normalize_user_key(getattr(api_user, 'email', None))
    normalized_group_id = _normalize_group_id(group_id)
    group = MessageGroup.query.filter_by(group_id=normalized_group_id).first()
    if not group:
        return jsonify({'ok': False, 'error': 'group_not_found', 'group_id': normalized_group_id}), 404
    if not _user_can_access_group(current_user_key, normalized_group_id):
        return jsonify({'ok': False, 'error': 'forbidden', 'group_id': normalized_group_id}), 403

    members = _get_group_member_keys(normalized_group_id)
    return jsonify({'ok': True, 'group_id': normalized_group_id, 'title': group.title or '', 'count': len(members), 'members': members})


def api_add_group_members(group_id):
    api_user = getattr(g, 'api_user', None)
    current_user_key = _normalize_user_key(getattr(api_user, 'email', None))
    normalized_group_id = _normalize_group_id(group_id)
    group = MessageGroup.query.filter_by(group_id=normalized_group_id).first()
    if not group:
        return jsonify({'ok': False, 'error': 'group_not_found', 'group_id': normalized_group_id}), 404
    if not _user_can_access_group(current_user_key, normalized_group_id):
        return jsonify({'ok': False, 'error': 'forbidden', 'group_id': normalized_group_id}), 403

    data = request.get_json(silent=True) or {}
    members = _normalize_member_user_keys(data.get('members'))
    if not members:
        return jsonify({'ok': False, 'error': 'members must be a non-empty list', 'group_id': normalized_group_id}), 400

    existing = {user_key.lower() for user_key in _get_group_member_keys(normalized_group_id)}
    added = []
    for member_key in members:
        if member_key.lower() in existing:
            continue
        db.session.add(MessageGroupMember(group_id=normalized_group_id, user_key=member_key))
        existing.add(member_key.lower())
        added.append(member_key)

    group.updated_at = datetime.now(timezone.utc)
    db.session.commit()
    return jsonify({
        'ok': True,
        'group_id': normalized_group_id,
        'added_members': added,
        'members': _get_group_member_keys(normalized_group_id),
    })


def api_remove_group_member(group_id, user_key):
    api_user = getattr(g, 'api_user', None)
    current_user_key = _normalize_user_key(getattr(api_user, 'email', None))
    normalized_group_id = _normalize_group_id(group_id)
    normalized_user_key = _normalize_user_key(user_key)

    group = MessageGroup.query.filter_by(group_id=normalized_group_id).first()
    if not group:
        return jsonify({'ok': False, 'error': 'group_not_found', 'group_id': normalized_group_id}), 404
    if not _user_can_access_group(current_user_key, normalized_group_id):
        return jsonify({'ok': False, 'error': 'forbidden', 'group_id': normalized_group_id}), 403

    members_before = _get_group_member_keys(normalized_group_id)
    if len(members_before) <= 1 and any(m.lower() == normalized_user_key.lower() for m in members_before):
        return jsonify({'ok': False, 'error': 'group_must_have_at_least_one_member', 'group_id': normalized_group_id}), 400

    membership = MessageGroupMember.query.filter(
        MessageGroupMember.group_id == normalized_group_id,
        sa.func.lower(MessageGroupMember.user_key) == normalized_user_key.lower(),
    ).first()
    if not membership:
        return jsonify({'ok': False, 'error': 'member_not_found', 'group_id': normalized_group_id, 'user_key': normalized_user_key}), 404

    db.session.delete(membership)
    group.updated_at = datetime.now(timezone.utc)
    db.session.commit()
    return jsonify({
        'ok': True,
        'group_id': normalized_group_id,
        'removed_user': normalized_user_key,
        'members': _get_group_member_keys(normalized_group_id),
    })


def api_push_group_message(group_id):
    api_user = getattr(g, 'api_user', None)
    current_user_key = _normalize_user_key(getattr(api_user, 'email', None))
    normalized_group_id = _normalize_group_id(group_id)

    group = MessageGroup.query.filter_by(group_id=normalized_group_id).first()
    if not group:
        return jsonify({'ok': False, 'error': 'group_not_found', 'group_id': normalized_group_id}), 404
    if not _user_can_access_group(current_user_key, normalized_group_id):
        return jsonify({'ok': False, 'error': 'forbidden', 'group_id': normalized_group_id}), 403

    data = request.get_json(silent=True) or {}
    explicit_sender = data.get('sender_user')
    sender_display_name = _get_sender_display_name(explicit_sender)
    title = data.get('title') or sender_display_name or group.title or 'Group message'
    body = data.get('body') or data.get('message') or 'New message'
    payload = data.get('data') if isinstance(data.get('data'), dict) else {}
    sender_user = _get_sender_user(explicit_sender)

    result = send_message_to_group_global(normalized_group_id, title, body, payload, sender_user=sender_user)
    if isinstance(result, dict):
        result.setdefault('group_id', normalized_group_id)
        result.setdefault('group_title', group.title or '')
        if sender_user:
            result.setdefault('sender_user', sender_user)
        if sender_display_name:
            result.setdefault('sender_display_name', sender_display_name)

    return jsonify({'ok': bool(result.get('ok')), 'group_id': normalized_group_id, 'title': group.title or '', 'result': result}), (200 if result.get('ok') else 400)


def api_group_messages_history(group_id):
    api_user = getattr(g, 'api_user', None)
    current_user_key = _normalize_user_key(getattr(api_user, 'email', None))
    normalized_group_id = _normalize_group_id(group_id)
    if not _user_can_access_group(current_user_key, normalized_group_id):
        group_exists = MessageGroup.query.filter_by(group_id=normalized_group_id).first() is not None
        if not group_exists:
            return jsonify({'ok': False, 'error': 'group_not_found', 'group_id': normalized_group_id}), 404
        return jsonify({'ok': False, 'error': 'forbidden', 'group_id': normalized_group_id}), 403

    limit = request.args.get('limit', 100)
    before = request.args.get('before')
    payload, status = _get_group_messages_history_impl(normalized_group_id, limit=limit, before=before)
    return jsonify(payload), status


def push_device_message(device_uid):
    data = request.get_json(silent=True) or {}
    title = data.get('title') or 'Direct message'
    body = data.get('body') or data.get('message') or 'New message'
    payload = data.get('data')
    sender_user = _get_sender_user()
    result = send_message_to_device_global(device_uid, title, body, payload, sender_user=sender_user)
    return jsonify({'ok': bool(result.get('ok')), 'device_uid': device_uid, 'result': result}), (200 if result.get('ok') else 400)


def web_push_user_message(user_key):
    data = request.get_json(silent=True) or {}
    explicit_sender = data.get('sender_user')
    sender_display_name = _get_sender_display_name(explicit_sender)
    title = data.get('title') or sender_display_name or 'Direct message'
    body = data.get('body') or data.get('message') or 'New message'
    payload = data.get('data')
    sender_user = _get_sender_user(explicit_sender)
    
    result = send_message_to_user_global(user_key, title, body, payload, sender_user=sender_user)
    if isinstance(result, dict):
        if sender_user:
            result.setdefault('sender_user', sender_user)
        if sender_display_name:
            result.setdefault('sender_display_name', sender_display_name)
    return jsonify({'ok': bool(result.get('ok')), 'user_key': user_key, 'result': result}), (200 if result.get('ok') else 400)


def normalize_server_message(raw_data):
    """Accept both direct node input and push envelope formats."""
    raw_data = raw_data if isinstance(raw_data, dict) else {}
    inner = raw_data.get("data") if isinstance(raw_data.get("data"), dict) else None

    if inner and (
        "node_id" in inner
        or "download_url" in inner
        or str(inner.get("type") or "").strip().lower() in {"node_input", "node-input", "nodeinput"}
    ):
        msg = dict(inner)
        msg["_envelope"] = {
            "title": raw_data.get("title"),
            "body": raw_data.get("body"),
            "sender_user": raw_data.get("sender_user"),
            "sender_display_name": raw_data.get("sender_display_name"),
            "_client_message_id": raw_data.get("_client_message_id"),
        }
        for key in ("sender_user", "sender_display_name", "_client_message_id"):
            if msg.get(key) in (None, "") and raw_data.get(key) not in (None, ""):
                msg[key] = raw_data.get(key)
        return msg

    return dict(raw_data)


def _server_message_type_is_node_input(value):
    return str(value or "").strip().lower() in {"node_input", "node-input", "nodeinput"}


def handle_server_user_message(data):
    """Handle POST /api/user/_server/messages without forwarding to a user/device."""
    msg = normalize_server_message(data)

    if not _server_message_type_is_node_input(msg.get("type")):
        return jsonify({
            "status": False,
            "ok": False,
            "error": "Unsupported server message type",
            "type": msg.get("type"),
        }), 400

    node_id = str(msg.get("node_id") or msg.get("node_uid") or msg.get("_id") or "").strip()
    if not node_id:
        return jsonify({
            "status": False,
            "ok": False,
            "error": "node_id is required",
        }), 400
    msg.setdefault("node_id", node_id)

    try:
        ctx = resolve_server_node_context(msg)
        if not ctx:
            return jsonify({
                "status": False,
                "ok": False,
                "error": "Node not found",
                "node_id": node_id,
                "download_url": msg.get("download_url"),
            }), 404

        result = execute_server_node_event(
            ctx=ctx,
            event_name=SERVER_INPUT_EVENT,
            listener=SERVER_INPUT_LISTENER,
            message_data=msg,
        )

        return jsonify({
            "status": True,
            "ok": True,
            "handled": True,
            "node_id": node_id,
            "mode": ctx.get("mode"),
            "class_name": ctx.get("class_name"),
            "config_uid": ctx.get("config_uid"),
            "result": result,
        })

    except Exception as e:
        traceback.print_exc()
        return jsonify({
            "status": False,
            "ok": False,
            "error": str(e),
            "error_type": e.__class__.__name__,
        }), 500


def parse_node_ref(node_id):
    """Parse id like <config_uid>$<class_name>$<internal_id>."""
    node_id = str(node_id or "").strip()
    parts = node_id.split("$")

    if len(parts) >= 2:
        config_uid = parts[0].strip()
        class_name = parts[1].strip()
        candidates = [node_id]
        if len(parts) >= 3:
            candidates.append("$".join(parts[2:]))
        candidates.append(f"{config_uid}${class_name}")

        seen = set()
        candidates = [x for x in candidates if x and not (x in seen or seen.add(x))]
        return config_uid, class_name, candidates

    return None, None, [node_id]


def resolve_server_node_context(message_data):
    node_id = str(message_data.get("node_id") or message_data.get("node_uid") or message_data.get("_id") or "").strip()
    download_url = str(message_data.get("download_url") or message_data.get("raw_node_url") or message_data.get("thread_ref") or "").strip()

    config_uid, class_name, node_id_candidates = parse_node_ref(node_id)

    # 1) Try local server configuration storage first.
    if config_uid and class_name:
        try:
            ctx = resolve_config_node_context(
                config_uid=config_uid,
                class_name=class_name,
                node_id_candidates=node_id_candidates,
            )
            if ctx:
                return ctx
        except Exception:
            # Do not block download_url mode because config lookup failed.
            pass

    # 2) If not found locally, try raw/download JSON.
    if download_url:
        return resolve_download_url_node_context(
            node_id=node_id,
            fallback_class_name=class_name,
            download_url=download_url,
        )

    return None


def resolve_config_node_context(config_uid, class_name, node_id_candidates):
    config = db.session.execute(
        select(Configuration).where(Configuration.uid == str(config_uid))
    ).scalar_one_or_none()
    if not config:
        return None

    class_obj = db.session.execute(
        select(ConfigClass).where(ConfigClass.config_id == config.id, ConfigClass.name == str(class_name))
    ).scalar_one_or_none()
    if not class_obj:
        return None

    ctx_tokens = None
    try:
        try:
            runtime_parsed = _build_runtime_parsed_config(config)
            ctx_tokens = _nodes_mod.set_runtime_context(str(config_uid), runtime_parsed, system_user=_runtime_system_user_payload_for_request())
        except Exception:
            ctx_tokens = None

        isolated_globals = _load_server_handlers_ns(config_uid, config) or {}
        node_class = isolated_globals.get(class_name)
        if not node_class:
            return None

        node = None
        for candidate in node_id_candidates or []:
            if not candidate:
                continue
            try:
                node = node_class.get(candidate, config_uid)
            except Exception:
                node = None
            if node is not None:
                break

        if node is None:
            return None

        # The execution function owns resetting this context.
        tokens_for_exec = ctx_tokens
        ctx_tokens = None
        return {
            "mode": "config",
            "config": config,
            "config_uid": str(config_uid),
            "class_name": str(class_name),
            "class_obj": class_obj,
            "node": node,
            "node_id": getattr(node, "_id", None),
            "_runtime_context_tokens": tokens_for_exec,
        }
    finally:
        if ctx_tokens is not None:
            try:
                _nodes_mod.reset_runtime_context(ctx_tokens)
            except Exception:
                pass


def _load_raw_node_payload_for_event(node_id=None, download_url=""):
    # Prefer direct local DB access for /api/raw-node/<id> URLs.
    for candidate in (download_url, node_id):
        try:
            payload, handled = _raw_node_payload_from_local_db(candidate)
            if handled:
                return payload, True
        except Exception:
            pass

    # Fallback: direct RawNode lookup by node_id.
    try:
        raw_id = _raw_node_id_from_download_url(download_url) or str(node_id or "").strip()
        if raw_id:
            obj = db.session.execute(select(RawNode).where(RawNode.node_id == raw_id)).scalar_one_or_none()
            if obj is not None:
                return (obj.payload_json or {}), True
    except Exception:
        pass

    return None, False


def _extract_class_json_from_node_json(node_json):
    node_json = node_json if isinstance(node_json, dict) else {}
    raw_class = node_json.get("_class") or node_json.get("class") or node_json.get("class_json")
    if isinstance(raw_class, dict):
        return raw_class
    for key in ("class_json", "_class_json", "schema", "node_class"):
        value = node_json.get(key)
        if isinstance(value, dict):
            return value
    return {}


def _extract_class_name_from_class_json(raw_class, fallback_class_name="", node_json=None):
    if isinstance(raw_class, dict):
        for key in ("name", "code", "class_name", "_name"):
            value = str(raw_class.get(key) or "").strip()
            if value:
                return value
    elif isinstance(raw_class, str):
        value = raw_class.strip()
        if value:
            try:
                return value.split("$")[-2] if value.count("$") >= 2 else value.split("$")[-1]
            except Exception:
                return value

    node_json = node_json if isinstance(node_json, dict) else {}
    for key in ("class_name", "_class_name"):
        value = str(node_json.get(key) or "").strip()
        if value:
            return value
    return str(fallback_class_name or "").strip()


class RemoteJsonNode:
    """Small NodeEx-like wrapper for JSON nodes loaded by download_url."""

    def __init__(self, node_id, node_json, download_url="", raw_node_obj=None):
        self._raw = node_json if isinstance(node_json, dict) else {}
        self._id = str(node_id or self._raw.get("_id") or self._raw.get("node_id") or self._raw.get("node_uid") or "").strip()
        self._download_url = str(download_url or "").strip()
        self._raw_node_obj = raw_node_obj
        self._config_uid, self._schema_class_name, _internal_id = parse_node_ref(self._id)
        self._data = self._normalize_data()

    def _normalize_data(self):
        data = self._raw.get("_data")
        if not isinstance(data, dict):
            data = {k: v for k, v in self._raw.items() if k not in {"_data"}}
        data = dict(data or {})
        data.setdefault("_id", self._id)
        class_info = self._raw.get("_class") or self._raw.get("class")
        if isinstance(class_info, dict):
            data.setdefault("_class", class_info.get("name") or self._raw.get("class_name") or "")
        elif isinstance(class_info, str):
            data.setdefault("_class", class_info)
        return data

    def get_data(self):
        return self._data

    def update_data(self, data_dict):
        if isinstance(data_dict, dict):
            for k, v in data_dict.items():
                if k not in {"_id", "_class"}:
                    self._data[k] = v
            self._save()

    def set_data(self, key, value):
        if key not in {"_id", "_class"}:
            self._data[key] = value
            self._save()

    def _save(self):
        self._raw["_data"] = self._data
        if self._raw_node_obj is not None:
            try:
                self._raw_node_obj.payload_json = self._raw
                self._raw_node_obj.updated_at = datetime.now(timezone.utc)
                db.session.add(self._raw_node_obj)
                db.session.commit()
                try:
                    _runtime_cache_invalidate(self._download_url)
                except Exception:
                    pass
            except Exception:
                db.session.rollback()
                raise
        return True

    def to_dict(self):
        return {
            "_id": self._id,
            "_class": self._data.get("_class"),
            "_data": self._data,
            "_download_url": self._download_url,
        }


def resolve_download_url_node_context(node_id, fallback_class_name, download_url):
    raw_node_obj = None
    node_json, loaded_local = _load_raw_node_payload_for_event(node_id=node_id, download_url=download_url)
    loaded_from = "local_raw_node" if loaded_local and node_json is not None else "http"

    if node_json is None:
        if _raw_node_id_from_download_url(download_url):
            raise RuntimeError(f"RawNode not found locally for {download_url}")
        node_json = _noda_download_json_cached(download_url)

    if not isinstance(node_json, dict):
        raise RuntimeError("download_url returned non-object JSON")

    try:
        raw_id = _raw_node_id_from_download_url(download_url) or str(node_id or "").strip()
        if raw_id:
            raw_node_obj = db.session.execute(select(RawNode).where(RawNode.node_id == raw_id)).scalar_one_or_none()
    except Exception:
        raw_node_obj = None

    class_json = _extract_class_json_from_node_json(node_json)
    class_name = _extract_class_name_from_class_json(
        node_json.get("_class") or node_json.get("class"),
        fallback_class_name=fallback_class_name,
        node_json=node_json,
    )

    node = RemoteJsonNode(
        node_id=node_id or node_json.get("_id") or node_json.get("node_id") or node_json.get("node_uid"),
        node_json=node_json,
        download_url=download_url,
        raw_node_obj=raw_node_obj,
    )
    if class_name:
        node._schema_class_name = class_name

    return {
        "mode": "download_url",
        "config": None,
        "config_uid": getattr(node, "_config_uid", None),
        "class_name": class_name,
        "class_json": class_json,
        "node": node,
        "node_id": getattr(node, "_id", None),
        "download_url": download_url,
        "loaded_from": loaded_from,
    }


def execute_server_node_event(ctx, event_name, listener, message_data):
    message_data = message_data if isinstance(message_data, dict) else {}
    semantic_payload = _extract_server_message_payload(message_data)
    input_data = {
        "event": event_name,
        "listener": listener,
        "message": message_data,
        "payload": semantic_payload,
        "sender_user": message_data.get("sender_user"),
        "sender_display_name": message_data.get("sender_display_name"),
        "node_id": message_data.get("node_id") or message_data.get("node_uid") or message_data.get("_id"),
        "download_url": message_data.get("download_url") or message_data.get("raw_node_url") or message_data.get("thread_ref"),
    }

    node = ctx.get("node") if isinstance(ctx, dict) else None
    if node is not None and listener == SERVER_INPUT_LISTENER:
        _update_node_data_message_payload(node, semantic_payload)
    elif node is not None and listener == DISCUSSION_INPUT_LISTENER:
        text = message_data.get("text")
        if text in (None, ""):
            text = _discussion_text(
                title=message_data.get("title") or "",
                body=message_data.get("body") or "",
                payload=semantic_payload if isinstance(semantic_payload, dict) else {},
            )
        image_url = message_data.get("image_url")
        if image_url in (None, "") and isinstance(semantic_payload, dict):
            image_url = semantic_payload.get("image_url") or semantic_payload.get("image") or ""
        _update_node_message_fields(
            node,
            text=text or "",
            image_url=image_url or "",
            sender_user=message_data.get("sender_user") or "",
            sender_display_name=message_data.get("sender_display_name") or "",
        )

    tokens = ctx.get("_runtime_context_tokens")
    try:
        if ctx.get("mode") == "config":
            return execute_config_node_event(ctx, event_name, listener, input_data)

        if ctx.get("mode") == "download_url":
            return execute_download_url_node_event(ctx, event_name, listener, input_data)

        raise RuntimeError(f"Unsupported node context mode: {ctx.get('mode')}")
    finally:
        if tokens is not None:
            try:
                _nodes_mod.reset_runtime_context(tokens)
            except Exception:
                pass


def execute_config_node_event(ctx, event_name, listener, input_data):
    class_obj = ctx["class_obj"]
    node = ctx["node"]

    event_obj = db.session.execute(
        select(ClassEvent).where(
            ClassEvent.class_id == class_obj.id,
            ClassEvent.event == event_name,
            ClassEvent.listener == listener,
        )
    ).scalar_one_or_none()

    if not event_obj:
        return {"event_found": False, "event": event_name, "listener": listener, "actions": []}

    actions = sorted(list(event_obj.actions), key=lambda a: (getattr(a, "order", 0) or 0, getattr(a, "id", 0) or 0))
    results = []
    for action in actions:
        results.append(execute_config_event_action(node, action, input_data, event_name=event_name, listener=listener))

    return {"event_found": True, "event": event_name, "listener": listener, "actions": results}


def execute_config_event_action(node, action, input_data, event_name='', listener=''):
    method_name = (getattr(action, "method", "") or "").strip()
    post_method_name = (getattr(action, "post_execute_method", "") or getattr(action, "postExecuteMethod", "") or "").strip()

    result = {
        "action": getattr(action, "action", "run"),
        "source": getattr(action, "source", "internal"),
        "method": method_name,
        "postExecuteMethod": post_method_name,
        "status": True,
        "data": None,
        "postExecuteData": None,
    }

    try:
        if method_name:
            result["data"] = execute_config_method(node, action, method_name, input_data, post=False)

        if post_method_name:
            post_input = {"input": input_data, "result": result["data"]}
            result["postExecuteData"] = execute_config_method(node, action, post_method_name, post_input, post=True)
        return result
    except Exception as exc:
        cfg_uid = str(getattr(node, '_config_uid', '') or '').strip()
        _record_solution_runtime_exception(
            cfg_uid, exc, source='config_event',
            class_name=str(getattr(node, '_schema_class_name', '') or node.__class__.__name__),
            node_id=str(getattr(node, '_id', '') or ''), event_name=event_name,
            method_name=(post_method_name if post_method_name and result.get('data') is not None else method_name),
            input_data=input_data, context={
                'listener': listener,
                'action': str(getattr(action, 'action', 'run') or 'run'),
                'source': str(getattr(action, 'source', 'internal') or 'internal'),
            },
        )
        raise


def execute_config_method(node, action, method_name, input_data, post=False):
    if method_name == "PythonScript":
        if post:
            script = getattr(action, "post_execute_text", "") or getattr(action, "postExecuteMethodText", "") or ""
        else:
            script = getattr(action, "method_text", "") or getattr(action, "methodText", "") or ""
        if not str(script or "").strip():
            raise RuntimeError("PythonScript action has no methodText")
        return run_inline_python_script(script, node, input_data)

    if not hasattr(node, method_name):
        raise RuntimeError(f"Method {method_name} not found in node class {node.__class__.__name__}")

    out = getattr(node, method_name)(input_data)
    if isinstance(out, tuple) and len(out) == 2:
        success, data = out
        return {"status": bool(success), "data": data}
    return out


def _event_matches(event_obj, event_name, listener):
    if not isinstance(event_obj, dict):
        return False
    return event_obj.get("event") == event_name and (event_obj.get("listener") or "") == listener


def execute_download_url_node_event(ctx, event_name, listener, input_data):
    class_json = ctx.get("class_json") or {}
    node = ctx["node"]
    events = class_json.get("events") or class_json.get("Events") or []

    event_obj = None
    for ev in events:
        if _event_matches(ev, event_name, listener):
            event_obj = ev
            break

    if not event_obj:
        return {"event_found": False, "event": event_name, "listener": listener, "actions": []}

    actions = event_obj.get("actions") or event_obj.get("Actions") or []
    results = []
    for action in actions:
        if isinstance(action, dict):
            results.append(execute_download_url_event_action(node, class_json, action, input_data))

    return {"event_found": True, "event": event_name, "listener": listener, "actions": results}


def execute_download_url_event_action(node, class_json, action, input_data):
    method_name = (action.get("method") or "").strip()
    post_method_name = (action.get("postExecuteMethod") or action.get("post_execute_method") or "").strip()

    result = {
        "action": action.get("action", "run"),
        "source": action.get("source", "internal"),
        "method": method_name,
        "postExecuteMethod": post_method_name,
        "status": True,
        "data": None,
        "postExecuteData": None,
    }

    if method_name:
        result["data"] = execute_download_url_method(
            node=node,
            class_json=class_json,
            method_name=method_name,
            action=action,
            input_data=input_data,
            script_text_keys=("methodText", "method_text", "code", "source"),
        )

    if post_method_name:
        post_input = {"input": input_data, "result": result["data"]}
        result["postExecuteData"] = execute_download_url_method(
            node=node,
            class_json=class_json,
            method_name=post_method_name,
            action=action,
            input_data=post_input,
            script_text_keys=("postExecuteMethodText", "post_execute_text", "postExecuteText", "post_code"),
        )

    return result


def execute_download_url_method(node, class_json, method_name, action, input_data, script_text_keys=("methodText", "method_text", "code", "source")):
    if method_name == "PythonScript":
        script = ""
        for key in script_text_keys:
            value = action.get(key)
            if isinstance(value, str) and value.strip():
                script = value
                break
        if not script.strip():
            raise RuntimeError("PythonScript action has no methodText/method_text/code/source")
        return run_inline_python_script(script, node, input_data)

    method_json = find_method_json(class_json, method_name)
    if method_json:
        engine = (method_json.get("engine") or "").lower()
        code = method_json.get("code") or method_json.get("source") or method_json.get("methodText") or ""
        if engine in {"python", "pythonscript", "server_python", "python_script"} or (isinstance(code, str) and code.strip()):
            return run_inline_python_script(code, node, input_data)

    if hasattr(node, method_name):
        return getattr(node, method_name)(input_data)

    raise RuntimeError(f"Method {method_name} not found in remote class JSON")


def find_method_json(class_json, method_name):
    for m in (class_json.get("methods") or class_json.get("Methods") or []):
        if not isinstance(m, dict):
            continue
        if m.get("name") == method_name or m.get("code") == method_name:
            return m
    return None


def _looks_like_http_url_text(value):
    value = (value or "").strip()
    if not value or "\n" in value or "\r" in value:
        return False
    try:
        parsed = urlparse(value)
        return parsed.scheme in {"http", "https"} and bool(parsed.netloc)
    except Exception:
        return False


def _resolve_inline_python_script_text(script):
    script = "" if script is None else str(script).strip()
    if not script:
        return script
    return _noda_load_python_script_code(script)


def _node_event_config_uid(node):
    try:
        return str(getattr(node, "_config_uid", "") or "").strip()
    except Exception:
        return ""


def run_inline_python_script(script, node, input_data):
    """
    Supports either inline Python code or an URL/S3 ref to a .py file.
    The script may set result, or define run(node, input_data) / main(node, input_data).
    """
    script = _resolve_inline_python_script_text(script)
    if not isinstance(script, str) or not script.strip():
        raise RuntimeError("Empty PythonScript")

    node_cfg_uid = _node_event_config_uid(node)
    ns = {
        "__builtins__": __builtins__,
        "json": json,
        "datetime": datetime,
        "timezone": timezone,
        "requests": requests,
        "Node": getattr(_nodes_mod, "Node", None),
        "nodes": _nodes_mod,
        "node": node,
        "self": node,
        "_data": getattr(node, "_data", {}),
        "input_data": input_data,
        "payload": input_data.get("payload") or {},
        "message": input_data.get("message") or {},
        "result": None,
        "sendTextMessage": _noda_send_text_message,
        "sendImageMessage": lambda target, text, filename: _noda_send_image_message(target, text, filename, config_uid=node_cfg_uid),
        "sendTextToNodeDiscussion": _noda_send_text_to_node_discussion,
        "sendImageToNodeDiscussion": lambda node_arg, text, filename: _noda_send_image_to_node_discussion(
            node_arg, text, filename, config_uid=_node_event_config_uid(node_arg) or node_cfg_uid
        ),
    }

    exec(script, ns, ns)

    if callable(ns.get("run")):
        out = ns["run"](node, input_data)
    elif callable(ns.get("main")):
        out = ns["main"](node, input_data)
    else:
        out = ns.get("result")

    if isinstance(out, tuple) and len(out) == 2:
        success, data = out
        return {"status": bool(success), "data": data}

    return out


def _payload_is_node_discussion(payload):
    if not isinstance(payload, dict):
        return False
    return (
        str(payload.get("thread_type") or "").strip() == "node_discussion"
        or str(payload.get("type") or "").strip() == "node_discussion_message"
    )


def _fallback_extract_node_discussion_node_id(payload):
    if not isinstance(payload, dict):
        return ""
    for key in ("node_id", "node_uid", "raw_node_id", "_id"):
        value = str(payload.get(key) or "").strip()
        if value:
            return value
    thread_ref = str(payload.get("thread_ref") or "").strip()
    if "/api/raw-node/" in thread_ref:
        return _raw_node_id_from_download_url(thread_ref)
    return ""


def _get_discussion_node_id(payload):
    try:
        value = _extract_node_discussion_node_id(payload)
        if value:
            return str(value).strip()
    except Exception:
        pass
    return _fallback_extract_node_discussion_node_id(payload)


def _discussion_download_url(payload):
    if not isinstance(payload, dict):
        return ""
    value = str(payload.get("download_url") or payload.get("raw_node_url") or "").strip()
    if value:
        return value
    thread_ref = str(payload.get("thread_ref") or "").strip()
    if thread_ref.startswith("http://") or thread_ref.startswith("https://") or "/api/raw-node/" in thread_ref:
        return thread_ref
    return ""


def _discussion_text(title='', body='', payload=None):
    payload = payload if isinstance(payload, dict) else {}
    value = payload.get("text")
    if value in (None, ""):
        value = payload.get("message")
    if value in (None, ""):
        value = payload.get("body")
    if value in (None, ""):
        value = body
    if value in (None, ""):
        value = title
    return value or ""


def _message_payload_json(value):
    """Return the incoming message payload in a JSON-friendly form."""
    if value is None:
        return {}
    if isinstance(value, str):
        raw = value.strip()
        if not raw:
            return {}
        try:
            return json.loads(raw)
        except Exception:
            return value
    try:
        # Incoming Flask JSON is already serializable, but keep this safe for
        # PythonScript/internal callers that pass datetime or other objects.
        json.dumps(value, ensure_ascii=False)
        return value
    except Exception:
        try:
            return json.loads(json.dumps(value, ensure_ascii=False, default=str))
        except Exception:
            return str(value)


def _extract_server_message_payload(message_data):
    """Extract the semantic payload for onDataMessage/onDiscussionMessage."""
    message_data = message_data if isinstance(message_data, dict) else {}
    if "payload" in message_data:
        return _message_payload_json(message_data.get("payload"))

    data = message_data.get("data")
    if isinstance(data, dict) and "payload" in data:
        return _message_payload_json(data.get("payload"))
    if data is not None:
        return _message_payload_json(data)

    return {}


def _save_node_runtime_fields(node, fields: dict) -> None:
    """Write transient message fields into node._data and persist them."""
    if node is None or not isinstance(fields, dict) or not fields:
        return
    try:
        data = getattr(node, "_data", None)
        if not isinstance(data, dict):
            get_data = getattr(node, "get_data", None)
            data = get_data() if callable(get_data) else None
        if not isinstance(data, dict):
            return

        for key, value in fields.items():
            data[key] = value

        try:
            setattr(node, "_data", data)
        except Exception:
            pass

        save = getattr(node, "_save", None)
        if callable(save):
            save()
            return

        update_data = getattr(node, "update_data", None)
        if callable(update_data):
            update_data(fields)
    except Exception as e:
        print("Node runtime message field update failed:", e, flush=True)


def _update_node_message_fields(node, text='', image_url='', sender_user='', sender_display_name=''):
    fields = {
        # Contract expected by onDiscussionMessage handlers.
        "_message_text": text or "",
        "_message_image_url": image_url or "",
        "_message_sender_user": sender_user or "",
        "_message_sender_user_display_name": sender_display_name or "",

        # Backward-compatible aliases from the previous implementation.
        "_last_input_text": text or "",
        "_last_input_image_url": image_url or "",
        "_last_input_sender_user": sender_user or "",
        "_last_input_sender_display_name": sender_display_name or "",
    }
    _save_node_runtime_fields(node, fields)


def _update_node_data_message_payload(node, payload=None):
    _save_node_runtime_fields(node, {"_message_payload": _message_payload_json(payload)})


def handle_server_discussion_message(*, target_type, target_id, title='', body='', payload=None, sender_user=None):
    payload = payload if isinstance(payload, dict) else {}
    if not _payload_is_node_discussion(payload):
        return None

    resolved_sender_user = _get_sender_user(sender_user or payload.get("sender_user"))
    # Messages produced by PythonScript helpers must not recursively invoke the same handler.
    if str(resolved_sender_user or "").strip().lower() == SCRIPT_HANDLER_SENDER.lower():
        return None

    node_id = _get_discussion_node_id(payload)
    if not node_id:
        return None

    download_url = _discussion_download_url(payload)
    text = _discussion_text(title=title, body=body, payload=payload)
    image_url = payload.get("image_url") or payload.get("image") or ""
    sender_display_name = payload.get("sender_display_name") or _get_sender_display_name(resolved_sender_user)

    msg = {
        "type": "node_input",
        "node_id": node_id,
        "node_uid": payload.get("node_uid") or node_id,
        "download_url": download_url,
        "raw_node_url": payload.get("raw_node_url"),
        "payload": payload,
        "message": payload,
        "text": text,
        "image": payload.get("image"),
        "image_url": payload.get("image_url"),
        "target_type": target_type,
        "target_id": target_id,
        "sender_user": resolved_sender_user,
        "sender_display_name": sender_display_name,
        "_client_message_id": payload.get("_client_message_id") or payload.get("client_message_id"),
    }

    ctx = resolve_server_node_context(msg)
    if not ctx:
        return None

    node = ctx.get("node")
    if node is not None:
        _update_node_message_fields(
            node,
            text=text,
            image_url=image_url,
            sender_user=resolved_sender_user,
            sender_display_name=sender_display_name,
        )

    return execute_server_node_event(
        ctx=ctx,
        event_name=DISCUSSION_INPUT_EVENT,
        listener=DISCUSSION_INPUT_LISTENER,
        message_data=msg,
    )


def _maybe_trigger_node_discussion_input_from_payload(*, target_type, target_id, title='', body='', payload=None, sender_user=None):
    try:
        if not _payload_is_node_discussion(payload):
            return None
        return handle_server_discussion_message(
            target_type=target_type,
            target_id=target_id,
            title=title,
            body=body,
            payload=payload,
            sender_user=sender_user,
        )
    except Exception as e:
        print('Node discussion input hook failed:', e)
        return None


def web_push_device_message(device_uid):
    data = request.get_json(silent=True) or {}
    title = data.get('title') or 'Direct message'
    body = data.get('body') or data.get('message') or 'New message'
    payload = data.get('data')
    explicit_sender = data.get('sender_user')
    sender_user = _get_sender_user(explicit_sender)
    result = send_message_to_device_global(device_uid, title, body, payload, sender_user=sender_user)
    return jsonify({'ok': bool(result.get('ok')), 'device_uid': device_uid, 'result': result}), (200 if result.get('ok') else 400)


def _normalize_device_uid(value):
    return str(value or '').strip()


def _normalize_user_key(value):
    return str(value or '').strip()


def _resolve_sender_display_name(sender_user=None, payload=None):
    if isinstance(payload, dict):
        payload_name = str(payload.get('sender_display_name') or '').strip()
        if payload_name:
            return payload_name
    return _get_sender_display_name(sender_user)


def _serialize_outgoing_message(msg, device_uid=None, group_title_map=None):
    payload = msg.payload_json if isinstance(msg.payload_json, dict) else {}
    group_id = None
    group_title = None
    if str(msg.target_type or '').strip() == 'group':
        group_id = _normalize_group_id(msg.target_id or payload.get('group_id')) or None
        payload_title = str(payload.get('group_title') or '').strip()
        map_title = str((group_title_map or {}).get(group_id) or '').strip() if group_id else ''
        group_title = payload_title or map_title or None

    msg_type = str(payload.get('type') or '').strip() or None
    text_value = payload.get('text')
    if text_value is None:
        text_value = msg.body or ''

    return {
        'client_message_id': msg.client_message_id,
        'title': msg.title or '',
        'body': msg.body or '',
        'data': payload,
        'status': msg.status,
        'target_type': msg.target_type,
        'target_id': msg.target_id,
        'sender_user': msg.sender_user,
        'sender_display_name': _resolve_sender_display_name(msg.sender_user, payload),
        'group_id': group_id,
        'group_title': group_title,
        'type': msg_type,
        'text': text_value,
        'created_at': msg.created_at.isoformat() if msg.created_at else None,
        'accepted_at': msg.accepted_at.isoformat() if msg.accepted_at else None,
        'pushed_at': msg.pushed_at.isoformat() if msg.pushed_at else None,
        'ack_at': msg.ack_at.isoformat() if msg.ack_at else None,
        'last_error': msg.last_error,
        'device_uid': device_uid,
        'acked_for_device': False,
    }


def _list_pending_user_messages_impl(user_key, device_uid, limit=200, since=None):
    user_key = _normalize_user_key(user_key)
    device_uid = _normalize_device_uid(device_uid)
    if not user_key:
        return {'ok': False, 'error': 'user_key is required'}, 400
    if not device_uid:
        return {'ok': False, 'error': 'device_uid is required'}, 400

    try:
        limit = int(limit or 200)
    except Exception:
        limit = 200
    if limit <= 0:
        limit = 200
    if limit > 1000:
        limit = 1000

    _node_discussion_debug('pending.start', user_key=user_key, device_uid=device_uid, limit=limit, since=since)

    group_ids = [row.group_id for row in MessageGroupMember.query.filter(
        sa.func.lower(MessageGroupMember.user_key) == user_key.lower()
    ).all() if _normalize_group_id(row.group_id)]

    query = OutgoingMessageLog.query.filter(
        sa.or_(
            sa.and_(OutgoingMessageLog.target_type == 'user', OutgoingMessageLog.target_id == user_key),
            sa.and_(OutgoingMessageLog.target_type == 'group', OutgoingMessageLog.target_id.in_(group_ids)) if group_ids else sa.false(),
        )
    )

    since_dt = None
    if since:
        try:
            since_dt = datetime.fromisoformat(str(since).replace('Z', '+00:00'))
        except Exception:
            return {'ok': False, 'error': 'invalid_since', 'details': 'Use ISO datetime'}, 400

    if since_dt is not None:
        query = query.filter(
            sa.or_(
                OutgoingMessageLog.accepted_at >= since_dt,
                OutgoingMessageLog.pushed_at >= since_dt,
                OutgoingMessageLog.created_at >= since_dt,
            )
        )

    ack_exists = sa.exists().where(sa.and_(
        OutgoingMessageDeviceAck.message_id == OutgoingMessageLog.id,
        OutgoingMessageDeviceAck.device_uid == device_uid,
    ))
    query = query.filter(~ack_exists)

    messages = query.order_by(
        OutgoingMessageLog.accepted_at.desc().nullslast(),
        OutgoingMessageLog.created_at.desc()
    ).limit(limit).all()

    _node_discussion_debug(
        'pending.query_result',
        user_key=user_key,
        device_uid=device_uid,
        count=len(messages),
        group_ids=group_ids,
        messages=[
            {
                'client_message_id': m.client_message_id,
                'target_type': m.target_type,
                'target_id': m.target_id,
                'status': m.status,
                'payload_type': (m.payload_json or {}).get('type') if isinstance(m.payload_json, dict) else None,
                'thread_type': (m.payload_json or {}).get('thread_type') if isinstance(m.payload_json, dict) else None,
                'node_id': (m.payload_json or {}).get('node_id') if isinstance(m.payload_json, dict) else None,
            }
            for m in messages[:10]
        ],
    )

    group_title_map = {}
    effective_group_ids = sorted({_normalize_group_id(msg.target_id) for msg in messages if str(msg.target_type or '').strip() == 'group' and _normalize_group_id(msg.target_id)})
    if effective_group_ids:
        groups = MessageGroup.query.filter(MessageGroup.group_id.in_(effective_group_ids)).all()
        group_title_map = {group.group_id: group.title or '' for group in groups}

    items = [_serialize_outgoing_message(msg, device_uid=device_uid, group_title_map=group_title_map) for msg in messages]

    return {
        'ok': True,
        'user_key': user_key,
        'device_uid': device_uid,
        'count': len(items),
        'messages': items,
    }, 200


def _ack_message_impl(client_message_id, ack_by=None, ack_payload=None, device_uid=None, user_key=None):
    client_message_id = str(client_message_id or '').strip()
    if not client_message_id:
        return {'ok': False, 'error': 'client_message_id is required'}, 400

    msg = OutgoingMessageLog.query.filter_by(client_message_id=client_message_id).first()
    if not msg:
        return {'ok': False, 'error': 'message_not_found', 'client_message_id': client_message_id}, 404

    ack_payload = ack_payload if isinstance(ack_payload, dict) else {}
    ack_by = _normalize_user_key(ack_by) or None
    device_uid = _normalize_device_uid(device_uid or ack_payload.get('device_uid'))
    user_key = _normalize_user_key(user_key or ack_payload.get('user_key'))

    if not user_key:
        try:
            api_user = getattr(g, 'api_user', None)
            if api_user and getattr(api_user, 'email', None):
                user_key = _normalize_user_key(api_user.email)
        except Exception:
            pass

    if msg.target_type == 'user':
        expected_user = _normalize_user_key(msg.target_id)
        if not device_uid:
            return {'ok': False, 'error': 'device_uid is required', 'client_message_id': client_message_id}, 400
        if user_key and expected_user and user_key.lower() != expected_user.lower():
            return {'ok': False, 'error': 'forbidden', 'client_message_id': client_message_id}, 403
        if ack_by and expected_user and ack_by.lower() != expected_user.lower():
            return {'ok': False, 'error': 'forbidden', 'client_message_id': client_message_id}, 403

        device_ack = OutgoingMessageDeviceAck.query.filter_by(message_id=msg.id, device_uid=device_uid).first()
        already_acked = bool(device_ack and device_ack.ack_at)
        now = datetime.now(timezone.utc)
        if not device_ack:
            device_ack = OutgoingMessageDeviceAck(
                message_id=msg.id,
                client_message_id=msg.client_message_id,
                user_key=expected_user or user_key or '',
                device_uid=device_uid,
                ack_at=now,
                ack_by=ack_by,
                ack_payload=ack_payload,
            )
            db.session.add(device_ack)
        elif not already_acked:
            device_ack.ack_at = now
            device_ack.ack_by = ack_by
            device_ack.ack_payload = ack_payload

        msg.last_error = None
        db.session.commit()

        sender_user = str(msg.sender_user or '').strip() or None
        original_payload = msg.payload_json if isinstance(msg.payload_json, dict) else {}
        original_type = str(original_payload.get('type') or '').strip().lower()
        ack_target_user = expected_user or user_key or None
        should_notify_sender = (
            bool(sender_user)
            and original_type != 'message_ack'
        )
        if should_notify_sender:
            ack_notice_payload = {
                'type': 'message_ack',
                '_client_message_id': client_message_id,
                'device_uid': device_uid,
            }
            if ack_target_user:
                ack_notice_payload['user_key'] = sender_user
                ack_notice_payload['ack_user'] = ack_target_user
                ack_notice_payload['target_user'] = ack_target_user
            if ack_by:
                ack_notice_payload['ack_by'] = ack_by
            if device_ack and device_ack.ack_at:
                ack_notice_payload['ack_at'] = device_ack.ack_at.isoformat()
                ack_notice_payload['received_at'] = int(device_ack.ack_at.timestamp())
            if isinstance(ack_payload, dict) and ack_payload:
                ack_notice_payload['ack_payload_json'] = json.dumps(ack_payload, ensure_ascii=False)

            try:
                send_message_to_user_global(
                    sender_user,
                    'Message acknowledged',
                    '',
                    ack_notice_payload,
                    sender_user=ack_target_user or ack_by,
                )
            except Exception:
                app.logger.exception('Failed to notify sender about ack for %s', client_message_id)

        return {
            'ok': True,
            'client_message_id': client_message_id,
            'status': msg.status,
            'ack_at': device_ack.ack_at.isoformat() if device_ack and device_ack.ack_at else None,
            'received_at': int(device_ack.ack_at.timestamp()) if device_ack and device_ack.ack_at else None,
            'ack_by': device_ack.ack_by if device_ack else ack_by,
            'already_acked': already_acked,
            'device_uid': device_uid,
            'user_key': expected_user or user_key,
            'group_id': None,
        }, 200

    if msg.target_type == 'group':
        expected_group_id = _normalize_group_id(msg.target_id)
        ack_user = _normalize_user_key(ack_by or user_key)
        if not expected_group_id:
            return {'ok': False, 'error': 'group_id is required', 'client_message_id': client_message_id}, 400
        if not device_uid:
            return {'ok': False, 'error': 'device_uid is required', 'client_message_id': client_message_id}, 400
        if not ack_user:
            return {'ok': False, 'error': 'user_key is required', 'client_message_id': client_message_id, 'group_id': expected_group_id}, 400
        if not _user_can_access_group(ack_user, expected_group_id):
            return {'ok': False, 'error': 'forbidden', 'client_message_id': client_message_id, 'group_id': expected_group_id}, 403

        device_ack = OutgoingMessageDeviceAck.query.filter_by(message_id=msg.id, device_uid=device_uid).first()
        already_acked = bool(device_ack and device_ack.ack_at)
        now = datetime.now(timezone.utc)
        if not device_ack:
            device_ack = OutgoingMessageDeviceAck(
                message_id=msg.id,
                client_message_id=msg.client_message_id,
                user_key=ack_user,
                device_uid=device_uid,
                ack_at=now,
                ack_by=ack_by or ack_user,
                ack_payload=ack_payload,
            )
            db.session.add(device_ack)
        elif not already_acked:
            device_ack.user_key = device_ack.user_key or ack_user
            device_ack.ack_at = now
            device_ack.ack_by = ack_by or ack_user
            device_ack.ack_payload = ack_payload

        msg.last_error = None
        msg.ack_at = device_ack.ack_at
        msg.ack_by = device_ack.ack_by
        msg.ack_payload = ack_payload
        db.session.commit()

        sender_user = str(msg.sender_user or '').strip() or None
        original_payload = msg.payload_json if isinstance(msg.payload_json, dict) else {}
        original_type = str(original_payload.get('type') or '').strip().lower()
        group_title = str(original_payload.get('group_title') or '').strip()
        if not group_title:
            group = MessageGroup.query.filter_by(group_id=expected_group_id).first()
            if group:
                group_title = group.title or ''

        should_notify_sender = bool(sender_user) and original_type != 'message_ack'
        if should_notify_sender:
            ack_notice_payload = {
                'type': 'message_ack',
                '_client_message_id': client_message_id,
                'device_uid': device_uid,
                'user_key': sender_user,
                'ack_user': ack_user,
                'target_user': ack_user,
                'group_id': expected_group_id,
            }
            if group_title:
                ack_notice_payload['group_title'] = group_title
            if ack_by or ack_user:
                ack_notice_payload['ack_by'] = ack_by or ack_user
            if device_ack and device_ack.ack_at:
                ack_notice_payload['ack_at'] = device_ack.ack_at.isoformat()
                ack_notice_payload['received_at'] = int(device_ack.ack_at.timestamp())
            if isinstance(ack_payload, dict) and ack_payload:
                ack_notice_payload['ack_payload_json'] = json.dumps(ack_payload, ensure_ascii=False)

            try:
                send_message_to_user_global(
                    sender_user,
                    'Message acknowledged',
                    '',
                    ack_notice_payload,
                    sender_user=ack_user,
                )
            except Exception:
                app.logger.exception('Failed to notify sender about group ack for %s', client_message_id)

        return {
            'ok': True,
            'client_message_id': client_message_id,
            'status': msg.status,
            'ack_at': device_ack.ack_at.isoformat() if device_ack and device_ack.ack_at else None,
            'received_at': int(device_ack.ack_at.timestamp()) if device_ack and device_ack.ack_at else None,
            'ack_by': device_ack.ack_by if device_ack else (ack_by or ack_user),
            'already_acked': already_acked,
            'device_uid': device_uid,
            'user_key': ack_user,
            'group_id': expected_group_id,
        }, 200

    already_acked = bool(msg.ack_at)
    if not already_acked:
        msg.ack_at = datetime.now(timezone.utc)
        msg.ack_by = ack_by
        msg.ack_payload = ack_payload
        msg.status = 'acked'
        msg.last_error = None
        db.session.commit()

    return {
        'ok': True,
        'client_message_id': client_message_id,
        'status': msg.status,
        'ack_at': msg.ack_at.isoformat() if msg.ack_at else None,
        'received_at': int(msg.ack_at.timestamp()) if msg.ack_at else None,
        'ack_by': msg.ack_by,
        'already_acked': already_acked,
        'device_uid': device_uid or None,
        'user_key': user_key or None,
        'group_id': _normalize_group_id(msg.target_id) if str(msg.target_type or '').strip() == 'group' else None,
    }, 200


def webapi_message_ack(client_message_id):
    data = request.get_json(silent=True) or {}
    ack_by = getattr(current_user, 'email', None)
    device_uid = data.get('device_uid') or request.args.get('device_uid')
    payload, status = _ack_message_impl(
        client_message_id,
        ack_by=ack_by,
        ack_payload=data,
        device_uid=device_uid,
        user_key=ack_by,
    )
    return jsonify(payload), status


def api_message_ack(client_message_id):
    data = request.get_json(silent=True) or {}
    device_uid = data.get('device_uid') or request.args.get('device_uid')
    user_key = data.get('user_key') or request.args.get('user_key')
    payload, status = _ack_message_impl(
        client_message_id,
        ack_by=None,
        ack_payload=data,
        device_uid=device_uid,
        user_key=user_key,
    )
    return jsonify(payload), status


def webapi_pending_messages():
    limit = request.args.get('limit', 200)
    since = request.args.get('since')
    user_key = request.args.get('user_key') or getattr(current_user, 'email', None)
    device_uid = request.args.get('device_uid')
    payload, status = _list_pending_user_messages_impl(user_key, device_uid, limit=limit, since=since)
    return jsonify(payload), status


def api_pending_messages():
    limit = request.args.get('limit', 200)
    since = request.args.get('since')
    user_key = request.args.get('user_key')
    device_uid = request.args.get('device_uid')
    payload, status = _list_pending_user_messages_impl(user_key, device_uid, limit=limit, since=since)
    return jsonify(payload), status


_RUNTIME_DEPENDENCIES = ('ClassEvent', 'ConfigClass', 'Configuration', 'DISCUSSION_INPUT_EVENT', 'DISCUSSION_INPUT_LISTENER', 'MessageGroup', 'MessageGroupMember', 'NMAKER_SERVER_URL', 'NodeDiscussionMessage', 'OutgoingMessageDeviceAck', 'OutgoingMessageLog', 'PUBLIC_API_BASE_URL', 'PUSH_GATEWAY_TOKEN', 'PUSH_GATEWAY_URL', 'RawNode', 'RoomDevice', 'SCRIPT_HANDLER_SENDER', 'SERVER_INPUT_EVENT', 'SERVER_INPUT_LISTENER', 'User', 'UserDevice', '_build_runtime_parsed_config', '_current_public_base_url', '_extract_node_class_name', '_load_server_handlers_ns', '_noda_download_json_cached', '_noda_load_python_script_code', '_nodes_mod', '_normalized_base_url', '_raw_node_id_from_download_url', '_raw_node_payload_from_local_db', '_raw_node_public_url', '_record_solution_runtime_exception', '_runtime_cache_invalidate', '_runtime_system_user_payload_for_request', '_same_server_base_url', 'app', 'broadcast_node_discussion_change', 'current_user', 'datetime', 'db', 'firebase_admin', 'firebase_credentials', 'firebase_messaging', 'g', 'json', 'jsonify', 'os', 'pytz', 're', 'request', 'requests', 'sa', 'secure_filename', 'select', 'timezone', 'traceback', 'urllib', 'urlparse', 'uuid')
_EXPORTED_NAMES = ('_node_discussion_existing_thread_ref', '_node_discussion_thread_ref', '_save_raw_node_local', '_node_discussion_group_id', '_ensure_node_discussion_group', 'api_node_discussion_messages', 'api_post_node_discussion_message', '_node_discussion_ref_candidates', '_node_discussion_value_matches_node', '_node_discussion_payload_matches_node', '_node_discussion_debug', '_node_discussion_response_timezone_name', '_node_discussion_parse_dt', '_node_discussion_format_dt', '_node_discussion_format_dt_utc', '_localize_node_discussion_message_times', '_node_discussion_group_matches_node', '_node_discussion_text_from_msg', '_serialize_node_discussion_message', '_extract_node_discussion_node_id', '_save_node_discussion_history_message', '_update_node_discussion_delivery_status', '_serialize_node_discussion_history_message', '_maybe_save_node_discussion_history_from_payload', '_get_node_discussion_messages_by_node_id', '_add_node_discussion_target', '_node_delivery_payload_matches_node', '_remember_node_delivery_target', '_add_targets_from_node_delivery_hints', '_find_node_discussion_targets', '_find_node_discussion_targets_from_raw_node', '_create_node_discussion_targets_from_request', 'api_node_discussion_messages_by_node_id', 'api_post_node_discussion_message_by_node_id', '_is_group_target', '_extract_group_id', '_build_node_message_payload', '_place_uploaded_node', 'push_user_nodes_message', '_get_firebase_app', '_gateway_headers', '_gateway_send_fcm', '_gateway_send_user', '_gateway_send_device', '_public_api_base_url', '_node_download_url', '_get_sender_user', '_get_sender_display_name', '_node_discussion_user_keys_for_user', '_node_discussion_group_ids_for_user_keys', '_node_discussion_message_visible_to_user_keys', '_dt_sort_value', '_query_outgoing_rows_for_user_keys', '_raw_node_payload_user_has_hint', '_user_can_access_raw_node_id', '_user_can_access_node_discussion_id', '_normalize_message_payload', '_ensure_payload_client_message_id', '_upsert_outgoing_message_log', '_mark_outgoing_message_push_result', '_is_same_gateway_host', 'send_message_to_user_global', 'send_message_to_device_global', '_normalize_group_id', '_make_group_id', '_normalize_member_user_keys', '_get_group_member_keys', '_user_can_access_group', '_serialize_group', '_collect_user_tokens', 'send_message_to_group_internal', '_gateway_send_group', 'send_message_to_group_global', '_noda_target_is_group', '_noda_target_group_id', '_noda_userfile_url', '_noda_prepare_image_payload', '_noda_send_text_message', '_noda_send_image_message', '_noda_add_node_id_candidate', '_noda_node_id_candidates_from_ref', '_noda_node_id_from_ref', '_noda_send_node_discussion_message', '_noda_send_text_to_node_discussion', '_noda_send_image_to_node_discussion', '_group_history_before_dt', '_get_group_messages_history_impl', '_gateway_token_ok', 'send_message_to_user_internal', 'send_message_to_device_internal', '_sanitize_fcm_data_payload', '_send_fcm_to_tokens', 'gateway_push_fcm_send', 'gateway_push_user_send', 'gateway_push_device_send', 'register_my_device', 'push_user_message', 'api_create_group', 'api_list_groups', 'api_get_group', 'api_get_group_members', 'api_add_group_members', 'api_remove_group_member', 'api_push_group_message', 'api_group_messages_history', 'push_device_message', 'web_push_user_message', 'normalize_server_message', '_server_message_type_is_node_input', 'handle_server_user_message', 'parse_node_ref', 'resolve_server_node_context', 'resolve_config_node_context', '_load_raw_node_payload_for_event', '_extract_class_json_from_node_json', '_extract_class_name_from_class_json', 'RemoteJsonNode', 'resolve_download_url_node_context', 'execute_server_node_event', 'execute_config_node_event', 'execute_config_event_action', 'execute_config_method', '_event_matches', 'execute_download_url_node_event', 'execute_download_url_event_action', 'execute_download_url_method', 'find_method_json', '_looks_like_http_url_text', '_resolve_inline_python_script_text', '_node_event_config_uid', 'run_inline_python_script', '_payload_is_node_discussion', '_fallback_extract_node_discussion_node_id', '_get_discussion_node_id', '_discussion_download_url', '_discussion_text', '_message_payload_json', '_extract_server_message_payload', '_save_node_runtime_fields', '_update_node_message_fields', '_update_node_data_message_payload', 'handle_server_discussion_message', '_maybe_trigger_node_discussion_input_from_payload', 'web_push_device_message', '_normalize_device_uid', '_normalize_user_key', '_resolve_sender_display_name', '_serialize_outgoing_message', '_list_pending_user_messages_impl', '_ack_message_impl', 'webapi_message_ack', 'api_message_ack', 'webapi_pending_messages', 'api_pending_messages')

def exports():
    """Return the original public names for existing runtime integrations."""
    return {name: globals()[name] for name in _EXPORTED_NAMES}

def bind(context):
    """Bind shared runtime objects without creating a second application state."""
    missing = [name for name in _RUNTIME_DEPENDENCIES if name not in context]
    if missing:
        raise RuntimeError("Missing messaging dependencies: " + ", ".join(missing))
    globals().update({name: context[name] for name in _RUNTIME_DEPENDENCIES})

def register(app, api_auth_required, login_required):
    """Register routes with their existing endpoints and authentication."""
    globals()["api_node_discussion_messages"] = api_auth_required(globals()["api_node_discussion_messages"])
    app.route('/api/node-discussion/<class_name>/<node_id>/messages', methods=['GET'])(globals()["api_node_discussion_messages"])
    globals()["api_post_node_discussion_message"] = api_auth_required(globals()["api_post_node_discussion_message"])
    app.route('/api/node-discussion/<class_name>/<node_id>/messages', methods=['POST'])(globals()["api_post_node_discussion_message"])
    globals()["api_node_discussion_messages_by_node_id"] = api_auth_required(globals()["api_node_discussion_messages_by_node_id"])
    app.route('/api/node-discussion/by-node/<path:node_id>/messages', methods=['GET'])(globals()["api_node_discussion_messages_by_node_id"])
    globals()["api_post_node_discussion_message_by_node_id"] = api_auth_required(globals()["api_post_node_discussion_message_by_node_id"])
    app.route('/api/node-discussion/by-node/<path:node_id>/messages', methods=['POST'])(globals()["api_post_node_discussion_message_by_node_id"])
    globals()["push_user_nodes_message"] = api_auth_required(globals()["push_user_nodes_message"])
    app.route('/api/user/<target_key>/nodes-message', methods=['POST'])(globals()["push_user_nodes_message"])
    app.route('/api/push/fcm/send', methods=['POST'])(globals()["gateway_push_fcm_send"])
    app.route('/api/push/user/send', methods=['POST'])(globals()["gateway_push_user_send"])
    app.route('/api/push/device/send', methods=['POST'])(globals()["gateway_push_device_send"])
    globals()["register_my_device"] = api_auth_required(globals()["register_my_device"])
    app.route('/api/me/register-device', methods=['POST'])(globals()["register_my_device"])
    globals()["push_user_message"] = api_auth_required(globals()["push_user_message"])
    app.route('/api/user/<user_key>/messages', methods=['POST'])(globals()["push_user_message"])
    globals()["api_create_group"] = api_auth_required(globals()["api_create_group"])
    app.route('/api/groups', methods=['POST'])(globals()["api_create_group"])
    globals()["api_list_groups"] = api_auth_required(globals()["api_list_groups"])
    app.route('/api/groups', methods=['GET'])(globals()["api_list_groups"])
    globals()["api_get_group"] = api_auth_required(globals()["api_get_group"])
    app.route('/api/groups/<group_id>', methods=['GET'])(globals()["api_get_group"])
    globals()["api_get_group_members"] = api_auth_required(globals()["api_get_group_members"])
    app.route('/api/groups/<group_id>/members', methods=['GET'])(globals()["api_get_group_members"])
    globals()["api_add_group_members"] = api_auth_required(globals()["api_add_group_members"])
    app.route('/api/groups/<group_id>/members', methods=['POST'])(globals()["api_add_group_members"])
    globals()["api_remove_group_member"] = api_auth_required(globals()["api_remove_group_member"])
    app.route('/api/groups/<group_id>/members/<user_key>', methods=['DELETE'])(globals()["api_remove_group_member"])
    globals()["api_push_group_message"] = api_auth_required(globals()["api_push_group_message"])
    app.route('/api/groups/<group_id>/messages', methods=['POST'])(globals()["api_push_group_message"])
    globals()["api_group_messages_history"] = api_auth_required(globals()["api_group_messages_history"])
    app.route('/api/groups/<group_id>/messages', methods=['GET'])(globals()["api_group_messages_history"])
    globals()["push_device_message"] = api_auth_required(globals()["push_device_message"])
    app.route('/api/device/<device_uid>/messages', methods=['POST'])(globals()["push_device_message"])
    globals()["web_push_user_message"] = login_required(globals()["web_push_user_message"])
    app.route('/webapi/messages/user/<user_key>', methods=['POST'])(globals()["web_push_user_message"])
    globals()["web_push_device_message"] = login_required(globals()["web_push_device_message"])
    app.route('/webapi/messages/device/<device_uid>', methods=['POST'])(globals()["web_push_device_message"])
    globals()["webapi_message_ack"] = login_required(globals()["webapi_message_ack"])
    app.route('/webapi/messages/ack/<client_message_id>', methods=['POST'])(globals()["webapi_message_ack"])
    globals()["api_message_ack"] = api_auth_required(globals()["api_message_ack"])
    app.route('/api/messages/ack/<client_message_id>', methods=['POST'])(globals()["api_message_ack"])
    globals()["webapi_pending_messages"] = login_required(globals()["webapi_pending_messages"])
    app.route('/webapi/messages/pending', methods=['GET'])(globals()["webapi_pending_messages"])
    globals()["api_pending_messages"] = api_auth_required(globals()["api_pending_messages"])
    app.route('/api/messages/pending', methods=['GET'])(globals()["api_pending_messages"])
    return exports()
