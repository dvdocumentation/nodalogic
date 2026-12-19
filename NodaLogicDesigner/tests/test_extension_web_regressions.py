"""Cross-client extension rendering regressions."""
import json
from pathlib import Path
import shutil
import subprocess
import unittest
from types import SimpleNamespace
from unittest.mock import patch
from flask import Flask

from client_app import routes
from client_app.nodalayout import render_nodalayout_html
from extensions import db
from models import ServerSetting
from server_settings import client_extensions_enabled, set_client_extensions_enabled, extension_metadata_changed


class ExtensionWebRegressionTests(unittest.TestCase):
    def test_server_switch_persists_and_overrides_class_permission(self):
        app = Flask(__name__)
        app.config['SQLALCHEMY_DATABASE_URI'] = 'sqlite://'
        db.init_app(app)
        with app.app_context():
            ServerSetting.__table__.create(db.engine)
            self.assertTrue(client_extensions_enabled())
            self.assertTrue(routes._client_extension_class_allowed({}))
            self.assertFalse(routes._client_extension_class_allowed({'allow_client_extensions': False}))
            set_client_extensions_enabled(False)
        with app.app_context():
            self.assertFalse(client_extensions_enabled())
            self.assertFalse(routes._client_extension_class_allowed({'allow_client_extensions': True}))
            self.assertEqual(routes._client_extension_raw_rows(user_id=1), [])
            set_client_extensions_enabled(True)
        with app.app_context():
            self.assertTrue(client_extensions_enabled())

    def test_existing_extension_metadata_can_be_saved_but_not_changed(self):
        stored = {'_extension_layout': [[{'type': 'Input', 'id': 'price'}]], 'price': 3}
        self.assertFalse(extension_metadata_changed({'price': 5}, stored))
        self.assertFalse(extension_metadata_changed(dict(stored, price=5), stored))
        self.assertTrue(extension_metadata_changed({'_extension_layout': []}, stored))

    def test_reconcile_does_not_save_when_latest_document_matches_state(self):
        class_id = 'ext_class_example'
        section_id = 'ext_section_example'
        def raw(name):
            data = {'_extension_managed': True, '_extension_section': section_id,
                    '_extension_class_id': class_id, '_extension_class_name': name}
            return SimpleNamespace(payload_json={'_data': data})

        # Older documents can have a different name/layout. Replaying all of
        # them still leaves the metadata equal to the newest document.
        rows = [raw('Old'), raw('Current')]
        query = SimpleNamespace(filter_by=lambda **kwargs: SimpleNamespace(
            order_by=lambda *args: SimpleNamespace(limit=lambda n: SimpleNamespace(all=lambda: rows))))
        order_column = SimpleNamespace(asc=lambda: None)
        model = SimpleNamespace(query=query, updated_at=order_column, id=order_column)
        state = routes._client_extension_empty_state()
        state['sections'] = [{'id': section_id, 'code': section_id, 'name': section_id}]
        state['classes'] = [{'id': class_id, 'section': section_id, 'name': 'Current', 'layout': [], 'record_template': ''}]
        with patch.object(routes, '_server_model', return_value=model):
            self.assertFalse(routes._client_extension_reconcile_from_raw_nodes(state, user_id=1))
            rows.append(raw('New'))
            self.assertTrue(routes._client_extension_reconcile_from_raw_nodes(state, user_id=1))
            self.assertEqual(state['classes'][0]['name'], 'New')

    @unittest.skipUnless(shutil.which('node'), 'Node.js required')
    def test_extension_picture_uses_server_storage_and_public_url(self):
        source = (Path(__file__).resolve().parents[1] / 'templates/client/node_form.html').read_text(encoding='utf-8')
        start = source.index('const EXTENSION_PICTURE_SYNC =')
        part = source[start:source.index('// ExtensionGeoTag is intentionally', start)]
        part = part.replace("{{ _('Open')|tojson }}", '"Open"').replace("{{ _('Replace')|tojson }}", '"Replace"')
        fixture = r'''
const assert=require('node:assert/strict');
let _data={}, CONFIG_UID='cfg', calls=[], handlers={}, saved=false;
const input={files:[{name:'photo.png'}],addEventListener(n,f){handlers[n]=f}};
const box={dataset:{path:'photo'},querySelector(){return input},addEventListener(){}};
const root={querySelectorAll(){return [box]}};
const window={location:{origin:'https://example.test',reload(){}},message(){}};
async function apiUserfilesUpload(f,s3,local){calls.push([f.name,s3,local]);return 'photo.png'}
function nlExtSyncAdminJson(){} async function doSave(){saved=true;return true}
'''
        check = "\nnlExtBindPictureFields(root); handlers.change().then(()=>{assert.deepEqual(calls,[['photo.png',false,true]]);assert.equal(_data.photo,'https://example.test/api/userfiles/cfg/raw/photo.png');assert.equal(saved,true)}).catch(e=>{console.error(e);process.exit(1)});"
        result = subprocess.run([shutil.which('node'), '-e', fixture + part + check], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_reactive_local_fields_are_restricted_to_owned_extension(self):
        data = {'_extension_managed': True, 'qty': 3,
                '_layout': [[{'type': 'Input', 'id': 'price', 'caption': 'Price'}]]}
        row = SimpleNamespace(owner_user_id=7)
        model = SimpleNamespace(query=SimpleNamespace(filter_by=lambda **kw: SimpleNamespace(first=lambda: row)))
        app = Flask(__name__)
        with app.test_request_context(json={'raw_node_id': 'raw'}), \
                patch.object(routes, '_server_model', return_value=model), \
                patch.object(routes, '_ngenie_effective_user_id', return_value=7), \
                patch.object(routes, '_raw_node_payload', return_value={'_data': data}):
            result = routes.api_extension_reactive_fields.__wrapped__()
            items = {x['name']: x for x in result.get_json()['items']}
            self.assertEqual(items['qty']['value'], 3)
            self.assertEqual(items['price']['caption'], 'Price')
            row.owner_user_id = 8
            response, status = routes.api_extension_reactive_fields.__wrapped__()
            self.assertEqual(status, 403)

    def test_android_date_companion_is_shown_for_empty_display_value(self):
        layout = [[{'type':'Input', 'input_type':'DATE', 'id':'Date end', 'value':'@Date end', 'extension_field':True}]]
        html = render_nodalayout_html(layout, {'Date end':'', 'Date end_d':'2026-12-19T00:00:00'})
        self.assertIn('value="2026-12-19"', html)
        self.assertIn('data-path="Date end"', html)

    def test_extension_card_includes_tags_when_cover_exists(self):
        data = {'_id':'one', '_extension_managed':True, '_extension_section':'notes',
                '_tags':[{'id':'Japan'}], '_cover':[[{'type':'Text', 'value':'Fuji'}]]}
        row = SimpleNamespace(node_id='one', payload_json={'_id':'one', '_data':data})
        with patch.object(routes, '_client_extension_raw_rows', return_value=[row]):
            items, _, tags = routes._client_extension_items_for_section('notes', {}, [])
        self.assertEqual(len(items), 1)
        self.assertIn('Fuji', items[0]['display_image_html'])
        self.assertIn('Japan', items[0]['display_image_html'])
        self.assertIn('Japan', tags)

    def test_map_encodes_points_and_extension_binding(self):
        points = [{'lat':35.2, 'lon':138.7, 'text':'<Fuji>'}]
        for typ in ('Map', 'ExtensionMapPoints'):
            html = render_nodalayout_html([[{'type':typ, 'id':'place', 'value':'@place', 'height':220}]], {'place':points})
            self.assertIn('data-nl-map="1"', html)
            self.assertIn('data-nl-map-path="place"', html)
            self.assertIn('height:220px', html)
            self.assertIn('&lt;Fuji&gt;', html)
            self.assertIn('data-nl-map-edit="1"' if typ == 'ExtensionMapPoints' else 'data-nl-map-edit="0"', html)

    @unittest.skipUnless(shutil.which('node'), 'Node.js required')
    def test_date_refresh_preserves_android_companions(self):
        source = (Path(__file__).resolve().parents[1] / 'templates/client/node_form.html').read_text(encoding='utf-8')
        part = source[source.index('function nlRefreshBoundInputs(opts)'):source.index('\nfunction nlRefreshUI()', source.index('function nlRefreshBoundInputs(opts)'))]
        fixture = r'''
const assert = require('node:assert/strict');
const _data = {'Date':'', 'Date_d':'2026-12-16T00:00:00', 'Date end':'', 'Date end_d':'2026-12-19T00:00:00'};
const inputs = ['Date','Date end'].map(path => ({type:'date',tagName:'INPUT',value:'',getAttribute(n){return n==='data-path'?path:null;},matches(){return false;},closest(){return null;}}));
const document = {activeElement:null,getElementById(){return {querySelectorAll(){return inputs;}};}};
function nlGetByPath(data, path){return data[path];}
function inlineNodeRowData(){return {};}
'''
        result = subprocess.run([shutil.which('node'), '-e', fixture + part + "\nnlRefreshBoundInputs(); assert.deepEqual(inputs.map(x=>x.value), ['2026-12-16','2026-12-19']);"], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)

    @unittest.skipUnless(shutil.which('node'), 'Node.js required')
    def test_submenu_flips_inside_viewport(self):
        source = (Path(__file__).resolve().parents[1] / 'templates/client/node_form.html').read_text(encoding='utf-8')
        start = source.index('function nlExtFitSubmenu(')
        part = source[start:source.index('\nfunction nlExtMenuButton(', start)]
        fixture = r'''
const assert = require('node:assert/strict');
const window = {innerWidth:1000, innerHeight:600};
const item = {getBoundingClientRect(){return {left:850};}};
const submenu = {style:{display:'',visibility:'',left:'',right:'',top:''},getBoundingClientRect(){
  return this.style.right ? {left:665,right:850,bottom:690} : {left:1035,right:1220,bottom:690};
}};
'''
        result = subprocess.run([shutil.which('node'), '-e', fixture + part + "\nnlExtFitSubmenu(item,submenu); assert.equal(submenu.style.left,'auto'); assert.equal(submenu.style.right,'calc(100% - 2px)'); assert.equal(submenu.style.top,'-104px');"], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)

    @unittest.skipUnless(shutil.which('node'), 'Node.js required')
    def test_allowed_node_without_fields_gets_first_add_control(self):
        source = (Path(__file__).resolve().parents[1] / 'templates/client/node_form.html').read_text(encoding='utf-8')
        start = source.index('function nlInitExtensionEditor()')
        part = source[start:source.index("\ndocument.addEventListener('noda-map-add'", start)]
        fixture = r'''
const assert = require('node:assert/strict');
let IS_PRINT_FORM=false, IS_PROJECTION=false, CAN_EXTEND_NODE=true, EXTENSION_MANAGED=false, IS_READ_ONLY=false, nlExtActiveRowId='', rendered=0;
const root={classList:{add(){}},dataset:{}};
const document={getElementById(){return root;},addEventListener(){}};
const window={addEventListener(){}};
function nlExtensionFieldRows(){return {rows:[]};}
function nlExtBindPictureFields(){} function nlExtBindTags(){} function nlExtBindGeoTags(){}
function nlExtDecorateInlineActions(){} function nlExtRowId(){} function nlExtLoadActive(){return '';}
function nlExtBindGestures(){} function nlExtRenderRowControls(){rendered++;} function nlExtRefreshExtensionTables(){}
'''
        check = r'''
IS_PROJECTION = true;
nlInitExtensionEditor();
assert.equal(rendered, 0);
IS_PROJECTION = false;
nlInitExtensionEditor();
assert.equal(rendered, 1);
IS_READ_ONLY = true;
nlInitExtensionEditor();
assert.equal(rendered, 1);
IS_READ_ONLY = false;
CAN_EXTEND_NODE = false;
nlInitExtensionEditor();
assert.equal(rendered, 1);
'''
        result = subprocess.run([shutil.which('node'), '-e', fixture + part + check], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
