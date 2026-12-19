"""Exercise the section request and cursor state in the actual browser code."""
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

SOURCE = Path(__file__).resolve().parents[1] / 'templates/client/section.html'


@unittest.skipUnless(shutil.which('node'), 'Node.js required')
class SectionPagingUiTests(unittest.TestCase):
    def test_grid_sort_selection_and_direction_reset_pagination(self):
        source = SOURCE.read_text(encoding='utf-8-sig')
        render_start = source.index("  const gridSort = document.getElementById('sectionGridSort');")
        render_end = source.index('  if (mode === "table") {', render_start)
        wire_start = source.index("const sectionGridSortField = document.getElementById('sectionGridSortField');")
        wire_end = source.index('const sectionPrev =', wire_start)
        render_code = source[render_start:render_end].replace("{{ _('Newest first')|tojson }}", '"Newest first"')
        fixture = r'''
const assert = require('node:assert/strict');
const elements = {};
for (const id of ['sectionGridSort', 'sectionGridSortField', 'sectionGridSortDirection']) {
  elements[id] = {listeners: {}, addEventListener(name, fn) { this.listeners[name] = fn; }};
}
const document = {getElementById(id) { return elements[id] || null; }};
let mode = 'grid', sectionSortHeader = '', sectionSortDirection = 'asc';
let sectionPageCursors = [null, 'old'], sectionPageNumber = 1, reloads = 0;
const meta = {table_headers:['Number','Date'], sort_headers:['Date','Number']};
function escapeHtml(s) { return String(s); }
function loadSection() { reloads++; }
function showControls() { RENDER_CODE }
WIRE_CODE
showControls();
assert.equal(elements.sectionGridSort.hidden, false);
assert.ok(elements.sectionGridSortField.innerHTML.indexOf('Number') < elements.sectionGridSortField.innerHTML.indexOf('Date'));
assert.equal(elements.sectionGridSortDirection.disabled, true);
elements.sectionGridSortField.value = 'Date';
elements.sectionGridSortField.listeners.change();
assert.equal(sectionSortHeader, 'Date');
assert.equal(sectionSortDirection, 'asc');
assert.equal(sectionPageNumber, 0);
assert.deepEqual(sectionPageCursors, [null]);
showControls();
assert.equal(elements.sectionGridSortDirection.disabled, false);
assert.equal(elements.sectionGridSortDirection.textContent, '↑');
elements.sectionGridSortDirection.listeners.click();
assert.equal(sectionSortDirection, 'desc');
assert.equal(reloads, 2);
showControls();
assert.equal(elements.sectionGridSortDirection.textContent, '↓');
mode = 'table';
showControls();
assert.equal(elements.sectionGridSort.hidden, true);
'''.replace('RENDER_CODE', render_code).replace('WIRE_CODE', source[wire_start:wire_end])
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'section_grid_sort.js'
            path.write_text(fixture, encoding='utf-8')
            result = subprocess.run([shutil.which('node'), str(path)], capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)

    def test_next_page_cursor_and_filter_reset(self):
        source = SOURCE.read_text(encoding='utf-8-sig')
        start = source.index('async function loadSection()')
        end = source.index('// --- UI wiring ---', start)
        fixture = r'''
const assert = require('node:assert/strict');
let inFlight=false,reloadQueued=false,sectionRequestSerial=0,nodePress=null;
let sectionPageCursors=[null],sectionPageNumber=0,sectionPageSignature=null;
let sectionSortHeader='',sectionSortDirection='asc',sectionSortContext=null;
const sectionPagingScanMessage='scan',sectionPagingUnavailableMessage='unavailable',sectionPagingSemanticMessage='semantic',sectionPagingRebuildMessage='rebuild',sectionSortRebuildMessage='sort-rebuild';
let mode=null,isDashboard=false,sectionCode='s',sectionConfigUid='cfg';
let sectionInitialData={ok:true,items:[],meta:{web_list_view:'table',page:{enabled:true,has_more:true,next_cursor:'initial'}}};
const sectionInitialHidden='[]';
const apiSection='http://localhost/client/api/section_data';
const els={q:{value:''},nlCss:{},sectionPager:{},sectionPrev:{},sectionNext:{},sectionPageNumber:{},sectionPagingNotice:{}};
const document={getElementById(id){return els[id] || null;},querySelector(){return null;}};
const window={location:{origin:'http://localhost'},setTimeout(){}};
let lastRawMeta={}, sent=[], rebuild=false;
function buildFilterParams(){return {};}
function readHiddenSectionClasses(){return new Set();}
function setStatus(){}
function render(){}
async function ensureDashboardLayout(){}
function orderDashboardItems(items){return items;}
async function fetch(url){
  sent.push(new URL(url));
  return {json:async()=>({ok:true,items:[],meta:{page:rebuild ? {enabled:false,rebuild_index:{class:'Order',index:'status'}} : {enabled:true,has_more:true,next_cursor:'cursor'+sent.length}}})};
}
(async()=>{
  await loadSection();
  assert.equal(sent.length,0);
  assert.equal(mode,'table');
  assert.equal(sectionPageCursors[1],'initial');
  await loadSection();
  assert.equal(sent[0].searchParams.get('paging'),'1');
  assert.equal(sent[0].searchParams.get('omit_grid_table_values'),'1');
  assert.equal(sent[0].searchParams.get('cursor'),null);
  assert.equal(els.sectionNext.disabled,false);
  sectionPageNumber=1;
  await loadSection();
  assert.equal(sent[1].searchParams.get('cursor'),'cursor1');
  assert.equal(els.sectionPrev.disabled,false);
  sectionSortHeader='Date'; sectionSortDirection='desc'; sectionPageNumber=0;
  await loadSection();
  assert.equal(sent[2].searchParams.get('sort_header'),'Date');
  assert.equal(sent[2].searchParams.get('sort_direction'),'desc');
  assert.equal(sent[2].searchParams.get('cursor'),null);
  els.q.value='new query';
  await loadSection();
  assert.equal(sent[3].searchParams.get('cursor'),null);
  assert.equal(sent[3].searchParams.get('sort_header'),null);
  assert.equal(sectionPageNumber,0);
  mode='grid';
  await loadSection();
  assert.equal(sent[4].searchParams.get('paging'),'1');
  assert.equal(sent[4].searchParams.get('view'),'grid');
  rebuild=true;
  await loadSection();
  assert.equal(els.sectionPagingNotice.hidden,false);
  assert.equal(els.sectionPagingNotice.textContent,'rebuild (Order / status)');
  rebuild=false;
  isDashboard=true;
  await loadSection();
  assert.equal(sent[6].searchParams.get('paging'),null);
})().catch(err=>{console.error(err);process.exitCode=1;});
'''
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'section.js'
            path.write_text(source[start:end] + '\n' + fixture, encoding='utf-8')
            result = subprocess.run([shutil.which('node'), str(path)], capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
