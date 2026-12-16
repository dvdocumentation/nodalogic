"""Exercise the NodeInput picker request parameters."""
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

SOURCE = Path(__file__).resolve().parents[1] / 'templates/client/node_form.html'


@unittest.skipUnless(shutil.which('node'), 'Node.js required')
class NodePickerPagingUiTests(unittest.TestCase):
    def test_picker_passes_cursor_and_creation_order(self):
        source = SOURCE.read_text(encoding='utf-8-sig')
        start = source.index('async function fetchNodesForPicker(')
        end = source.index('async function openNodePickDialog(', start)
        fixture = r'''
const assert = require('node:assert/strict');
const REPO_ID=5, CLASS_NAME='Order', NODE_ID='self', API_CLASS_NODES='/client/api/class_nodes';
const window={location:{origin:'http://localhost'}};
let sent;
async function fetch(url){
  sent=new URL(url);
  return {json:async()=>({ok:true,has_more:true,next_cursor:'next',order_supported:true,
                          items:[{uid:'cfg$Order$1',_view:'One',data:{x:1}}]})};
}
(async()=>{
  const page=await fetchNodesForPicker('class','Order','',true,'token','asc');
  assert.equal(sent.searchParams.get('paging'),'1');
  assert.equal(sent.searchParams.get('order'),'asc');
  assert.equal(sent.searchParams.get('cursor'),'token');
  assert.equal(sent.searchParams.get('hierarchy_mode'),'groups');
  assert.equal(sent.searchParams.get('exclude_id'),'self');
  assert.equal(page.items[0]._view,'One');
  assert.equal(page.next_cursor,'next');
  assert.equal(page.order_supported,true);
  const uids=await fetchNodesForPicker('uids','["a","b"]','a',false);
  assert.deepEqual(uids.items.map(x=>x.uid),['a']);
})().catch(err=>{console.error(err);process.exitCode=1;});
'''
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'picker.js'
            path.write_text(source[start:end] + '\n' + fixture, encoding='utf-8')
            result = subprocess.run([shutil.which('node'), str(path)], capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
