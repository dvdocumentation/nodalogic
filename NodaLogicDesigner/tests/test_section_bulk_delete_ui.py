"""Exercise bulk deletion using the section's actual JavaScript."""
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


@unittest.skipUnless(shutil.which('node'), 'Node.js required')
class SectionBulkDeleteTests(unittest.TestCase):
    def test_extensions_configured_nodes_and_partial_failure(self):
        source = (Path(__file__).resolve().parents[1] / 'templates/client/section.html').read_text(encoding='utf-8-sig')
        key = source[source.index('function itemKey(it)'):source.index('function dashboardColClass(it)')]
        deletable = source[source.index('function itemIsDeletable(it)'):source.index('function itemFormUrl(it)')]
        bulk = source[source.index('async function doBulkDelete()'):source.index('function render(items, meta')]
        fixture = r'''
const assert = require('node:assert/strict');
const apiBulkDelete='/bulk', apiExtRawDelete='/raw';
let lastItems=[
 {repo_id:1,class:'Order',id:'ok'}, {repo_id:1,class:'Order',id:'denied'},
 {repo_id:0,class:'Ext',id:'logical',raw_node_id:'storage',is_raw_node:true,is_extension_managed:true},
 {repo_id:0,class:'Other',id:'other',is_raw_node:true},
 {repo_id:1,class:'Virtual',id:'v',is_custom_process:true}
];
let selected=new Set(lastItems.map(itemKey)), calls=[], messages=[];
function alert(s){messages.push(s)}
function confirm(){return true}
async function fetch(url, opts){
  calls.push([url,JSON.parse(opts.body)]);
  if(url==='/bulk')return {ok:true,json:async()=>({ok:true,deleted:1,errors:[{id:'denied',error:'Forbidden'}]})};
  return {ok:true,json:async()=>({ok:true})};
}
KEY
DELETABLE
BULK
(async()=>{
 assert.equal(itemIsDeletable(lastItems[2]),true);
 assert.equal(itemIsDeletable(lastItems[3]),false);
 assert.equal(itemIsDeletable(lastItems[4]),false);
 assert.equal(await doBulkDelete(),true);
 assert.deepEqual(calls, [['/bulk',{repo_id:1,class_name:'Order',ids:['ok','denied']}], ['/raw',{raw_node_id:'storage'}]]);
 assert.equal(selected.has(itemKey(lastItems[0])),false);
 assert.equal(selected.has(itemKey(lastItems[1])),true);
 assert.equal(selected.has(itemKey(lastItems[2])),false);
 assert.match(messages[0],/denied: Forbidden/);
})().catch(e=>{console.error(e);process.exit(1)});
'''.replace('KEY', key).replace('DELETABLE', deletable).replace('BULK', bulk)
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'bulk.js'
            path.write_text(fixture, encoding='utf-8')
            result = subprocess.run([shutil.which('node'), str(path)], capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
