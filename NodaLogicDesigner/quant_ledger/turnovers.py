"""Exact materialized cumulative turnover, updated by ledger SQL triggers."""

TABLE = 'quant_ledger_totals'


def ensure(conn, movement, count):
    counters = [kind+str(i) for i in range(1,count+1) for kind in ('income','expense')]
    cols = ','.join(name+" INTEGER NOT NULL DEFAULT 0 CHECK(typeof("+name+")='integer' AND "+name+">=0)" for name in counters)
    conn.exec_driver_sql('CREATE TABLE IF NOT EXISTS '+TABLE+'(scope TEXT,space TEXT,quant_hash TEXT,quant TEXT,selector_quant TEXT,selector_hash TEXT,'+cols+',movement_count INTEGER NOT NULL DEFAULT 0 CHECK(movement_count>=0),PRIMARY KEY(scope,space,quant_hash))')
    conn.exec_driver_sql('CREATE INDEX IF NOT EXISTS ix_ql_totals_selector ON '+TABLE+'(scope,space,selector_hash,quant_hash)')
    identity = ['scope','space','quant_hash','quant','selector_quant','selector_hash']
    expressions = lambda ref: [f'MAX({ref}.resource{i},0)' if kind=='income' else f'MAX(-{ref}.resource{i},0)' for i in range(1,count+1) for kind in ('income','expense')]
    def subtract():
        assignments=','.join(name+'='+name+'-'+value for name,value in zip(counters,expressions('OLD')))+',movement_count=movement_count-1'
        return 'UPDATE '+TABLE+' SET '+assignments+' WHERE scope=OLD.scope AND space=OLD.space AND quant_hash=OLD.quant_hash;'
    def add():
        values=['NEW.'+name for name in identity]+expressions('NEW')+['1']
        assignments=[name+'=excluded.'+name for name in identity[3:]]+[name+'='+name+'+excluded.'+name for name in counters]+['movement_count=movement_count+1']
        return 'INSERT INTO '+TABLE+'('+','.join(identity+counters+['movement_count'])+') VALUES ('+','.join(values)+') ON CONFLICT(scope,space,quant_hash) DO UPDATE SET '+','.join(assignments)+';'
    names={r[1] for r in conn.exec_driver_sql('PRAGMA table_info('+TABLE+')')}
    if 'movement_count' not in names:conn.exec_driver_sql('ALTER TABLE '+TABLE+' ADD movement_count INTEGER NOT NULL DEFAULT 0 CHECK(movement_count>=0)')
    if not conn.exec_driver_sql("SELECT 1 FROM nl_ql_meta WHERE key='totals-v2'").first():
        for event in ('insert','delete','update'):conn.exec_driver_sql('DROP TRIGGER IF EXISTS ql_totals_'+event)
        conn.exec_driver_sql('DELETE FROM '+TABLE)
        aggregates=[f'SUM(MAX(resource{i},0))' if kind=='income' else f'SUM(MAX(-resource{i},0))' for i in range(1,count+1) for kind in ('income','expense')]
        conn.exec_driver_sql('INSERT OR REPLACE INTO '+TABLE+' SELECT '+','.join(identity+aggregates+['COUNT(*)'])+' FROM '+movement+' GROUP BY scope,space,quant_hash,quant,selector_quant,selector_hash')
        conn.exec_driver_sql("INSERT INTO nl_ql_meta VALUES ('totals-v2')")
    for event, body in [('INSERT',add()),('DELETE',subtract()),('UPDATE',subtract()+add())]:
        conn.exec_driver_sql('CREATE TRIGGER IF NOT EXISTS ql_totals_'+event.lower()+' AFTER '+event+' ON '+movement+' BEGIN '+body+' END')
