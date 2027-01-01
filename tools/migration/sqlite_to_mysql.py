"""Offline, transactional transfer. SQLite is read only by this standalone Python tool, never by Analytics."""
from pathlib import Path
import argparse,calendar,datetime,hashlib,json,re,sqlite3,subprocess,sys

TABLES=['received_records','domain_events','business_events','price_history','receipt_domains','auth_observations','order_observations','shipping_observations']
def digest(value):return hashlib.sha256(json.dumps(value,sort_keys=True,ensure_ascii=False,separators=(',',':')).encode()).hexdigest()
def literal(value):
 if value is None:return 'NULL'
 if isinstance(value,int):return str(value)
 if not isinstance(value,str):raise ValueError('Unsupported source type; no implicit numeric coercion')
 return "CONVERT(0x"+value.encode('utf-8').hex()+" USING utf8mb4)" if value else "''"
def instant_parts(text):
 m=re.fullmatch(r'(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?(Z|[+-]\d{2}:\d{2})',text)
 if not m:raise ValueError('Unsupported historical Instant; preserve without rounding and review')
 d=datetime.datetime.fromisoformat(m[1]+m[3].replace('Z','+00:00')).astimezone(datetime.timezone.utc)
 return calendar.timegm(d.timetuple()),int((m[2] or '').ljust(9,'0'))
def read_source(path):
 c=sqlite3.connect(path.as_uri()+'?mode=ro',uri=True);c.row_factory=sqlite3.Row;c.execute('PRAGMA query_only=ON');c.execute('BEGIN')
 if c.execute('PRAGMA integrity_check').fetchone()[0]!='ok' or c.execute('PRAGMA foreign_key_check').fetchall():raise ValueError('Source integrity failed')
 result={};columns={};primary={}
 for table in [*TABLES,'analytics_schema_history']:
  info=c.execute('PRAGMA table_info('+table+')').fetchall()
  if not info:raise ValueError('Expected approved V4 table missing: '+table)
  columns[table]=[r['name'] for r in info];primary[table]=[r['name'] for r in sorted(info,key=lambda r:r['pk']) if r['pk']]
  result[table]=[dict(r) for r in c.execute('SELECT * FROM '+table+' ORDER BY '+','.join(primary[table]))]
 for e in result['domain_events']:
  if hashlib.sha256(e['payload_json'].encode()).hexdigest()!=e['fingerprint']:raise ValueError('Historical event fingerprint mismatch')
 c.execute('ROLLBACK');c.close();return result,columns,primary
class Target:
 def __init__(self,a):
  if not re.fullmatch('[A-Za-z0-9_.-]+',a.container) or not re.fullmatch('[A-Za-z0-9_]+',a.database+a.user) or not re.fullmatch('/run/[A-Za-z0-9_./-]+',a.password_file) or '..' in a.password_file:raise ValueError('Invalid connection identifiers')
  prefix=['kubectl','--context',a.context,'-n',a.namespace,'exec','-i',a.container,'--'] if a.namespace else ['docker','exec','-i',a.container]
  if a.namespace and (not re.fullmatch('[a-z0-9-]+',a.namespace) or not re.fullmatch('[A-Za-z0-9_.-]+',a.context)):raise ValueError('Invalid Kubernetes identifiers')
  self.cmd=[*prefix,'sh','-ec','MYSQL_PWD="$(cat '+a.password_file+')" exec mysql --default-character-set=utf8mb4 --batch --raw --skip-column-names -u '+a.user+' '+a.database]
 def run(self,sql,allow_failure=False):
  p=subprocess.run(self.cmd,input=sql,text=True,capture_output=True,encoding='utf-8',timeout=90)
  if p.returncode and not allow_failure:raise ValueError('MySQL operation failed; transaction disconnected/rolled back. Inspect private diagnostics; no SQL values printed.')
  return p
 def rows(self,sql):return [json.loads(line) for line in self.run(sql).stdout.splitlines() if line]
def verify(target,source,columns,primary,subset=False):
 reconstructed={}
 for table in TABLES:
  cols=columns[table];where=''
  if subset:
   if len(primary[table])!=1:raise ValueError('Composite source key requires review')
   key=primary[table][0];where=' WHERE '+key+' IN ('+','.join(literal(r[key]) for r in source[table])+')' if source[table] else ' WHERE 1=0'
  rows=target.rows('SELECT JSON_ARRAY('+','.join(cols)+') FROM '+table+where+' ORDER BY '+','.join(primary[table])+';')
  reconstructed[table]=[dict(zip(cols,row)) for row in rows]
  if reconstructed[table]!=source[table]:raise ValueError('Logical divergence in '+table+'; no overwrite permitted')
 reconstructed['analytics_schema_history']=source['analytics_schema_history']
 return digest(reconstructed)
def migrate(a):
 path=Path(a.source).resolve();before=hashlib.sha256(path.read_bytes()).hexdigest();source,columns,primary=read_source(path);logical=digest(source);target=Target(a)
 identity=a.original_sha256 or before
 if not re.fullmatch('[a-f0-9]{64}',identity):raise ValueError('Invalid SHA-256 identity')
 existing=target.rows('SELECT JSON_ARRAY(logical_digest,source_schema_history) FROM analytics_import_history WHERE source_fingerprint='+literal(identity)+';')
 if existing:
  if existing[0][0]!=logical or json.loads(existing[0][1])!=source['analytics_schema_history']:raise ValueError('Import provenance mismatch')
  assert verify(target,source,columns,primary,True)==logical
  return {'status':'ALREADY_IMPORTED','source_sha256':identity,'backup_sha256':before,'logical_digest':logical,'rows':{t:len(source[t]) for t in source},'source_unchanged':hashlib.sha256(path.read_bytes()).hexdigest()==before}
 if a.verify_only:raise ValueError('No successful import record exists')
 counts={t:target.rows('SELECT JSON_ARRAY(count(*)) FROM '+t+';')[0][0] for t in TABLES}
 if any(counts.values()):raise ValueError('Target historical tables are nonempty; refusing overwrite or merge')
 sql=['SET FOREIGN_KEY_CHECKS=1;','START TRANSACTION;'];inserted=0
 for table in TABLES:
  cols=columns[table]
  for row in source[table]:
   sql.append('INSERT INTO '+table+'('+','.join(cols)+') VALUES('+','.join(literal(row[c]) for c in cols)+');');inserted+=1
   if a.fail_after and inserted==a.fail_after:sql.append("SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='ANA02 controlled migration failure';")
 for row in source['domain_events']:
  seconds,nano=instant_parts(row['occurred_at']);sql.append('UPDATE domain_events SET occurred_epoch_second='+str(seconds)+',occurred_nano='+str(nano)+' WHERE event_id='+literal(row['event_id'])+';')
 coords={}
 for row in source['received_records']:
  key=row['topic']+':'+str(row['partition_number']);offset=row['record_offset'];coords[key]={'min':min(offset,coords.get(key,{}).get('min',offset)),'max':max(offset,coords.get(key,{}).get('max',offset))}
 values=[identity,logical,json.dumps(source['analytics_schema_history'],ensure_ascii=False),json.dumps({t:len(source[t]) for t in source}),json.dumps(coords),datetime.datetime.now(datetime.timezone.utc).isoformat()]
 sql.append('INSERT INTO analytics_import_history VALUES('+','.join(literal(v) for v in values)+');');sql.append('COMMIT;')
 result=target.run('\n'.join(sql),allow_failure=bool(a.fail_after))
 if result.returncode:
  left={t:target.rows('SELECT JSON_ARRAY(count(*)) FROM '+t+';')[0][0] for t in TABLES}
  if any(left.values()):raise ValueError('Unexpected partial import; isolate target and inspect')
  return {'status':'CONTROLLED_ROLLBACK','all_historical_tables_empty':True,'source_unchanged':hashlib.sha256(path.read_bytes()).hexdigest()==before}
 assert verify(target,source,columns,primary)==logical
 assert hashlib.sha256(path.read_bytes()).hexdigest()==before
 return {'status':'IMPORTED','source_sha256':identity,'backup_sha256':before,'logical_digest':logical,'rows':{t:len(source[t]) for t in source},'payment_rows':target.rows('SELECT JSON_ARRAY(count(*)) FROM payment_observations;')[0][0],'source_unchanged':True,'coordinates':coords}
if __name__=='__main__':
 p=argparse.ArgumentParser(description=__doc__);p.add_argument('--source',required=True);p.add_argument('--container',required=True);p.add_argument('--namespace');p.add_argument('--context',default='kind-msoa-lab7');p.add_argument('--database',default='analytics_db');p.add_argument('--user',default='analytics_runtime');p.add_argument('--password-file',default='/run/analytics-bootstrap/runtime-password');p.add_argument('--original-sha256');p.add_argument('--verify-only',action='store_true');p.add_argument('--fail-after',type=int);p.add_argument('--report',required=True);a=p.parse_args()
 try:result=migrate(a)
 except Exception as e:print(type(e).__name__+': '+str(e),file=sys.stderr);raise SystemExit(1)
 Path(a.report).write_text(json.dumps(result,indent=2,ensure_ascii=False),encoding='utf-8');print(result['status'],'logical equality verified; no source data displayed')
